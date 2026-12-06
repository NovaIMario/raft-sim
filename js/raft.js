// Raft: leader election, log replication and log compaction (Ongaro and Ousterhout 2014), plus the
// extensions from Ongaro's thesis that production systems use: PreVote and CheckQuorum against
// disruptive servers, fast log backtracking, client sessions and linearizable reads via ReadIndex.
//
// A node is a deterministic state machine. It never reads a clock or a random number generator:
// time, randomness, timers, the network and the disk all come through `host`, which the simulator
// provides. That is what lets any run be replayed exactly from its seed.

import { KV } from './kv.js';

export const FOLLOWER = 'follower';
export const PRECANDIDATE = 'pre-candidate';
export const CANDIDATE = 'candidate';
export const LEADER = 'leader';

export const RAFT_DEFAULTS = {
  electionMin: 150, // election timeouts are drawn from [electionMin, electionMax] ms
  electionMax: 300,
  heartbeat: 50,
  maxBatch: 32, // entries per AppendEntries
  snapshotEvery: 64, // compact the log after this many applied entries (0: never)
  preVote: true,
  checkQuorum: true,
  readIndex: true, // serve reads without writing them to the log
  bugs: {},
};

/** Bugs that can be switched on. Each is a real mistake that breaks one of Raft's guarantees. */
export const BUGS = {
  staleReads: 'A leader answers reads straight from its own copy of the data, without confirming that it is still the leader or waiting for its copy to catch up.',
  noDedup: 'A client request that was retried is applied every time it appears in the log.',
  forgetVote: 'The vote is not written to disk, so a server that crashes and restarts can vote twice in one term.',
  noLogCheck: 'Servers grant votes without checking that the candidate\'s log is at least as up to date as their own.',
  commitOldTerms: 'A new leader commits entries from earlier terms by counting replicas, instead of committing an entry of its own term: the trap in Figure 8 of the Raft paper.',
  truncateOnAppend: 'A follower deletes everything after prevLogIndex on every AppendEntries, even entries that match.',
};

export class RaftNode {
  /**
   * @param {string} id
   * @param {string[]} ids every server in the cluster, this one included
   * @param {object} host now(), randomInt(lo, hi), send(to, msg), timer(name, delay, gen),
   *   persist(state), note(kind), applied(index, entry, kv), installed(index, kv), and
   *   buggify(point), which may decide that this server crashes at this point in its code
   * @param {object} opts overrides for RAFT_DEFAULTS
   * @param {object | null} disk what this server last persisted, if it is restarting
   */
  constructor(id, ids, host, opts = {}, disk = null) {
    this.id = id;
    this.ids = ids;
    this.peers = ids.filter(x => x !== id);
    this.majority = Math.floor(ids.length / 2) + 1;
    this.host = host;
    this.o = { ...RAFT_DEFAULTS, ...opts };
    this.bugs = this.o.bugs || {};

    // persistent state, as it was last written to disk
    this.term = disk?.term ?? 0;
    this.votedFor = disk?.votedFor ?? null;
    this.log = disk ? disk.log.slice() : []; // entries snapIndex+1 onwards; entries are never edited
    this.snapIndex = disk?.snapIndex ?? 0;
    this.snapTerm = disk?.snapTerm ?? 0;
    this.snap = disk?.snap ?? null; // state machine snapshot at snapIndex

    // volatile state
    this.kv = new KV(this.snap);
    this.commitIndex = this.snapIndex;
    this.lastApplied = this.snapIndex;
    this.role = FOLLOWER;
    this.leaderId = null;
    this.leaderSeen = -1e9; // when this server last heard from a leader
    this.timers = { election: 0, heartbeat: 0 };
    this.votes = null;

    // leader state
    this.nextIndex = {};
    this.matchIndex = {};
    this.acked = new Set(); // peers heard from since the last CheckQuorum
    this.round = 0; // heartbeat rounds, used to confirm leadership for reads
    this.ackedRound = {};
    this.reads = [];
    this.pending = new Map(); // log index -> client waiting for that entry
    this.noopIndex = 0;

    this.resetElection();
  }

  // ---------- the log ----------

  lastIndex() {
    return this.snapIndex + this.log.length;
  }

  lastTerm() {
    return this.log.length ? this.log[this.log.length - 1].term : this.snapTerm;
  }

  /** The term of entry i, the snapshot's term at snapIndex, or -1 if this server can't say. */
  termAt(i) {
    if (i === this.snapIndex) return this.snapTerm;
    if (i < this.snapIndex || i > this.lastIndex()) return -1;
    return this.log[i - this.snapIndex - 1].term;
  }

  entry(i) {
    return this.log[i - this.snapIndex - 1];
  }

  /** Raft's election restriction: is a log ending at (index, term) at least as up to date as ours? */
  upToDate(index, term) {
    const t = this.lastTerm();
    return term > t || (term === t && index >= this.lastIndex());
  }

  persist() {
    this.host.persist({
      term: this.term,
      votedFor: this.bugs.forgetVote ? null : this.votedFor,
      log: this.log.slice(),
      snapIndex: this.snapIndex,
      snapTerm: this.snapTerm,
      snap: this.snap,
    });
  }

  send(to, msg) {
    this.host.send(to, msg);
  }

  // ---------- timers and elections ----------

  setTimer(name, delay) {
    this.host.timer(name, delay, ++this.timers[name]);
  }

  stopTimer(name) {
    this.timers[name]++;
  }

  resetElection() {
    this.setTimer('election', this.host.randomInt(this.o.electionMin, this.o.electionMax));
  }

  onTimer(name, gen) {
    if (gen !== this.timers[name]) return; // reset or cancelled since it was set
    if (name === 'heartbeat') {
      if (this.role === LEADER) {
        this.broadcast();
        this.setTimer('heartbeat', this.o.heartbeat);
      }
      return;
    }
    if (this.role === LEADER) {
      // CheckQuorum: a leader that hasn't heard from a majority for a whole period steps down,
      // so a leader cut off in a minority stops accepting requests it could never commit
      if (this.o.checkQuorum && this.acked.size + 1 < this.majority) {
        this.becomeFollower(this.term, null, 'lost-quorum');
        return;
      }
      this.acked = new Set();
      this.setTimer('election', this.o.electionMax);
      return;
    }
    if (this.o.preVote) this.startPreVote();
    else this.startElection();
  }

  /** PreVote: ask whether an election could be won before disturbing anyone's term. */
  startPreVote() {
    this.role = PRECANDIDATE;
    this.leaderId = null;
    this.votes = new Set([this.id]);
    this.host.note('pre-vote');
    if (this.votes.size >= this.majority) {
      this.startElection();
      return;
    }
    for (const p of this.peers) {
      this.send(p, { type: 'RV', pre: true, term: this.term + 1, lastIndex: this.lastIndex(), lastTerm: this.lastTerm() });
    }
    this.resetElection();
  }

  startElection() {
    this.role = CANDIDATE;
    this.term += 1;
    this.votedFor = this.id;
    this.leaderId = null;
    this.persist();
    this.votes = new Set([this.id]);
    this.host.note('candidate');
    if (this.votes.size >= this.majority) {
      this.becomeLeader();
      return;
    }
    for (const p of this.peers) {
      this.send(p, { type: 'RV', pre: false, term: this.term, lastIndex: this.lastIndex(), lastTerm: this.lastTerm() });
    }
    this.resetElection();
  }

  becomeFollower(term, leader, why = 'follower') {
    const wasLeader = this.role === LEADER;
    if (term > this.term) {
      this.term = term;
      this.votedFor = null;
      this.persist();
    }
    const changed = this.role !== FOLLOWER || this.leaderId !== leader;
    this.role = FOLLOWER;
    this.leaderId = leader;
    this.votes = null;
    if (wasLeader) {
      this.stopTimer('heartbeat');
      // clients waiting on this leader will time out and retry; their sessions make retries safe
      this.pending.clear();
      this.reads = [];
    }
    if (changed) this.host.note(why);
    this.resetElection();
  }

  becomeLeader() {
    this.role = LEADER;
    this.leaderId = this.id;
    this.wonWith = [...(this.votes ?? [this.id])].sort(); // for the event feed
    this.votes = null;
    for (const p of this.peers) {
      this.nextIndex[p] = this.lastIndex() + 1;
      this.matchIndex[p] = 0;
      this.ackedRound[p] = 0;
    }
    this.acked = new Set();
    this.round = 0;
    this.reads = [];
    this.pending = new Map();
    // a no-op from the new term: committing it commits everything before it, and until it commits
    // this leader can't know its commit index is current, so reads wait for it
    if (!this.bugs.commitOldTerms) this.log.push({ term: this.term, cmd: { type: 'noop' } });
    this.noopIndex = this.lastIndex();
    this.persist();
    this.host.note('leader');
    this.broadcast();
    this.setTimer('heartbeat', this.o.heartbeat);
    this.setTimer('election', this.o.electionMax); // now the CheckQuorum period
    this.maybeCommit();
  }

  // ---------- messages ----------

  receive(from, m) {
    switch (m.type) {
      case 'RV': return this.onRequestVote(from, m);
      case 'RVR': return this.onVoteReply(from, m);
      case 'AE': return this.onAppend(from, m);
      case 'AER': return this.onAppendReply(from, m);
      case 'IS': return this.onSnapshot(from, m);
      case 'ISR': return this.onSnapshotReply(from, m);
      case 'REQ': return this.onClient(from, m);
      default: return undefined;
    }
  }

  logOk(m) {
    return this.bugs.noLogCheck || this.upToDate(m.lastIndex, m.lastTerm);
  }

  onRequestVote(from, m) {
    // while a leader is in contact with this server, ignore candidates (thesis section 4.2.3)
    const lease = this.o.checkQuorum && (this.role === LEADER
      || (this.leaderId !== null && this.host.now() - this.leaderSeen < this.o.electionMin));
    if (m.pre) {
      const granted = m.term > this.term && !lease && this.logOk(m);
      this.send(from, { type: 'RVR', pre: true, term: granted ? m.term : this.term, granted });
      return;
    }
    if (m.term > this.term) {
      if (lease) return;
      this.becomeFollower(m.term, null);
    }
    let granted = false;
    if (m.term === this.term && (this.votedFor === null || this.votedFor === from) && this.logOk(m)) {
      granted = true;
      if (this.votedFor !== from) {
        this.votedFor = from;
        this.persist(); // the vote must be on disk before the reply leaves
      }
      this.resetElection();
    }
    this.send(from, { type: 'RVR', pre: false, term: this.term, granted });
    if (granted) this.host.buggify('after-vote');
  }

  onVoteReply(from, m) {
    if (m.pre) {
      if (m.granted) {
        if (this.role !== PRECANDIDATE || m.term !== this.term + 1) return;
        this.votes.add(from);
        if (this.votes.size >= this.majority) this.startElection();
      } else if (m.term > this.term) {
        this.becomeFollower(m.term, null);
      }
      return;
    }
    if (m.term > this.term) {
      this.becomeFollower(m.term, null);
      return;
    }
    if (this.role !== CANDIDATE || m.term !== this.term || !m.granted) return;
    this.votes.add(from);
    if (this.votes.size >= this.majority) this.becomeLeader();
  }

  broadcast() {
    this.round++;
    for (const p of this.peers) this.sendAppend(p);
  }

  sendAppend(p) {
    const next = this.nextIndex[p];
    if (next <= this.snapIndex) {
      // the entries this follower needs are gone from the log: send the snapshot instead
      this.send(p, { type: 'IS', term: this.term, index: this.snapIndex, lastTerm: this.snapTerm, snap: this.snap, round: this.round });
      return;
    }
    const prev = next - 1;
    const last = Math.min(this.lastIndex(), prev + this.o.maxBatch);
    this.send(p, {
      type: 'AE',
      term: this.term,
      prevIndex: prev,
      prevTerm: this.termAt(prev),
      entries: this.log.slice(prev - this.snapIndex, last - this.snapIndex),
      commit: this.commitIndex,
      round: this.round,
    });
  }

  /** Accept a valid message from the current leader: follow it and restart the election timer. */
  heardFromLeader(from, term) {
    if (term > this.term || this.role !== FOLLOWER || this.leaderId !== from) this.becomeFollower(term, from);
    else this.resetElection();
    this.leaderSeen = this.host.now();
  }

  onAppend(from, m) {
    if (m.term < this.term) {
      this.send(from, { type: 'AER', term: this.term, reqTerm: m.term, success: false, round: m.round });
      return;
    }
    this.heardFromLeader(from, m.term);
    let prevIndex = m.prevIndex;
    let prevTerm = m.prevTerm;
    let entries = m.entries;
    const fail = (conflictIndex, conflictTerm) => this.send(from, {
      type: 'AER', term: this.term, reqTerm: m.term, success: false, conflictIndex, conflictTerm, round: m.round,
    });

    if (prevIndex < this.snapIndex) {
      // the start of this batch is inside our snapshot: committed, so it matches the leader's log
      const skip = Math.min(entries.length, this.snapIndex - prevIndex);
      if (skip) prevTerm = entries[skip - 1].term;
      prevIndex += skip;
      entries = entries.slice(skip);
      if (prevIndex < this.snapIndex) {
        this.send(from, { type: 'AER', term: this.term, reqTerm: m.term, success: true, match: prevIndex, round: m.round });
        return;
      }
    }
    if (prevIndex > this.lastIndex()) {
      fail(this.lastIndex() + 1, -1);
      return;
    }
    const t = this.termAt(prevIndex);
    if (t !== prevTerm) {
      // fast backtracking: tell the leader the conflicting term and where it starts here
      let first = prevIndex;
      while (first - 1 > this.snapIndex && this.termAt(first - 1) === t) first--;
      fail(first, t);
      return;
    }

    let changed = false;
    if (this.bugs.truncateOnAppend) {
      this.log.length = prevIndex - this.snapIndex;
      this.log.push(...entries);
      changed = true;
    } else {
      // skip entries we already have; truncate only at the first real conflict
      for (let i = 0; i < entries.length; i++) {
        const idx = prevIndex + 1 + i;
        if (idx <= this.lastIndex()) {
          if (this.termAt(idx) === entries[i].term) continue;
          this.log.length = idx - this.snapIndex - 1;
        }
        this.log.push(...entries.slice(i));
        changed = true;
        break;
      }
    }
    if (changed) this.persist();
    const match = prevIndex + entries.length;
    // commit only what this message proved matches the leader's log
    const commit = Math.min(m.commit, match);
    if (commit > this.commitIndex) {
      this.commitIndex = commit;
      this.applyCommitted();
    }
    this.send(from, { type: 'AER', term: this.term, reqTerm: m.term, success: true, match, round: m.round });
  }

  /** Bookkeeping common to every reply a leader gets from a follower in its own term. */
  heardFromFollower(from, round) {
    this.acked.add(from);
    if (round > this.ackedRound[from]) this.ackedRound[from] = round;
  }

  onAppendReply(from, m) {
    if (m.term > this.term) {
      this.becomeFollower(m.term, null);
      return;
    }
    // ignore replies to requests from an earlier term. A refusal of an old request can carry a
    // term that this server has since reached, so the reply's own term can't tell (the simulator
    // found this one: the stale refusal has no conflict index, and nextIndex became NaN)
    if (this.role !== LEADER || m.term !== this.term || m.reqTerm !== this.term) return;
    this.heardFromFollower(from, m.round);
    // Only a reply that tells the leader something new sends the follower more. A duplicated or
    // out-of-date reply used to send another batch too, starting a second copy of the stream that
    // catches a follower up. With the network duplicating messages, the copies multiplied: after a
    // long partition healed, the servers exchanged 257,000 messages in under a second and the run
    // never ended (the nightly fuzz found it, seed 2079302579). The heartbeat retries anything lost.
    if (m.success) {
      const advanced = m.match > this.matchIndex[from];
      if (advanced) this.matchIndex[from] = m.match;
      this.nextIndex[from] = this.matchIndex[from] + 1;
      this.maybeCommit();
      this.checkReads();
      if (advanced && this.nextIndex[from] <= this.lastIndex()) this.sendAppend(from);
      return;
    }
    let next = m.conflictIndex;
    if (m.conflictTerm > 0) {
      // if we have the follower's conflicting term, resume just after our last entry from it
      let i = this.lastIndex();
      while (i > this.snapIndex && this.termAt(i) > m.conflictTerm) i--;
      if (this.termAt(i) === m.conflictTerm) next = i + 1;
    }
    next = Math.max(this.matchIndex[from] + 1, Math.min(next, this.lastIndex() + 1));
    this.checkReads();
    // a refusal moves the probe back; one that doesn't (a duplicate, or a reply to an older probe)
    // is ignored rather than probing twice
    if (next < this.nextIndex[from]) {
      this.nextIndex[from] = next;
      this.sendAppend(from);
    }
  }

  onSnapshot(from, m) {
    if (m.term < this.term) {
      this.send(from, { type: 'ISR', term: this.term, reqTerm: m.term, index: 0, round: m.round });
      return;
    }
    this.heardFromLeader(from, m.term);
    if (m.index > this.commitIndex) {
      if (m.index <= this.lastIndex() && this.termAt(m.index) === m.lastTerm) {
        this.log = this.log.slice(m.index - this.snapIndex); // keep what follows the snapshot
      } else {
        this.log = [];
      }
      this.snapIndex = m.index;
      this.snapTerm = m.lastTerm;
      this.snap = m.snap;
      this.kv = new KV(m.snap);
      this.commitIndex = m.index;
      this.lastApplied = m.index;
      this.persist();
      this.host.installed(m.index, this.kv);
      this.host.note('install');
    }
    this.send(from, { type: 'ISR', term: this.term, reqTerm: m.term, index: m.index, round: m.round });
  }

  onSnapshotReply(from, m) {
    if (m.term > this.term) {
      this.becomeFollower(m.term, null);
      return;
    }
    if (this.role !== LEADER || m.term !== this.term || m.reqTerm !== this.term) return;
    this.heardFromFollower(from, m.round);
    const advanced = m.index > this.matchIndex[from]; // as for appends: only news sends more
    if (advanced) this.matchIndex[from] = m.index;
    this.nextIndex[from] = this.matchIndex[from] + 1;
    this.maybeCommit();
    this.checkReads();
    if (advanced && this.nextIndex[from] <= this.lastIndex()) this.sendAppend(from);
  }

  // ---------- commitment ----------

  maybeCommit() {
    if (this.role !== LEADER) return;
    for (let n = this.lastIndex(); n > this.commitIndex; n--) {
      // only an entry from the leader's own term is committed by counting replicas; earlier ones
      // become committed with it (section 5.4.2)
      if (this.termAt(n) !== this.term && !this.bugs.commitOldTerms) break;
      let count = 1;
      for (const p of this.peers) if (this.matchIndex[p] >= n) count++;
      if (count >= this.majority) {
        this.commitIndex = n;
        this.applyCommitted();
        return;
      }
    }
  }

  applyCommitted() {
    const upto = Math.min(this.commitIndex, this.lastIndex());
    while (this.lastApplied < upto) {
      const i = ++this.lastApplied;
      const e = this.entry(i);
      const result = this.kv.apply(e.cmd, !this.bugs.noDedup);
      this.host.applied(i, e, this.kv);
      const waiting = this.pending.get(i);
      if (waiting) {
        this.pending.delete(i);
        this.send(waiting.to, { type: 'REP', seq: waiting.seq, ok: true, result });
      }
    }
    this.checkReads();
    this.maybeSnapshot();
  }

  maybeSnapshot() {
    if (!this.o.snapshotEvery || this.lastApplied - this.snapIndex < this.o.snapshotEvery) return;
    this.snapTerm = this.termAt(this.lastApplied);
    this.snap = this.kv.snapshot();
    this.log = this.log.slice(this.lastApplied - this.snapIndex);
    this.snapIndex = this.lastApplied;
    this.persist();
    this.host.note('snapshot');
  }

  // ---------- clients ----------

  onClient(from, m) {
    if (this.role !== LEADER) {
      this.send(from, { type: 'REP', seq: m.seq, ok: false, leader: this.leaderId });
      return;
    }
    if (m.op === 'get' && this.o.readIndex) {
      this.read(from, m);
      return;
    }
    const s = this.kv.sessions[m.client];
    if (s && !this.bugs.noDedup) {
      if (s.seq === m.seq) {
        this.send(from, { type: 'REP', seq: m.seq, ok: true, result: s.result });
        return;
      }
      if (s.seq > m.seq) return; // a request the client has already moved on from
    }
    this.log.push({ term: this.term, cmd: { type: 'op', client: m.client, seq: m.seq, op: m.op, key: m.key, value: m.value } });
    this.persist();
    if (this.host.buggify('after-append')) return; // crashed before telling anyone
    this.pending.set(this.lastIndex(), { to: from, seq: m.seq });
    this.broadcast();
    this.maybeCommit();
  }

  /**
   * ReadIndex (thesis section 6.4): note the commit index, confirm with a round of heartbeats that
   * this server is still the leader, wait until the state machine has caught up, then answer.
   */
  read(from, m) {
    if (this.bugs.staleReads) {
      this.send(from, { type: 'REP', seq: m.seq, ok: true, result: this.kv.read(m.key) });
      return;
    }
    this.reads.push({ to: from, seq: m.seq, key: m.key, index: this.commitIndex, round: this.round + 1 });
    this.broadcast();
    this.checkReads();
  }

  checkReads() {
    if (this.role !== LEADER || !this.reads.length) return;
    const confirmed = r => {
      let n = 1;
      for (const p of this.peers) if (this.ackedRound[p] >= r) n++;
      return n >= this.majority;
    };
    this.reads = this.reads.filter(rd => {
      if (!confirmed(rd.round) || this.lastApplied < Math.max(rd.index, this.noopIndex)) return true;
      this.send(rd.to, { type: 'REP', seq: rd.seq, ok: true, result: this.kv.read(rd.key) });
      return false;
    });
  }
}

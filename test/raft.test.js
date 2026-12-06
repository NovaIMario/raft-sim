import test from 'node:test';
import assert from 'node:assert/strict';
import { RaftNode, LEADER, FOLLOWER, CANDIDATE } from '../js/raft.js';

// A hand-driven host: messages pile up in `out` and nothing is delivered unless a test does it.
function harness(ids = ['S1', 'S2', 'S3'], opts = {}) {
  const out = [];
  const disks = {};
  const applied = [];
  let now = 0;
  const make = (id, disk = null) => new RaftNode(id, ids, {
    now: () => now,
    randomInt: lo => lo,
    send: (to, msg) => out.push({ from: id, to, msg }),
    timer: () => {},
    persist: s => {
      disks[id] = structuredClone(s);
    },
    note: () => {},
    applied: (i, e) => applied.push({ id, i, e }),
    installed: () => {},
    buggify: () => false,
  }, { preVote: false, snapshotEvery: 0, ...opts }, disk);
  return { make, out, disks, applied, tick: t => { now = t; }, last: () => out[out.length - 1].msg };
}

let seq = 0;
const e = term => ({ term, cmd: { type: 'op', client: 'C9', seq: ++seq, op: 'put', key: 'x', value: `v${seq}` } });
const terms = n => n.log.map(x => x.term);
const ae = (term, prevIndex, prevTerm, entries, commit = 0) => ({ type: 'AE', term, prevIndex, prevTerm, entries, commit, round: 1 });
const timeout = n => n.onTimer('election', n.timers.election);

test('a server on its own elects itself and commits at once', () => {
  const h = harness(['S1']);
  const n = h.make('S1');
  timeout(n);
  assert.equal(n.role, LEADER);
  n.receive('C1', { type: 'REQ', client: 'C1', seq: 1, op: 'put', key: 'x', value: 'a' });
  assert.equal(n.kv.read('x'), 'a');
  assert.deepEqual(h.last(), { type: 'REP', seq: 1, ok: true, result: 'ok' });
});

test('votes: one per term, written to disk before the reply, only for up-to-date logs', () => {
  const h = harness();
  const v = h.make('S2');
  v.receive('S1', { type: 'RV', pre: false, term: 1, lastIndex: 0, lastTerm: 0 });
  assert.deepEqual(h.last(), { type: 'RVR', pre: false, term: 1, granted: true });
  assert.equal(h.disks.S2.votedFor, 'S1');
  v.receive('S3', { type: 'RV', pre: false, term: 1, lastIndex: 5, lastTerm: 1 });
  assert.equal(h.last().granted, false); // already voted in term 1
  // having just heard from a leader, a server ignores candidates outright (CheckQuorum's lease)
  v.receive('S1', ae(1, 0, 0, [e(1), e(1)]));
  const sent = h.out.length;
  v.receive('S3', { type: 'RV', pre: false, term: 2, lastIndex: 1, lastTerm: 1 });
  assert.equal(h.out.length, sent);
  assert.equal(v.term, 1);
  // later, a candidate whose log is behind ours still doesn't get the vote
  h.tick(1000);
  v.receive('S3', { type: 'RV', pre: false, term: 2, lastIndex: 1, lastTerm: 1 });
  assert.equal(h.last().granted, false);
  assert.equal(v.term, 2);
});

test('with the forgetVote bug the vote never reaches the disk', () => {
  const h = harness(['S1', 'S2', 'S3'], { bugs: { forgetVote: true } });
  const v = h.make('S2');
  v.receive('S1', { type: 'RV', pre: false, term: 1, lastIndex: 0, lastTerm: 0 });
  assert.equal(h.disks.S2.votedFor, null);
  const restarted = h.make('S2', h.disks.S2);
  restarted.receive('S3', { type: 'RV', pre: false, term: 1, lastIndex: 0, lastTerm: 0 });
  assert.equal(h.last().granted, true); // a second vote in term 1
});

test('a follower truncates its log only at a real conflict', () => {
  const h = harness();
  const f = h.make('S2');
  const a = [e(1), e(1), e(2), e(2)];
  f.receive('S1', ae(2, 0, 0, a));
  assert.deepEqual(terms(f), [1, 1, 2, 2]);
  // a reordered, older AppendEntries carrying a prefix must not delete the entries after it
  f.receive('S1', ae(2, 0, 0, a.slice(0, 2)));
  assert.deepEqual(terms(f), [1, 1, 2, 2]);
  // a new leader whose entry 3 is from term 3: entries 3 and 4 go
  f.receive('S3', ae(3, 2, 1, [e(3)]));
  assert.deepEqual(terms(f), [1, 1, 3]);
  // with the bug, the older message does delete them
  const hb = harness(['S1', 'S2', 'S3'], { bugs: { truncateOnAppend: true } });
  const g = hb.make('S2');
  g.receive('S1', ae(2, 0, 0, a));
  g.receive('S1', ae(2, 0, 0, a.slice(0, 2)));
  assert.deepEqual(terms(g), [1, 1]);
});

test('a rejected AppendEntries tells the leader where the conflicting term starts', () => {
  const h = harness();
  const f = h.make('S2');
  f.receive('S1', ae(2, 0, 0, [e(1), e(2), e(2), e(2)]));
  f.receive('S3', ae(3, 4, 3, [e(3)]));
  assert.deepEqual(h.last(), { type: 'AER', term: 3, reqTerm: 3, success: false, conflictIndex: 2, conflictTerm: 2, round: 1 });
  f.receive('S3', ae(3, 9, 3, []));
  assert.equal(h.last().conflictIndex, 5); // too short: resume after our last entry
  assert.equal(h.last().conflictTerm, -1);
});

test('a follower commits only what the leader has shown to match', () => {
  const h = harness();
  const f = h.make('S2');
  f.receive('S1', ae(1, 0, 0, [e(1), e(1), e(1)]));
  // a heartbeat that only vouches for entry 1, from a leader that has committed 3
  f.receive('S1', ae(1, 1, 1, [], 3));
  assert.equal(f.commitIndex, 1);
  f.receive('S1', ae(1, 3, 1, [], 3));
  assert.equal(f.commitIndex, 3);
  assert.equal(f.lastApplied, 3);
});

/** S1 holds an entry from term 2 that never committed, then wins term 3. */
function figure8(bugs = {}) {
  const h = harness(['S1', 'S2', 'S3'], { bugs });
  const l = h.make('S1');
  l.receive('S2', ae(2, 0, 0, [e(2)]));
  timeout(l);
  assert.equal(l.role, CANDIDATE);
  l.receive('S2', { type: 'RVR', pre: false, term: 3, granted: true });
  assert.equal(l.role, LEADER);
  return { h, l };
}

test('a leader never commits an earlier term\'s entry by counting replicas (Figure 8)', () => {
  const { l } = figure8();
  assert.deepEqual(terms(l), [2, 3]); // the term-2 entry, then the leader's no-op
  l.receive('S2', { type: 'AER', term: 3, reqTerm: 3, success: true, match: 1, round: 1 });
  assert.equal(l.commitIndex, 0, 'a majority holds entry 1, but it is from term 2');
  l.receive('S2', { type: 'AER', term: 3, reqTerm: 3, success: true, match: 2, round: 1 });
  assert.equal(l.commitIndex, 2, 'the no-op from term 3 commits, and entry 1 with it');
});

test('with the commitOldTerms bug, counting commits the old entry', () => {
  const { l } = figure8({ commitOldTerms: true });
  assert.deepEqual(terms(l), [2]); // and no no-op
  l.receive('S2', { type: 'AER', term: 3, reqTerm: 3, success: true, match: 1, round: 1 });
  assert.equal(l.commitIndex, 1);
});

test('a leader ignores replies to requests from an earlier term (a bug the simulator found)', () => {
  const { l } = figure8();
  const next = l.nextIndex.S2;
  // a refusal of a term-1 request that happens to carry the leader's current term
  l.receive('S2', { type: 'AER', term: 3, reqTerm: 1, success: false, round: 0 });
  assert.equal(l.nextIndex.S2, next);
  assert.ok(Number.isInteger(l.nextIndex.S2));
});

test('a higher term in any reply makes a leader step down', () => {
  const { l } = figure8();
  l.receive('S3', { type: 'AER', term: 7, reqTerm: 3, success: false, round: 1 });
  assert.equal(l.role, FOLLOWER);
  assert.equal(l.term, 7);
});

test('ReadIndex answers only after a majority confirms the leadership', () => {
  const { h, l } = figure8();
  l.receive('S2', { type: 'AER', term: 3, reqTerm: 3, success: true, match: 2, round: 1 }); // no-op committed
  const before = h.out.length;
  l.receive('C1', { type: 'REQ', client: 'C1', seq: 1, op: 'get', key: 'x' });
  const round = l.round;
  assert.ok(!h.out.slice(before).some(m => m.msg.type === 'REP'), 'no answer before confirmation');
  l.receive('S3', { type: 'AER', term: 3, reqTerm: 3, success: true, match: 2, round });
  const rep = h.out.slice(before).find(m => m.msg.type === 'REP');
  assert.ok(rep && rep.msg.ok);
});

test('a follower installs a snapshot and keeps the log that follows it', () => {
  const h = harness();
  const f = h.make('S2');
  const entries = [e(1), e(1), e(1), e(1)];
  f.receive('S1', ae(1, 0, 0, entries));
  const snap = { data: { x: 'from-snapshot' }, sessions: {} };
  f.receive('S1', { type: 'IS', term: 1, index: 2, lastTerm: 1, snap, round: 1 });
  assert.equal(f.snapIndex, 2);
  assert.equal(f.lastIndex(), 4); // entries 3 and 4 match, so they stay
  assert.equal(f.kv.read('x'), 'from-snapshot');
  assert.equal(f.commitIndex, 2);
  assert.deepEqual(h.last(), { type: 'ISR', term: 1, reqTerm: 1, index: 2, round: 1 });
});

test('a duplicated or out-of-date reply sends the follower nothing more', () => {
  // Every successful reply used to send the next batch, so each duplicated reply started another
  // copy of the stream that catches a follower up. With the network duplicating messages the
  // copies multiplied (the nightly fuzz found a run that exchanged 257,000 messages in under a
  // second, once a long partition healed).
  const h = harness(['S1', 'S2', 'S3'], { maxBatch: 2 });
  const n = h.make('S1');
  n.receive('S2', ae(1, 0, 0, [e(1), e(1), e(1), e(1)]));
  h.tick(1000);
  timeout(n);
  n.receive('S2', { type: 'RVR', pre: false, term: 2, granted: true });
  assert.equal(n.role, LEADER); // four entries from term 1, then the new leader's no-op at 5
  const probes = () => h.out.filter(o => o.to === 'S3' && o.msg.type === 'AE').map(o => o.msg.prevIndex);
  h.out.length = 0;
  const refusal = { type: 'AER', term: 2, reqTerm: 2, success: false, conflictIndex: 2, conflictTerm: -1, round: 1 };
  n.receive('S3', refusal);
  n.receive('S3', { ...refusal }); // delivered twice
  assert.deepEqual(probes(), [1], 'one probe back to where S3 log ends');
  const ok = match => ({ type: 'AER', term: 2, reqTerm: 2, success: true, match, round: 1 });
  n.receive('S3', ok(3));
  n.receive('S3', ok(3)); // twice again
  n.receive('S3', ok(2)); // and a late reply to an older batch
  assert.deepEqual(probes(), [1, 3], 'one next batch, not three');
  n.receive('S3', ok(5));
  assert.deepEqual(probes(), [1, 3], 'caught up: nothing more to send');
  assert.equal(n.matchIndex.S3, 5);
});

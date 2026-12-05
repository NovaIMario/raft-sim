// A deterministic discrete-event simulation of a Raft cluster, after the approach FoundationDB made
// famous: every source of nondeterminism (the network, timers, crashes, clients) is simulated from
// one seed, so a run that finds a bug can be replayed exactly, stepped through and shrunk.

import { RaftNode, RAFT_DEFAULTS, LEADER, CANDIDATE, PRECANDIDATE } from './raft.js';
import { EventQueue } from './queue.js';
import { stream } from './rng.js';
import { Observer } from './observer.js';
import { Client, CLIENT_DEFAULTS } from './client.js';
import { nemesis, describeFault, NEMESIS_DEFAULTS } from './nemesis.js';

export const NET_DEFAULTS = {
  min: 2, // one-way latency in ms, drawn from [min, max]
  max: 12,
  drop: 0.01,
  dup: 0.01,
  slow: 0.02, // chance of an extra delay of up to slowMax, which reorders messages
  slowMax: 150,
};

export const SIM_DEFAULTS = {
  seed: 1,
  nodes: 5,
  clients: 3,
  keys: ['x', 'y'],
  duration: 8000, // faults happen until here...
  heal: 4000, // ...then the cluster gets this long, fully repaired, to show it still makes progress
  faults: 'random', // or an explicit list (see nemesis.js)
  net: NET_DEFAULTS,
  nemesis: NEMESIS_DEFAULTS,
  client: CLIENT_DEFAULTS,
  raft: RAFT_DEFAULTS,
  checkEvery: 64, // events between log-matching checks
  buggify: {}, // point -> chance that a server crashes there (see raft.js host.buggify)
  maxEvents: 300000, // a runaway run (a livelocked bug) is cut off here; healthy runs need under 50,000
  stopOnViolation: false,
  feed: false, // keep a readable log of what happened, for the visualiser
};

export function config(cfg = {}) {
  const c = Object.fromEntries(Object.entries(cfg).filter(([, v]) => v !== undefined));
  return {
    ...SIM_DEFAULTS,
    ...c,
    net: { ...NET_DEFAULTS, ...c.net },
    nemesis: { ...NEMESIS_DEFAULTS, ...c.nemesis, kinds: { ...NEMESIS_DEFAULTS.kinds, ...c.nemesis?.kinds } },
    client: { ...CLIENT_DEFAULTS, ...c.client },
    raft: { ...RAFT_DEFAULTS, ...c.raft, bugs: { ...c.raft?.bugs } },
    buggify: { ...c.buggify },
  };
}

const isClient = id => id[0] === 'C';

export class Sim {
  constructor(cfg) {
    const c = (this.cfg = config(cfg));
    this.ids = Array.from({ length: c.nodes }, (_, i) => `S${i + 1}`);
    this.end = c.duration + c.heal;
    this.clientsStop = this.end - 300;
    this.time = 0;
    this.q = new EventQueue();
    this.netRng = stream(c.seed, 'net');
    this.bugRng = stream(c.seed, 'buggify');
    this.crashNext = null;
    this.nodeRng = Object.fromEntries(this.ids.map(id => [id, stream(c.seed, `node/${id}`)]));
    this.disks = {};
    this.nodes = {};
    this.inc = {};
    this.rate = {};
    this.cut = new Set(); // blocked links, as 'S1>S2'
    this.lossy = { p: 0, until: 0 };
    this.tagged = {}; // crash tag -> the server it hit
    this.history = [];
    this.violations = [];
    this.feed = c.feed ? [] : null;
    this.lastOk = -1;
    this.done = false;
    this.msgId = 0;
    this.stats = { events: 0, sent: 0, delivered: 0, lost: 0, elections: 0, leaders: 0, crashes: 0, buggified: 0, snapshots: 0, installs: 0 };
    this.observer = new Observer(this);
    for (const id of this.ids) {
      this.inc[id] = 0;
      this.rate[id] = 100;
      this.boot(id);
    }
    this.clients = {};
    for (let i = 1; i <= c.clients; i++) {
      const id = `C${i}`;
      this.clients[id] = new Client(this, id, stream(c.seed, `client/${id}`));
    }
    for (const cl of Object.values(this.clients)) cl.start();
    this.faults = Array.isArray(c.faults) ? c.faults : nemesis(stream(c.seed, 'nemesis'), this.ids, c.duration, c.nemesis);
    for (const f of this.faults) this.q.push(f.at, { k: 'fault', f }, 1);
    this.q.push(this.end, { k: 'end' }, 2);
  }

  // ---------- servers ----------

  boot(id) {
    const inc = ++this.inc[id];
    const host = {
      now: () => this.time,
      randomInt: (lo, hi) => this.nodeRng[id].int(lo, hi),
      send: (to, msg) => this.send(id, to, msg),
      timer: (name, delay, gen) => {
        // a skewed clock makes this server's timers fire early or late
        const d = Math.max(1, Math.floor((delay * this.rate[id] + 50) / 100));
        this.q.push(this.time + d, { k: 'timer', id, inc, name, gen });
      },
      persist: state => {
        this.disks[id] = state;
      },
      note: kind => this.note(id, kind),
      buggify: point => this.buggify(id, point),
      applied: (i, e, kv) => this.observer.applied(id, i, e, kv),
      installed: (i, kv) => this.observer.installed(id, i, kv),
    };
    this.nodes[id] = new RaftNode(id, this.ids, host, this.cfg.raft, this.disks[id] ?? null);
  }

  /**
   * BUGGIFY, after FoundationDB: at chosen points in its code a server may crash on the spot.
   * Random faults rarely land at the worst moment; these points put them there on purpose.
   */
  buggify(id, point) {
    const p = this.cfg.buggify[point];
    if (!p || this.crashNext || !this.bugRng.chance(p)) return false;
    this.crashNext = { id, point };
    return true;
  }

  crash(id) {
    this.nodes[id] = null;
    this.inc[id]++; // its pending timers die with it
    this.stats.crashes++;
  }

  /** The leader with the highest term among running servers, if any. */
  leader() {
    let best = null;
    for (const id of this.ids) {
      const n = this.nodes[id];
      if (n && n.role === LEADER && (!best || n.term > best.term)) best = n;
    }
    return best ? best.id : null;
  }

  note(id, kind) {
    const n = this.nodes[id];
    if (kind === 'candidate') this.stats.elections++;
    if (kind === 'snapshot') this.stats.snapshots++;
    if (kind === 'install') this.stats.installs++;
    if (this.feed) {
      const text = {
        'pre-vote': () => `${id} times out and asks whether it could win term ${n.term + 1} (pre-vote)`,
        candidate: () => `${id} starts an election for term ${n.term}`,
        leader: () => `${id} wins term ${n.term} with votes from ${n.wonWith.join(', ')}`,
        follower: () => `${id} follows ${n.leaderId ?? 'no one yet'} in term ${n.term}`,
        'lost-quorum': () => `${id} steps down: it hasn't heard from a majority (CheckQuorum)`,
        // every server compacts its own log; only the leader's is worth a line in the feed
        snapshot: () => (n.role === LEADER ? `${id} compacts its log: entries up to ${n.snapIndex} are now in a snapshot` : null),
        install: () => `${id} installs the leader's snapshot up to entry ${n.snapIndex}`,
      }[kind]?.();
      if (text) this.say(text, kind);
    }
    if (kind === 'leader') {
      this.stats.leaders++;
      this.observer.elected(id); // after the feed line, so a violation reads after the win that caused it
    }
  }

  say(text, kind = 'info') {
    if (this.feed) this.feed.push({ t: this.time, text, kind });
  }

  // ---------- the network ----------

  linked(a, b) {
    return !this.cut.has(`${a}>${b}`);
  }

  setGroups(groups) {
    this.cut.clear();
    for (let i = 0; i < groups.length; i++) {
      for (let j = 0; j < groups.length; j++) {
        if (i === j) continue;
        for (const a of groups[i]) for (const b of groups[j]) this.cut.add(`${a}>${b}`);
      }
    }
  }

  send(from, to, msg) {
    this.stats.sent++;
    const id = ++this.msgId;
    if (!this.linked(from, to)) {
      this.stats.lost++;
      return;
    }
    const net = this.cfg.net;
    const r = this.netRng;
    const p = net.drop + (this.time < this.lossy.until ? this.lossy.p : 0);
    if (r.chance(p)) {
      this.stats.lost++;
      return;
    }
    const copies = r.chance(net.dup) ? 2 : 1;
    for (let c = 0; c < copies; c++) {
      const delay = r.int(net.min, net.max) + (r.chance(net.slow) ? r.int(0, net.slowMax) : 0);
      this.q.push(this.time + delay, { k: 'msg', from, to, msg, sent: this.time, id });
    }
  }

  deliver(ev) {
    const { from, to, msg } = ev;
    if (isClient(to)) {
      this.stats.delivered++;
      this.clients[to].receive(from, msg);
      return;
    }
    const n = this.nodes[to];
    if (!n || !this.linked(from, to)) {
      this.stats.lost++; // the server is down, or the link was cut while the message was in flight
      return;
    }
    this.stats.delivered++;
    n.receive(from, msg);
  }

  // ---------- faults ----------

  fault(f) {
    let who = null;
    switch (f.kind) {
      case 'partition':
        this.setGroups(f.groups);
        break;
      case 'isolate':
        who = this.leader();
        if (who) this.setGroups([[who], this.ids.filter(x => x !== who)]);
        break;
      case 'heal':
        this.cut.clear();
        break;
      case 'crash':
        who = f.node ?? this.leader();
        if (f.tag) this.tagged[f.tag] = who;
        if (who && this.nodes[who]) this.crash(who);
        else who = null;
        break;
      case 'restart':
        who = f.node ?? this.tagged[f.tag] ?? null;
        if (who && !this.nodes[who]) this.boot(who);
        else who = null;
        break;
      case 'lossy':
        this.lossy = { p: f.p, until: this.time + f.for };
        break;
      case 'skew':
        this.rate[f.node] = f.rate;
        break;
      case 'heal-all':
        this.cut.clear();
        this.lossy = { p: 0, until: 0 };
        for (const id of this.ids) {
          this.rate[id] = 100;
          if (!this.nodes[id]) this.boot(id);
        }
        break;
      default:
        break;
    }
    const text = describeFault(f, who);
    if (text) this.say(f.manual ? `${text} (by hand)` : text, 'fault');
  }

  /** Inject a fault by hand at the current time (the visualiser's buttons). */
  inject(f) {
    const at = Math.floor(this.time) + 1;
    const fault = { ...f, at, manual: true };
    this.q.push(at, { k: 'fault', f: fault }, 1);
    return fault;
  }

  // ---------- running ----------

  step() {
    const ev = this.q.pop();
    if (!ev) {
      this.done = true;
      return false;
    }
    this.time = ev.time;
    this.stats.events++;
    switch (ev.k) {
      case 'msg':
        this.deliver(ev);
        break;
      case 'timer': {
        const n = this.nodes[ev.id];
        if (n && this.inc[ev.id] === ev.inc) n.onTimer(ev.name, ev.gen);
        break;
      }
      case 'client':
        this.clients[ev.id].onEvent(ev);
        break;
      case 'fault':
        this.fault(ev.f);
        break;
      case 'end':
        this.finish();
        return false;
      default:
        break;
    }
    if (this.crashNext) {
      const { id, point } = this.crashNext;
      this.crashNext = null;
      if (this.nodes[id]) {
        this.crash(id);
        this.stats.buggified++;
        this.say(`${id} crashes ${point === 'after-vote' ? 'just after granting a vote' : 'just after appending an entry'} (BUGGIFY)`, 'fault');
        const back = this.time + (point === 'after-vote' ? this.bugRng.int(1, 10) : this.bugRng.int(20, 400));
        this.q.push(back, { k: 'fault', f: { at: back, kind: 'restart', node: id } }, 1);
      }
    }
    if (this.stats.events % this.cfg.checkEvery === 0) this.observer.logMatching();
    if (this.stats.events >= this.cfg.maxEvents) {
      this.observer.violation('runaway', `still running after ${this.cfg.maxEvents.toLocaleString('en-US')} events`);
      this.finish(false);
      return false;
    }
    if (this.cfg.stopOnViolation && this.violations.length) {
      this.finish(false);
      return false;
    }
    return true;
  }

  /** Process every event up to time t (the visualiser calls this once per animation frame). */
  runUntil(t) {
    while (!this.done && this.q.size && this.q.peek().time <= t) {
      if (!this.step()) break;
    }
    if (!this.done) this.time = Math.max(this.time, t);
  }

  run() {
    while (!this.done && this.step());
    return this;
  }

  finish(checkLiveness = true) {
    this.done = true;
    for (const r of this.history) if (r.status === 'pending') r.status = 'info';
    this.observer.logMatching();
    // liveness: with every fault repaired, the cluster must serve requests again
    if (checkLiveness && this.cfg.heal >= 1000 && this.lastOk < this.cfg.duration + this.cfg.heal / 2) {
      this.observer.violation('liveness',
        `no request completed in the ${this.cfg.heal / 2000} s from ${this.cfg.duration / 1000 + this.cfg.heal / 2000} s, though every fault was repaired at ${this.cfg.duration / 1000} s`);
    }
  }

  // ---------- views for the visualiser and the reports ----------

  /** Messages on the wire right now. */
  inFlight() {
    return this.q.h.filter(ev => ev.k === 'msg');
  }

  roleOf(id) {
    const n = this.nodes[id];
    if (!n) return 'down';
    return n.role;
  }
}

export { LEADER, CANDIDATE, PRECANDIDATE };

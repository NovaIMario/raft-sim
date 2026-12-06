import test from 'node:test';
import assert from 'node:assert/strict';
import { Sim } from '../js/sim.js';
import { runCase } from '../js/run.js';
import { swarm } from '../js/swarm.js';
import { LEADER } from '../js/raft.js';

const calm = { net: { drop: 0, dup: 0, slow: 0 }, faults: [] };
const fingerprint = sim => JSON.stringify({ h: sim.history, s: sim.stats, v: sim.violations });

test('a run is a pure function of its configuration', () => {
  const a = new Sim(swarm(11)).run();
  const b = new Sim(swarm(11)).run();
  assert.equal(fingerprint(a), fingerprint(b));
  assert.notEqual(fingerprint(a), fingerprint(new Sim(swarm(12)).run()));
});

test('a calm cluster elects one leader, serves every request and stays in agreement', () => {
  const sim = new Sim({ ...calm, seed: 3, nodes: 3, duration: 3000, heal: 0 }).run();
  assert.equal(sim.stats.leaders, 1);
  assert.ok(sim.history.length > 100);
  assert.ok(sim.history.every(h => h.status === 'ok' || h.call > 2600), 'only requests cut off by the end may be open');
  const states = sim.ids.map(id => sim.nodes[id]).map(n => n.lastApplied);
  assert.ok(Math.max(...states) - Math.min(...states) <= 5);
  assert.deepEqual(sim.violations, []);
});

/** Run until `at`, then cut one follower off from everyone else. */
function isolateFollower(raft) {
  const sim = new Sim({ ...calm, seed: 4, duration: 4000, heal: 0, raft });
  sim.runUntil(800);
  const id = sim.ids.find(x => sim.roleOf(x) === 'follower');
  sim.inject({ kind: 'partition', groups: [[id], sim.ids.filter(x => x !== id)] });
  const before = sim.nodes[id].term;
  sim.runUntil(3000);
  return { sim, id, before };
}

test('PreVote stops a cut-off server from inflating its term', () => {
  const on = isolateFollower({ preVote: true });
  assert.equal(on.sim.nodes[on.id].term, on.before);
  const off = isolateFollower({ preVote: false });
  assert.ok(off.sim.nodes[off.id].term > off.before + 3, 'without PreVote it keeps starting elections');
});

/** Run until `at`, then cut the leader off. */
function isolateLeader(raft) {
  const sim = new Sim({ ...calm, seed: 5, duration: 4000, heal: 0, raft });
  sim.runUntil(800);
  const old = sim.leader();
  sim.inject({ kind: 'isolate' });
  sim.runUntil(800 + 2 * 300 + 100);
  return { sim, old };
}

test('CheckQuorum makes a cut-off leader step down; the majority elects another', () => {
  const on = isolateLeader({ checkQuorum: true });
  assert.notEqual(on.sim.roleOf(on.old), LEADER);
  const fresh = on.sim.leader();
  assert.ok(fresh && fresh !== on.old);
  const off = isolateLeader({ checkQuorum: false });
  assert.equal(off.sim.roleOf(off.old), LEADER, 'without CheckQuorum it carries on, believing it leads');
});

test('a cluster that cannot recover is reported for liveness', () => {
  const faults = [{ at: 200, kind: 'crash', node: 'S1' }, { at: 200, kind: 'crash', node: 'S2' }];
  const sim = new Sim({ ...calm, seed: 6, nodes: 3, faults, duration: 1000, heal: 3000 }).run();
  assert.deepEqual(sim.violations.map(v => v.kind), ['liveness']);
});

test('crashes, restarts and snapshots lose nothing that was committed', () => {
  const faults = [
    { at: 600, kind: 'crash', node: 'S2' },
    { at: 900, kind: 'crash', tag: 1 },
    { at: 1500, kind: 'restart', tag: 1 },
    { at: 2500, kind: 'restart', node: 'S2' },
  ];
  const r = runCase({ seed: 7, faults, duration: 3500, heal: 2000, raft: { snapshotEvery: 16 } });
  assert.deepEqual(r.violations, []);
  assert.ok(r.sim.stats.snapshots > 10);
  assert.ok(r.sim.stats.installs >= 1, 'S2 was too far behind for the log, so it got a snapshot');
});

test('a fault injected while running replays identically from the configuration', () => {
  const live = new Sim({ seed: 8, duration: 3000, heal: 1000 });
  live.runUntil(1234);
  const f = live.inject({ kind: 'crash', node: 'S3' });
  live.run();
  const replay = new Sim({ seed: 8, duration: 3000, heal: 1000 });
  replay.q.push(f.at, { k: 'fault', f }, 1);
  replay.run();
  assert.equal(fingerprint(live), fingerprint(replay));
});

test('the correct implementation survives 150 random swarm runs', () => {
  const failures = [];
  for (let seed = 1; seed <= 150; seed++) {
    const r = runCase(swarm(seed));
    if (r.violations.length || r.lin.ok !== true) failures.push({ seed, v: r.violations, lin: r.lin.ok });
  }
  assert.deepEqual(failures, []);
});

test('a long partition heals without a message storm', () => {
  // The shrunk repro of the first failure the nightly fuzz found (seed 2079302579): two servers
  // cut off for 6.6 seconds while the rest carry on. When the partition healed, duplicated replies
  // multiplied the streams catching them up until the run passed 300,000 events.
  const sim = new Sim({
    seed: 2079302579, nodes: 5, clients: 3, keys: ['x'], duration: 8000, heal: 1300,
    faults: [{ at: 1391, kind: 'partition', groups: [['S5', 'S2'], ['S4', 'S1', 'S3']] }, { at: 8000, kind: 'heal-all' }],
    net: { min: 3, max: 6, drop: 0, dup: 0.03, slow: 0, slowMax: 400 },
    client: { timeout: 220, giveUp: 2000, think: 40, gets: 40, puts: 30 },
    raft: { electionMin: 150, electionMax: 300, heartbeat: 50, maxBatch: 4, snapshotEvery: 0, preVote: true, checkQuorum: true, readIndex: false, bugs: {} },
  }).run();
  assert.deepEqual(sim.violations, []);
  assert.ok(sim.stats.events < 50000, `${sim.stats.events} events`);
  // 550 entries behind when it healed; one stream of batches of four gets them most of the way
  // back in the 1.3 seconds left, while the clients keep writing
  const applied = sim.ids.map(id => sim.nodes[id].lastApplied);
  assert.ok(Math.min(...applied) >= 0.9 * Math.max(...applied), `the cut-off servers are catching up: ${applied}`);
});

// Swarm testing (Groce, Zhang, Eide, Chen and Regehr, ISSTA 2012). Instead of one configuration with
// every fault switched on, each seed draws its own: cluster size, network quality, which faults the
// nemesis may use, which optional Raft features are on, and whether BUGGIFY crash points fire.
// Features mask each other's bugs (PreVote hides a lost vote, CheckQuorum shortens stale reads), so
// switching some off in some runs finds bugs that a fixed mix rarely reaches.

import { stream } from './rng.js';
import { NEMESIS_DEFAULTS } from './nemesis.js';

export function swarm(seed) {
  const r = stream(seed, 'swarm');
  const kinds = {};
  for (const [k, w] of Object.entries(NEMESIS_DEFAULTS.kinds)) kinds[k] = r.chance(0.6) ? w : 0;
  if (!Object.values(kinds).some(Boolean)) kinds.partition = NEMESIS_DEFAULTS.kinds.partition;
  return {
    seed,
    nodes: r.pick([3, 5]),
    clients: r.int(2, 4),
    keys: ['x', 'y', 'z'].slice(0, r.int(1, 3)),
    net: {
      min: r.int(1, 3),
      max: r.pick([6, 12, 20]),
      drop: r.pick([0, 0.01, 0.05]),
      dup: r.pick([0, 0.01, 0.03]),
      slow: r.pick([0, 0.02, 0.08]),
      slowMax: r.pick([50, 150, 400]),
    },
    nemesis: { gapMin: r.pick([100, 250]), gapMax: r.pick([600, 1200, 2000]), kinds },
    raft: {
      electionMax: r.pick([300, 300, 180]), // a narrow spread of timeouts makes split votes common
      preVote: r.chance(0.75),
      checkQuorum: r.chance(0.75),
      readIndex: r.chance(0.8),
      maxBatch: r.pick([4, 32]),
      snapshotEvery: r.pick([0, 16, 64]),
    },
    buggify: {
      'after-vote': r.chance(0.35) ? 0.25 : 0,
      'after-append': r.chance(0.35) ? 0.05 : 0,
    },
  };
}

/** A short description of a swarm configuration, for reports. */
export function describeSwarm(c) {
  const on = Object.entries(c.nemesis.kinds).filter(([, w]) => w).map(([k]) => k);
  const raft = ['preVote', 'checkQuorum', 'readIndex'].filter(k => c.raft[k]);
  const bug = Object.entries(c.buggify).filter(([, p]) => p).map(([k]) => k);
  return `${c.nodes} servers, ${c.clients} clients, faults: ${on.join(', ')}; Raft: ${raft.join(', ') || 'no options'}`
    + `${bug.length ? `; BUGGIFY: ${bug.join(', ')}` : ''}`;
}

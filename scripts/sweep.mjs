// Seed sweeps.
//
//   node scripts/sweep.mjs [--seeds 1000] [--bug-seeds 5000]
//       The correct implementation over swarm seeds 1..seeds, then each injected bug over seeds
//       1..bug-seeds: how often it is found, by which check, and its first failures shrunk to short
//       repros for the visualiser. Writes data/results.json.
//
//   node scripts/sweep.mjs --fuzz [--seeds 3000] [--from N]
//       Nightly fuzzing: fresh seeds for the correct implementation. Prints any failure, shrunk,
//       and exits 1 if there is one. Writes nothing.

import fs from 'node:fs';
import { runCase } from '../js/run.js';
import { swarm, describeSwarm } from '../js/swarm.js';
import { shrink, explicit } from '../js/shrink.js';
import { BUGS } from '../js/raft.js';

const args = process.argv.slice(2);
const opt = (name, def) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? Number(args[i + 1]) : def;
};
const fuzz = args.includes('--fuzz');
const seeds = opt('seeds', fuzz ? 3000 : 1000);
const from = opt('from', fuzz ? Math.floor(Date.now() / 86400000) * 100000 : 1);
// the rarest bug, Figure 8, is caught by about one seed in 1,000: 2,000 seeds could miss it
const bugSeeds = opt('bug-seeds', 5000);
const t0 = performance.now();
const pct = (xs, p) => xs[Math.min(xs.length - 1, Math.floor(p * xs.length))];

// ---------- the correct implementation ----------
const totals = { runs: 0, simulatedMs: 0, events: 0, sent: 0, delivered: 0, lost: 0, elections: 0, leaders: 0, crashes: 0, buggified: 0, snapshots: 0, installs: 0, ops: 0, okOps: 0, indeterminate: 0, checkerSteps: 0 };
const configs = { three: 0, five: 0, preVoteOff: 0, checkQuorumOff: 0, buggify: 0 };
const latencies = [];
const failures = [];
for (let seed = from; seed < from + seeds; seed++) {
  const cfg = swarm(seed);
  const r = runCase(cfg);
  const s = r.sim.stats;
  totals.runs++;
  totals.simulatedMs += r.sim.end;
  for (const k of ['events', 'sent', 'delivered', 'lost', 'elections', 'leaders', 'crashes', 'buggified', 'snapshots', 'installs']) totals[k] += s[k];
  for (const h of r.sim.history) {
    totals.ops++;
    if (h.status === 'ok') {
      totals.okOps++;
      latencies.push(h.ret - h.call);
    } else totals.indeterminate++;
  }
  totals.checkerSteps += r.lin.steps ?? 0;
  configs[cfg.nodes === 3 ? 'three' : 'five']++;
  if (!cfg.raft.preVote) configs.preVoteOff++;
  if (!cfg.raft.checkQuorum) configs.checkQuorumOff++;
  if (Object.values(cfg.buggify).some(Boolean)) configs.buggify++;
  if (r.violations.length || r.lin.ok !== true) {
    const kind = r.violations[0]?.kind ?? 'checker-gave-up';
    failures.push({ seed, kind, detail: r.violations[0]?.detail ?? '', setup: describeSwarm(cfg) });
    console.log(`FAIL seed ${seed}: ${kind}: ${r.violations[0]?.detail ?? ''}`);
  }
  if ((seed - from + 1) % 250 === 0) console.log(`  ${seed - from + 1}/${seeds} correct runs`);
}
latencies.sort((a, b) => a - b);
const correct = {
  from,
  seeds,
  failures,
  totals,
  configs,
  latency: { p50: pct(latencies, 0.5), p90: pct(latencies, 0.9), p99: pct(latencies, 0.99), max: latencies[latencies.length - 1] },
  msPerRun: Math.round((performance.now() - t0) / seeds * 10) / 10,
};
console.log(`correct: ${seeds} runs, ${failures.length} failures, ${correct.msPerRun} ms per run`);

if (fuzz) {
  if (failures.length) {
    const f = failures[0];
    const shrunk = shrink(explicit(swarm(f.seed)), f.kind);
    console.log('Shrunk repro:', JSON.stringify(shrunk.config));
    console.log(`${shrunk.after.faults} faults, ${shrunk.after.duration} ms: ${shrunk.violation.detail}`);
  }
  if (process.env.GITHUB_STEP_SUMMARY) {
    fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY,
      `### Fuzzing seeds ${from}–${from + seeds - 1}\n\n${failures.length ? `**${failures.length} failing seeds**, first ${failures[0].seed}: ${failures[0].kind}` : 'No violations.'}\n\n`
      + `${totals.events.toLocaleString('en-US')} events, ${totals.okOps.toLocaleString('en-US')} operations checked for linearizability, `
      + `${totals.crashes.toLocaleString('en-US')} crashes, ${totals.elections.toLocaleString('en-US')} elections.\n`);
  }
  process.exit(failures.length ? 1 : 0);
}

// ---------- the injected bugs ----------
// Which optional features a swarm configuration switched off, or which BUGGIFY points it armed: comparing
// the failing seeds with all seeds shows which features were hiding a bug.
const FEATURES = {
  preVoteOff: c => !c.raft.preVote,
  checkQuorumOff: c => !c.raft.checkQuorum,
  readIndexOff: c => !c.raft.readIndex,
  buggifyAfterVote: c => c.buggify['after-vote'] > 0,
  buggifyAfterAppend: c => c.buggify['after-append'] > 0,
  narrowTimeouts: c => c.raft.electionMax < 300,
  threeServers: c => c.nodes === 3,
};
const featureCounts = cfgs => Object.fromEntries(Object.entries(FEATURES).map(([k, f]) => [k, cfgs.filter(f).length]));
const allSeeds = featureCounts(Array.from({ length: bugSeeds }, (_, i) => swarm(i + 1)));

const bugs = [];
for (const [bug, description] of Object.entries(BUGS)) {
  const tb = performance.now();
  const kinds = {};
  const hits = [];
  for (let seed = 1; seed <= bugSeeds; seed++) {
    const cfg = { ...swarm(seed), stopOnViolation: true };
    cfg.raft.bugs = { [bug]: true };
    const r = runCase(cfg);
    if (!r.violations.length) continue;
    const kind = r.violations[0].kind;
    kinds[kind] = (kinds[kind] ?? 0) + 1;
    hits.push({ seed, kind });
  }
  const features = featureCounts(hits.map(h => swarm(h.seed)));
  // shrink the first few failures and keep the smallest repro
  let repro = null;
  for (const hit of hits.slice(0, 3)) {
    const cfg = swarm(hit.seed);
    cfg.raft.bugs = { [bug]: true };
    try {
      const s = shrink(cfg, hit.kind);
      const size = c => c.after.faults * 100000 + c.after.duration;
      if (!repro || size(s) < size(repro)) repro = { seed: hit.seed, ...s };
    } catch (e) {
      console.log(`  could not shrink ${bug} seed ${hit.seed}: ${e.message}`);
    }
  }
  bugs.push({
    bug,
    description,
    seeds: bugSeeds,
    found: hits.length,
    firstSeed: hits[0]?.seed ?? null,
    failingSeeds: hits.slice(0, 20).map(h => h.seed),
    kinds,
    features,
    repro: repro && {
      seed: repro.seed,
      config: repro.config,
      violation: repro.violation,
      before: repro.before,
      after: repro.after,
      runs: repro.runs,
      setup: describeSwarm(repro.config),
    },
    seconds: Math.round((performance.now() - tb) / 100) / 10,
  });
  console.log(`${bug}: found in ${hits.length}/${bugSeeds}, first seed ${hits[0]?.seed}, ${JSON.stringify(kinds)}`
    + `${repro ? `; repro ${repro.before.faults}->${repro.after.faults} faults, ${repro.after.duration} ms` : ''}`);
}

const out = {
  generated: new Date().toISOString(),
  node: process.version,
  correct,
  allSeeds,
  bugs,
  seconds: Math.round((performance.now() - t0) / 1000),
};
fs.mkdirSync('data', { recursive: true });
fs.writeFileSync('data/results.json', JSON.stringify(out));
console.log(`wrote data/results.json (${fs.statSync('data/results.json').size} bytes) in ${out.seconds} s`);

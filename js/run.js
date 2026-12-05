// One complete run: simulate, then check the client history for linearizability.

import { Sim } from './sim.js';
import { checkHistory } from './linear.js';

export function runCase(cfg) {
  const sim = new Sim(cfg).run();
  const violations = sim.violations.slice();
  const lin = checkHistory(sim.history);
  if (lin.ok === false) violations.push({ kind: 'linearizability', time: lin.time, detail: lin.explanation });
  return { sim, violations, lin };
}

/** Summary numbers for one run, for sweeps and reports. */
export function summarise({ sim, violations, lin }) {
  const ops = sim.history;
  const ok = ops.filter(o => o.status === 'ok');
  return {
    seed: sim.cfg.seed,
    violations: violations.map(v => v.kind),
    linearizable: lin.ok,
    ops: ops.length,
    okOps: ok.length,
    indeterminate: ops.length - ok.length,
    checkerSteps: lin.steps ?? 0,
    ...sim.stats,
  };
}

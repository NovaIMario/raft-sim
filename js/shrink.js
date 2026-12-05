// Shrinking a failing run to a smaller one that fails the same way, so the replay shows only what
// matters. Faults are data, so the schedule can be cut down by delta debugging (Zeller and
// Hildebrandt 2002). The run is also shortened and its setup simplified wherever that still fails.

import { runCase } from './run.js';
import { Sim, config } from './sim.js';

/**
 * The run's full configuration, every default included, with its fault schedule written out: it
 * can be edited, and it replays the same run even if the defaults change later.
 */
export function explicit(cfg) {
  const full = structuredClone(config(cfg));
  if (!Array.isArray(full.faults)) full.faults = structuredClone(new Sim(full).faults);
  return full;
}

/**
 * ddmin, complement form: repeatedly try dropping a chunk of the list, keep any drop that still
 * fails, and refine the chunks until no single item can go.
 */
export function ddmin(items, fails) {
  let n = 2;
  while (items.length >= 2) {
    const size = Math.ceil(items.length / n);
    let reduced = false;
    for (let i = 0; i < items.length; i += size) {
      const rest = items.slice(0, i).concat(items.slice(i + size));
      if (fails(rest)) {
        items = rest;
        n = Math.max(n - 1, 2);
        reduced = true;
        break;
      }
    }
    if (!reduced) {
      if (n >= items.length) break;
      n = Math.min(items.length, n * 2);
    }
  }
  if (items.length === 1 && fails([])) return [];
  return items;
}

const failure = (r, kind) => r.violations.find(v => v.kind === kind);

/**
 * @param {object} cfg a configuration that fails with a violation of `kind`
 * @returns {{config, violation, runs, before, after}}
 */
export function shrink(cfg, kind, { maxRuns = 250 } = {}) {
  let runs = 0;
  let best = explicit(cfg);
  let bestFail = failure(runCase(best), kind);
  if (!bestFail) throw new Error(`the configuration does not fail with ${kind}`);
  const body = c => c.faults.filter(f => f.kind !== 'heal-all');
  // the final heal-all ends every schedule and is not counted as a fault, before or after
  const before = { faults: body(best).length, duration: best.duration, clients: best.clients };

  // try a candidate; keep it if it still fails the same way
  const attempt = cand => {
    if (runs >= maxRuns) return false;
    runs++;
    const v = failure(runCase(cand), kind);
    if (!v) return false;
    best = cand;
    bestFail = v;
    return true;
  };
  const withFaults = (c, faults) => ({ ...c, faults: [...faults, { at: c.duration, kind: 'heal-all' }] });

  // 1. stop the run soon after the failure (not for liveness, which needs the whole repaired period)
  const cut = () => {
    if (kind === 'liveness') return;
    const stop = Math.max(500, Math.ceil((bestFail.time + 400) / 100) * 100);
    if (stop >= best.duration + best.heal) return;
    if (stop <= best.duration) {
      attempt(withFaults({ ...best, duration: stop, heal: 0 }, body(best).filter(f => f.at < stop)));
    } else {
      attempt({ ...best, heal: stop - best.duration }); // the failure came after the repair: keep it
    }
  };
  cut();

  // 2. drop every fault that isn't needed
  const dd = () => {
    const kept = ddmin(body(best), fs => attempt(withFaults(best, fs)));
    if (kept.length < body(best).length) attempt(withFaults(best, kept));
  };
  dd();

  // 3. simplify the setup, one change at a time
  for (let c = best.clients - 1; c >= 1; c--) if (!attempt({ ...best, clients: c })) break;
  if (best.keys.length > 1) attempt({ ...best, keys: best.keys.slice(0, 1) });
  for (const k of ['drop', 'dup', 'slow']) if (best.net[k]) attempt({ ...best, net: { ...best.net, [k]: 0 } });
  for (const p of Object.keys(best.buggify ?? {})) {
    if (best.buggify[p]) attempt({ ...best, buggify: { ...best.buggify, [p]: 0 } });
  }

  // 4. a second pass: with a simpler setup, more faults may go, and the run may end sooner
  dd();
  cut();

  return {
    config: best,
    violation: bestFail,
    runs,
    before,
    after: { faults: body(best).length, duration: best.duration, clients: best.clients },
  };
}

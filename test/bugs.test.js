import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { runCase } from '../js/run.js';
import { swarm } from '../js/swarm.js';
import { ddmin, explicit } from '../js/shrink.js';
import { BUGS } from '../js/raft.js';

// The first swarm seed that catches each injected bug (from scripts/sweep.mjs). If a change to the
// simulator or to Raft moves these, the sweep has to be rerun and this table updated.
const PINNED = {
  staleReads: [13, 'linearizability'],
  noDedup: [1, 'linearizability'],
  forgetVote: [45, 'election-safety'],
  noLogCheck: [2, 'leader-completeness'],
  commitOldTerms: [2170, 'leader-completeness'],
  truncateOnAppend: [1, 'leader-completeness'],
};

test('every injected bug has a pinned seed', () => {
  assert.deepEqual(Object.keys(PINNED).sort(), Object.keys(BUGS).sort());
});

for (const [bug, [seed, kind]] of Object.entries(PINNED)) {
  test(`seed ${seed} catches ${bug} by ${kind}, and passes without the bug`, () => {
    const cfg = { ...swarm(seed), stopOnViolation: true };
    cfg.raft.bugs = { [bug]: true };
    assert.equal(runCase(cfg).violations[0]?.kind, kind);
    assert.deepEqual(runCase(swarm(seed)).violations, []);
  });
}

const results = JSON.parse(fs.readFileSync(new URL('../data/results.json', import.meta.url), 'utf8'));

for (const b of results.bugs) {
  test(`the shrunk repro of ${b.bug} on the site still fails the same way`, () => {
    const { config, violation } = b.repro;
    const r = runCase(config);
    const v = r.violations.find(x => x.kind === violation.kind);
    assert.ok(v, `expected ${violation.kind}, got ${JSON.stringify(r.violations)}`);
    assert.equal(v.time, violation.time);
    // the observer's reports are fixed text; the checker's explanation is worded for people and may change
    if (v.kind !== 'linearizability') assert.equal(v.detail, violation.detail);
    // the same run with the bug switched off passes, so the bug is what it shows
    assert.deepEqual(runCase({ ...config, raft: { ...config.raft, bugs: {} } }).violations, []);
  });
}

test('ddmin cuts a list down to the items the failure needs', () => {
  const items = Array.from({ length: 40 }, (_, i) => i);
  let calls = 0;
  const kept = ddmin(items, xs => {
    calls++;
    return xs.includes(3) && xs.includes(29);
  });
  assert.deepEqual(kept, [3, 29]);
  assert.ok(calls < 80, `${calls} calls`);
  assert.deepEqual(ddmin(items, () => true), []);
  assert.deepEqual(ddmin([7], xs => xs.includes(7)), [7]);
});

test('a configuration with its faults written out replays the same run', () => {
  const cfg = swarm(21);
  const full = explicit(cfg);
  assert.ok(Array.isArray(full.faults) && full.faults.length > 2);
  const a = runCase(cfg).sim;
  const b = runCase(full).sim;
  assert.deepEqual(b.history, a.history);
  assert.deepEqual(b.stats, a.stats);
});

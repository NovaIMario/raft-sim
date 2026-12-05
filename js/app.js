// The page: load a scenario, play it, let the reader break the cluster, and show what the checks
// found. A run is its configuration plus the faults injected by hand (each with the moment it was
// injected), so seeking backwards rebuilds the simulation and replays it exactly.

import { Sim } from './sim.js';
import { checkHistory } from './linear.js';
import { swarm, describeSwarm } from './swarm.js';
import { BUGS } from './raft.js';
import { ClusterView, LogView, HistoryView, FeedView, Tip, secs } from './view.js';

const $ = sel => document.querySelector(sel);
const fmt = n => n.toLocaleString('en-US');
const clamp = (x, lo, hi) => Math.min(hi, Math.max(lo, x));
const KIND = {
  'election-safety': 'election safety',
  'leader-completeness': 'leader completeness',
  'log-matching': 'log matching',
  'state-machine-safety': 'state machine safety',
  linearizability: 'linearizability',
  liveness: 'liveness',
  runaway: 'runaway run',
};

// ---------------------------------------------------------------- scenarios

const calmNet = { drop: 0, dup: 0, slow: 0 };
const SCENARIOS = [
  {
    id: 'calm',
    label: 'A calm cluster',
    note: 'No faults. One server times out first, wins the election, and then replicates every client request to the others; the entries turn solid once a majority holds them.',
    cfg: seed => ({ seed, duration: 5000, heal: 0, faults: [], net: calmNet }),
  },
  {
    id: 'isolate',
    label: 'The leader is cut off',
    note: 'At 1.5 s the leader loses touch with everyone. CheckQuorum makes it step down once it stops hearing from a majority, the others elect a new leader, and at 4 s the old one rejoins as a follower.',
    cfg: seed => ({ seed, duration: 6000, heal: 0, net: calmNet, faults: [{ at: 1500, kind: 'isolate' }, { at: 4000, kind: 'heal' }] }),
  },
  {
    id: 'split',
    label: 'A partition',
    note: 'At 1.2 s the network splits into {S1, S2} and {S3, S4, S5}. Only the side with a majority can commit; a leader on the small side steps down. At 3.8 s the network heals and the small side catches up.',
    cfg: seed => ({ seed, duration: 6000, heal: 0, net: calmNet, faults: [{ at: 1200, kind: 'partition', groups: [['S1', 'S2'], ['S3', 'S4', 'S5']] }, { at: 3800, kind: 'heal' }] }),
  },
  {
    id: 'crash',
    label: 'Crashes and restarts',
    note: 'The leader crashes at 1.2 s, then two followers go down together. A majority is still up, so the cluster keeps serving. Restarted servers read their disk and catch up, by snapshot if they are far behind.',
    cfg: seed => ({
      seed,
      duration: 6000,
      heal: 0,
      raft: { snapshotEvery: 24 },
      faults: [
        { at: 1200, kind: 'crash', tag: 1 },
        { at: 2400, kind: 'restart', tag: 1 },
        { at: 2900, kind: 'crash', node: 'S2' },
        { at: 3000, kind: 'crash', node: 'S4' },
        { at: 4400, kind: 'restart', node: 'S2' },
        { at: 4600, kind: 'restart', node: 'S4' },
      ],
    }),
  },
  {
    id: 'chaos',
    label: 'Random faults (swarm testing)',
    note: '',
    cfg: seed => swarm(seed),
    dynamicNote: seed => `Swarm seed ${seed}: ${describeSwarm(swarm(seed))}. Every seed draws its own cluster, network and faults; change the seed for another.`,
  },
];

const BUG_TITLES = {
  staleReads: 'Bug: stale reads',
  noDedup: 'Bug: retries applied twice',
  forgetVote: 'Bug: the vote is not saved',
  noLogCheck: 'Bug: votes skip the log check',
  commitOldTerms: 'Bug: commit by counting (Figure 8)',
  truncateOnAppend: 'Bug: truncating matching entries',
};

// ---------------------------------------------------------------- state

const st = {
  sc: SCENARIOS[1],
  seed: 1,
  cfg: null,
  inj: [], // faults injected by hand: { at, f }
  sim: null,
  pre: null, // the whole run, simulated ahead: its violations and final history check
  playing: false,
  speed: 0.1,
  span: 2000,
  last: 0,
  seekTo: null,
  stopped: new Set(), // violations already paused at
  focus: null, // the violation being shown
  dirty: true,
};

const tip = new Tip();
const cluster = new ClusterView($('#cluster'), id => toggleServer(id), tip);
const logs = new LogView($('#logs'), tip);
const opsView = new HistoryView($('#history'), tip);
const feed = new FeedView($('#feed'));

function fresh() {
  const sim = new Sim({ ...st.cfg, feed: true });
  sim.todo = st.inj.slice();
  return sim;
}

/** Run a simulation forward to time t, injecting the hand-made faults at their moments. */
function advance(sim, t) {
  while (sim.todo.length && sim.todo[0].at <= t) {
    const j = sim.todo.shift();
    sim.runUntil(j.at);
    sim.inject(j.f);
  }
  sim.runUntil(t);
}

/** Simulate the whole run ahead, to place its failures on the time line. */
function prerun() {
  const sim = fresh();
  advance(sim, Infinity);
  const lin = checkHistory(sim.history);
  const violations = sim.violations.map(v => ({ ...v }));
  if (lin.ok === false) violations.push({ kind: 'linearizability', time: lin.time, detail: lin.explanation, culprit: lin.culprit, key: lin.key });
  violations.sort((a, b) => a.time - b.time);
  st.pre = { lin, violations, end: sim.time, events: sim.stats.events, ops: sim.history.length };
}

function load(sc, seed) {
  st.sc = sc;
  st.seed = seed;
  st.cfg = sc.cfg(seed);
  st.inj = [];
  st.focus = null;
  st.stopped = new Set();
  prerun();
  st.sim = fresh();
  st.playing = false;
  $('#scenario').value = sc.id;
  $('#seed').value = seed;
  $('#sc-note').textContent = sc.dynamicNote ? sc.dynamicNote(seed) : sc.note;
  try {
    window.history.replaceState(null, '', `#${sc.id}/${seed}`);
  } catch {
    // a sandboxed frame may refuse; the page works without it
  }
  renderMarks();
  st.dirty = true;
}

function seek(t) {
  t = clamp(t, 0, st.pre.end);
  if (t < st.sim.time) st.sim = fresh();
  advance(st.sim, t);
  for (const v of st.pre.violations) if (v.time > t) st.stopped.delete(v);
  st.dirty = true;
}

function inject(f) {
  if (st.sim.done) return;
  const at = st.sim.time;
  st.inj = st.inj.filter(j => j.at <= at); // injecting rewrites the future
  st.inj.push({ at, f });
  st.sim.todo = [];
  st.sim.inject(f);
  prerun();
  for (const v of st.pre.violations) if (v.time > at) st.stopped.delete(v);
  renderMarks();
  st.dirty = true;
}

function toggleServer(id) {
  inject(st.sim.nodes[id] ? { kind: 'crash', node: id } : { kind: 'restart', node: id });
}

// ---------------------------------------------------------------- the loop

function frame(now) {
  requestAnimationFrame(frame);
  const dt = st.last ? Math.min(100, now - st.last) : 0;
  st.last = now;
  if (st.seekTo !== null) {
    seek(st.seekTo);
    st.seekTo = null;
  }
  if (st.playing) {
    const from = st.sim.time;
    let t = Math.min(st.pre.end, from + dt * st.speed);
    const v = st.pre.violations.find(x => !st.stopped.has(x) && x.time > from - 1e-9 && x.time <= t);
    if (v) {
      t = v.time;
      st.stopped.add(v);
      st.playing = false;
      showViolation(v);
    }
    advance(st.sim, t);
    if (st.sim.time >= st.pre.end - 1e-9) st.playing = false;
    st.dirty = true;
  }
  if (st.dirty) {
    render();
    st.dirty = false;
  }
}

function showViolation(v) {
  st.focus = v;
  const box = $('#banner');
  box.hidden = false;
  $('#banner-title').textContent = `${KIND[v.kind] ?? v.kind} violated at ${secs(v.time)} s`;
  $('#banner-text').textContent = v.detail;
  $('#banner-ops').hidden = v.kind !== 'linearizability';
}

function hideBanner() {
  $('#banner').hidden = true;
  st.focus = null;
}

// ---------------------------------------------------------------- drawing

function render() {
  const sim = st.sim;
  cluster.update(sim);
  logs.update(sim);
  feed.update(sim);

  // the operations: follow the play head, or hold on a failing operation
  const end = st.pre.end;
  let from;
  let to;
  let focus = -1;
  let key = null;
  const f = st.focus;
  const op = f?.kind === 'linearizability' ? sim.history[f.culprit] : null;
  if (st.span >= end) {
    from = 0;
    to = end;
  } else if (op) {
    const span = Math.max(st.span, (op.ret - op.call) * 1.8);
    const mid = (op.call + op.ret) / 2;
    from = mid - span / 2;
    to = mid + span / 2;
  } else {
    from = Math.max(0, sim.time - st.span * 0.85);
    to = from + st.span;
  }
  if (op) {
    focus = op.id;
    key = op.key;
  }
  opsView.update(sim, { from, to, focus, key });
  if ($('#ops-table').open) opsTable(sim, from, to, focus);

  // the play head
  $('#time').textContent = `${secs(sim.time)} s`;
  $('#time-end').textContent = `of ${secs(end)} s`;
  const range = $('#scrub');
  range.max = String(Math.round(end));
  if (document.activeElement !== range || !range.matches(':active')) range.value = String(Math.round(sim.time));
  $('#play').textContent = st.playing ? 'Pause' : sim.time >= end - 1e-9 ? 'Replay' : 'Play';
  $('#play').setAttribute('aria-pressed', String(st.playing));

  // headline numbers
  const leader = sim.leader();
  const up = sim.ids.filter(id => sim.nodes[id]);
  const commit = Math.max(0, ...up.map(id => sim.nodes[id].commitIndex));
  const ops = sim.history;
  const done = ops.filter(o => o.status === 'ok').length;
  const open = ops.filter(o => o.status === 'pending').length;
  const gave = ops.filter(o => o.status === 'info').length;
  const wire = sim.inFlight().length;
  setTile('leader', leader ?? 'none', leader ? `term ${sim.nodes[leader].term}` : 'no leader right now');
  setTile('commit', fmt(commit), `${sim.stats.snapshots} snapshots taken`);
  setTile('ops', fmt(done), `${open} waiting · ${gave} gave up`);
  setTile('wire', fmt(wire), `${fmt(sim.stats.lost)} lost so far`);
  setTile('servers', `${up.length} of ${sim.ids.length}`, sim.cut.size ? 'network partitioned' : sim.time < sim.lossy.until ? 'network losing messages' : 'network healthy');
  const found = st.pre.violations.filter(v => v.time <= sim.time + 1e-9);
  const checks = $('#t-checks');
  checks.classList.toggle('is-bad', found.length > 0);
  checks.classList.toggle('is-good', found.length === 0);
  $('#t-checks .value span').textContent = found.length ? `${found.length} ${found.length === 1 ? 'violation' : 'violations'}` : 'all passing';
  $('#t-checks .sub').textContent = found.length ? found.map(v => KIND[v.kind] ?? v.kind).join(', ') : 'checked at every step';

  // fault buttons
  const ended = sim.done;
  for (const b of document.querySelectorAll('[data-fault]')) b.disabled = ended || (b.dataset.fault === 'crash-leader' && !leader) || (b.dataset.fault === 'isolate' && !leader);

  // the verdict on client operations
  const verdict = $('#verdict');
  if (sim.done || sim.time >= end - 1e-9) {
    const lin = st.pre.lin;
    verdict.className = `verdict ${lin.ok === false ? 'is-bad' : lin.ok ? 'is-good' : ''}`;
    verdict.textContent = lin.ok === false ? `Not linearizable: ${lin.explanation}`
      : lin.ok ? `Linearizable: an order of all ${fmt(done)} completed operations exists that respects real time (${fmt(lin.steps ?? 0)} search steps).${gave ? ` The ${gave} that gave up may or may not have happened, and the check allows either.` : ''}`
        : 'The checker ran out of budget on this history.';
  } else {
    verdict.className = 'verdict';
    verdict.textContent = 'At the end of the run, the whole history is checked for linearizability.';
  }
}

/** The table view of the operations chart: the same window, as rows. */
function opsTable(sim, from, to, focus) {
  const rows = [];
  for (const h of sim.history) {
    if (h.call > to) break;
    const end = h.status === 'ok' ? h.ret : h.gaveUp ?? sim.time;
    if (end < from) continue;
    rows.push(h);
  }
  const sig = `${rows.length}|${rows.at(-1)?.id}|${rows.at(-1)?.status}|${rows[0]?.id}|${focus}`;
  const body = $('#ops-rows');
  if (body.dataset.sig === sig) return;
  body.dataset.sig = sig;
  body.replaceChildren(...rows.slice(-200).map(h => {
    const tr = document.createElement('tr');
    if (h.id === focus) tr.className = 'is-bad';
    const what = h.op === 'get' ? `get ${h.key}` : `${h.op} ${h.value} to ${h.key}`;
    const result = h.status === 'ok' ? (h.op === 'get' ? (h.output === '' ? 'nothing' : h.output) : 'ok')
      : h.status === 'info' ? 'gave up' : 'waiting';
    const cells = [h.process, what, h.id === focus ? `${result} (no valid order explains this)` : result, secs(h.call), h.status === 'ok' ? secs(h.ret) : '–', String(h.tries)];
    cells.forEach((c, i) => {
      const td = document.createElement('td');
      if (i >= 3) td.className = 'num';
      td.textContent = c;
      tr.appendChild(td);
    });
    return tr;
  }));
}
$('#ops-table').addEventListener('toggle', () => {
  $('#ops-rows').dataset.sig = '';
  st.dirty = true;
});

function setTile(id, value, sub) {
  const t = $(`#t-${id}`);
  t.querySelector('.value').textContent = value;
  t.querySelector('.sub').textContent = sub;
}

/** Marks under the time line: faults, and the failures the run will hit. */
function renderMarks() {
  const box = $('#marks');
  box.replaceChildren();
  const end = st.pre.end;
  const put = (t, cls, label) => {
    const m = document.createElement('span');
    m.className = `mark ${cls}`;
    m.style.left = `${clamp(t / end, 0, 1) * 100}%`;
    m.title = label;
    box.appendChild(m);
  };
  for (const f of st.cfg.faults === 'random' || !Array.isArray(st.cfg.faults) ? new Sim(st.cfg).faults : st.cfg.faults) {
    if (f.at <= end) put(f.at, 'm-fault', `${secs(f.at)} s: ${f.kind}`);
  }
  for (const j of st.inj) put(j.at, 'm-hand', `${secs(j.at)} s: ${j.f.kind} (by hand)`);
  for (const v of st.pre.violations) put(v.time, 'm-bad', `${secs(v.time)} s: ${KIND[v.kind] ?? v.kind} violated`);
  const first = st.pre.violations[0];
  $('#jump').hidden = !first;
  if (first) $('#jump').textContent = `Jump to the failure (${secs(first.time)} s)`;
}

// ---------------------------------------------------------------- controls

function fillScenarios(bugs) {
  const sel = $('#scenario');
  sel.replaceChildren();
  const add = (parent, sc) => {
    const o = document.createElement('option');
    o.value = sc.id;
    o.textContent = sc.label;
    parent.appendChild(o);
  };
  const base = document.createElement('optgroup');
  base.label = 'Raft at work';
  SCENARIOS.filter(s => !s.bug).forEach(s => add(base, s));
  sel.appendChild(base);
  if (bugs.length) {
    const g = document.createElement('optgroup');
    g.label = 'Injected bugs, shrunk repros';
    bugs.forEach(s => add(g, s));
    sel.appendChild(g);
  }
  sel.value = st.sc.id;
}

$('#scenario').addEventListener('change', e => {
  const sc = SCENARIOS.find(s => s.id === e.target.value);
  hideBanner();
  load(sc, sc.seed ?? (st.sc.bug ? 1 : st.seed)); // a repro's own seed doesn't carry over
});
window.addEventListener('hashchange', () => {
  const [id, seed] = location.hash.slice(1).split('/');
  const sc = SCENARIOS.find(s => s.id === id);
  if (sc && (sc !== st.sc || Number(seed) !== st.seed)) {
    hideBanner();
    load(sc, Number(seed) || sc.seed || 1);
  }
});
$('#seed').addEventListener('change', e => {
  const seed = Math.max(1, Math.floor(Number(e.target.value) || 1));
  hideBanner();
  load(st.sc, seed);
});
$('#play').addEventListener('click', () => {
  if (st.playing) {
    st.playing = false;
  } else {
    if (st.sim.time >= st.pre.end - 1e-9) {
      st.stopped = new Set();
      seek(0);
    }
    hideBanner();
    st.playing = true;
    st.last = 0;
  }
  st.dirty = true;
});
$('#step').addEventListener('click', () => {
  st.playing = false;
  const next = st.sim.q.peek();
  if (next && !st.sim.done) seek(Math.min(st.pre.end, next.time));
});
$('#scrub').addEventListener('input', e => {
  hideBanner();
  st.seekTo = Number(e.target.value);
});
$('#jump').addEventListener('click', () => {
  const v = st.pre.violations[0];
  hideBanner();
  st.playing = false;
  st.stopped = new Set();
  seek(Math.max(0, v.time - 600));
  $('#sim').scrollIntoView({ behavior: 'smooth', block: 'start' });
});
$('#banner-go').addEventListener('click', () => {
  hideBanner();
  st.playing = true;
  st.last = 0;
});
$('#banner-ops').addEventListener('click', () => {
  $('#ops-card').scrollIntoView({ behavior: 'smooth', block: 'center' });
});
for (const b of document.querySelectorAll('#speed button')) {
  b.addEventListener('click', () => {
    st.speed = Number(b.dataset.speed);
    for (const x of document.querySelectorAll('#speed button')) x.setAttribute('aria-pressed', String(x === b));
  });
}
for (const b of document.querySelectorAll('#span button')) {
  b.addEventListener('click', () => {
    st.span = Number(b.dataset.span);
    for (const x of document.querySelectorAll('#span button')) x.setAttribute('aria-pressed', String(x === b));
    st.dirty = true;
  });
}
for (const b of document.querySelectorAll('[data-fault]')) {
  b.addEventListener('click', () => {
    const sim = st.sim;
    const leader = sim.leader();
    const kind = b.dataset.fault;
    if (kind === 'crash-leader' && leader) inject({ kind: 'crash', node: leader });
    else if (kind === 'isolate') inject({ kind: 'isolate' });
    else if (kind === 'split') {
      // put the leader, if there is one, on the smaller side
      const ids = sim.ids;
      const lead = leader ?? ids[0];
      const rest = ids.filter(x => x !== lead);
      const small = [lead, ...rest.slice(0, Math.floor(ids.length / 2) - 1)];
      inject({ kind: 'partition', groups: [small, ids.filter(x => !small.includes(x))] });
    } else if (kind === 'heal') inject({ kind: 'heal' });
    else if (kind === 'repair') inject({ kind: 'heal-all' });
  });
}
document.addEventListener('keydown', e => {
  if (e.target.closest('input, select, textarea, button, [role="button"]')) return;
  if (e.key === ' ' || e.key === 'k') {
    e.preventDefault();
    $('#play').click();
  } else if (e.key === '.' || e.key === 'ArrowRight') {
    $('#step').click();
  }
});
new ResizeObserver(() => {
  st.dirty = true;
}).observe($('#logs'));

// ---------------------------------------------------------------- theme

const themeBtn = $('#theme');
function applyTheme(t) {
  if (t) document.documentElement.dataset.theme = t;
  else delete document.documentElement.dataset.theme;
  const dark = t ? t === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches;
  themeBtn.textContent = dark ? 'Light theme' : 'Dark theme';
}
themeBtn.addEventListener('click', () => {
  const dark = document.documentElement.dataset.theme ? document.documentElement.dataset.theme === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches;
  const t = dark ? 'light' : 'dark';
  applyTheme(t);
  try {
    localStorage.setItem('raft-sim-theme', t);
  } catch {
    // storage may be blocked; the choice just won't be remembered
  }
});
try {
  applyTheme(localStorage.getItem('raft-sim-theme'));
} catch {
  applyTheme(null);
}

// ---------------------------------------------------------------- results from the sweep

function renderResults(r) {
  const c = r.correct;
  const t = c.totals;
  const hours = t.simulatedMs / 3600000;
  const tiles = [
    ['Random runs', fmt(c.seeds), `swarm seeds ${fmt(c.from)}–${fmt(c.from + c.seeds - 1)}`],
    ['Violations', fmt(c.failures.length), c.failures.length ? 'see the README' : 'every check passed in every run'],
    ['Simulated time', `${hours.toFixed(1)} h`, `${fmt(t.events)} events`],
    ['Operations checked', fmt(t.okOps), `${fmt(t.indeterminate)} more indeterminate`],
    ['Crashes survived', fmt(t.crashes), `and ${fmt(t.elections)} elections`],
    ['Client latency', `${c.latency.p50} ms`, `median; p99 ${c.latency.p99} ms (simulated)`],
  ];
  const box = $('#sweep-tiles');
  box.replaceChildren(...tiles.map(([label, value, sub]) => {
    const d = document.createElement('div');
    d.className = 'tile';
    d.innerHTML = '<div class="label"></div><div class="value"></div><div class="sub"></div>';
    d.querySelector('.label').textContent = label;
    d.querySelector('.value').textContent = value;
    d.querySelector('.sub').textContent = sub;
    if (label === 'Violations' && !c.failures.length) d.classList.add('is-good');
    return d;
  }));
  $('#sweep-note').textContent = `Generated ${r.generated.slice(0, 10)} by scripts/sweep.mjs on Node ${r.node}, at ${c.msPerRun} ms per run. Every night, CI runs 3,000 seeds nobody has tried before.`;
  $('#masking-data').textContent = maskingNote(r);

  const body = $('#bug-rows');
  body.replaceChildren();
  for (const b of r.bugs) {
    const tr = document.createElement('tr');
    const kinds = Object.entries(b.kinds).sort((x, y) => y[1] - x[1]).map(([k, n]) => `${KIND[k] ?? k} (${fmt(n)})`).join(', ');
    const rp = b.repro;
    tr.innerHTML = '<th scope="row"></th><td class="desc"></td><td class="num"></td><td></td><td></td><td></td>';
    tr.children[0].textContent = BUG_TITLES[b.bug]?.replace(/^Bug: /, '') ?? b.bug;
    tr.children[1].textContent = BUGS[b.bug] ?? b.description;
    tr.children[2].textContent = `${fmt(b.found)} of ${fmt(b.seeds)}`;
    tr.children[3].textContent = kinds || '–';
    if (rp) {
      const c = rp.config;
      const needs = [];
      if (rp.after.faults) needs.push(`${rp.after.faults} ${rp.after.faults === 1 ? 'fault' : 'faults'}`);
      if (Object.values(c.buggify ?? {}).some(Boolean)) needs.push('a BUGGIFY crash');
      if (c.net.drop || c.net.dup) needs.push(['message loss', 'duplicates'].filter((_, i) => [c.net.drop, c.net.dup][i]).join(' and '));
      if (c.net.slow) needs.push('slow messages');
      const len = (c.duration + c.heal) / 1000;
      tr.children[4].innerHTML = '<span class="repro"></span><span class="needs"></span>';
      tr.children[4].firstChild.textContent = `${rp.before.faults} faults → ${rp.after.faults}, ${len} s`;
      tr.children[4].lastChild.textContent = `needs ${needs.join(', ') || 'only the seed'}`;
    } else {
      tr.children[4].textContent = '–';
    }
    if (rp) {
      const btn = document.createElement('button');
      btn.className = 'btn';
      btn.textContent = 'Watch it';
      btn.addEventListener('click', () => {
        const sc = SCENARIOS.find(s => s.id === `bug-${b.bug}`);
        hideBanner();
        load(sc, sc.seed);
        $('#sim').scrollIntoView({ behavior: 'smooth', block: 'start' });
      });
      tr.children[5].appendChild(btn);
    }
    body.appendChild(tr);
  }
}

/** How the seeds that caught the masked bugs differ from all seeds, from the sweep's counts. */
function maskingNote(r) {
  const all = r.allSeeds;
  const by = Object.fromEntries(r.bugs.map(b => [b.bug, b]));
  const s = by.staleReads;
  const f = by.forgetVote;
  if (!all || !s?.features || !f?.features || !s.found || !f.found) return '';
  const pct = (a, b) => `${Math.round((100 * a) / b)}%`;
  const n = s.seeds;
  const none = s.features.readIndexOff === 0 ? ', and none ran without ReadIndex, since then reads go through the log and never reach the bug' : '';
  const every = f.features.buggifyAfterVote === f.found ? `All ${fmt(f.found)}` : `${fmt(f.features.buggifyAfterVote)} of the ${fmt(f.found)}`;
  return `The counts bear this out. Of the ${fmt(s.found)} seeds that caught stale reads, ${pct(s.features.checkQuorumOff, s.found)} ran without CheckQuorum, against ${pct(all.checkQuorumOff, n)} of all seeds${none}. `
    + `${every} that caught the forgotten vote had BUGGIFY's after-vote crash armed, against ${pct(all.buggifyAfterVote, n)} of all seeds.`;
}

function addBugScenarios(r) {
  const out = [];
  for (const b of r.bugs) {
    if (!b.repro) continue;
    const sc = {
      id: `bug-${b.bug}`,
      label: BUG_TITLES[b.bug] ?? b.bug,
      bug: b.bug,
      seed: b.repro.seed,
      note: `${BUGS[b.bug] ?? b.description} Shrunk from swarm seed ${b.repro.seed}: ${b.repro.before.faults} faults became ${b.repro.after.faults}. Play it, or jump to the failure.`,
      cfg: seed => ({ ...structuredClone(b.repro.config), seed }),
    };
    SCENARIOS.push(sc);
    out.push(sc);
  }
  return out;
}

// ---------------------------------------------------------------- start

const startHash = location.hash; // read before the first load rewrites it

function fromHash() {
  const [id, seed] = startHash.slice(1).split('/');
  const sc = SCENARIOS.find(s => s.id === id);
  return sc ? [sc, Number(seed) || sc.seed || 1] : null;
}

fillScenarios([]);
load(SCENARIOS[1], 1);
requestAnimationFrame(frame);

fetch('data/results.json')
  .then(r => (r.ok ? r.json() : Promise.reject(new Error(r.statusText))))
  .then(r => {
    const bugs = addBugScenarios(r);
    fillScenarios(bugs);
    renderResults(r);
    const h = fromHash();
    if (h) load(...h);
  })
  .catch(() => {
    $('#bug-note').textContent = 'The sweep results could not be loaded. They are in data/results.json in the repository.';
    const h = fromHash();
    if (h) load(...h);
  });

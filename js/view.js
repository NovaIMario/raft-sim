// Drawing a running simulation: the cluster and the messages on the wire, every server's log, the
// clients' operations on a timeline, and the event feed. These views only read the simulator.

import { CANDIDATE, PRECANDIDATE } from './raft.js';

const NS = 'http://www.w3.org/2000/svg';

function svgEl(tag, attrs = {}, parent = null) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}

function htmlEl(tag, cls = '', parent = null, text = null) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== null) e.textContent = text;
  if (parent) parent.appendChild(e);
  return e;
}

export const secs = ms => (ms / 1000).toFixed(3);
const clamp = (x, lo, hi) => Math.min(hi, Math.max(lo, x));

/** Message type -> what it is for, which sets its colour, and whether it is a reply. */
const GROUP = { AE: 'rep', AER: 'rep', IS: 'rep', ISR: 'rep', RV: 'vote', RVR: 'vote', REQ: 'cli', REP: 'cli' };
const REPLY = new Set(['AER', 'ISR', 'RVR', 'REP']);
const NAMES = {
  AE: 'AppendEntries', AER: 'AppendEntries reply', IS: 'InstallSnapshot', ISR: 'InstallSnapshot reply',
  RV: 'RequestVote', RVR: 'RequestVote reply', REQ: 'client request', REP: 'reply to client',
};

/** One tooltip, shared by every view. */
export class Tip {
  constructor() {
    this.el = htmlEl('div', 'tip', document.body);
    this.el.setAttribute('role', 'tooltip');
    this.el.hidden = true;
  }

  show(lines, x, y) {
    this.el.replaceChildren(...lines.filter(Boolean).map((l, i) => htmlEl('div', i ? '' : 'tip-head', null, l)));
    this.el.hidden = false;
    const r = this.el.getBoundingClientRect();
    let left = x + 14;
    let top = y + 14;
    if (left + r.width > innerWidth - 8) left = x - r.width - 14;
    if (top + r.height > innerHeight - 8) top = y - r.height - 14;
    this.el.style.left = `${Math.max(8, left)}px`;
    this.el.style.top = `${Math.max(8, top)}px`;
  }

  hide() {
    this.el.hidden = true;
  }
}

/** What to draw for a server: its live state, or what survives on its disk while it is down. */
function serverView(sim, id) {
  const n = sim.nodes[id];
  if (n) return { up: true, role: n.role, term: n.term, log: n.log, snapIndex: n.snapIndex, commit: n.commitIndex, applied: n.lastApplied, votes: n.votes };
  const d = sim.disks[id];
  return { up: false, role: 'down', term: d?.term ?? 0, log: d?.log ?? [], snapIndex: d?.snapIndex ?? 0, commit: d?.snapIndex ?? 0, applied: d?.snapIndex ?? 0, votes: null };
}

function describeEntry(e) {
  const c = e.cmd;
  if (c.type === 'noop') return 'a no-op: a new leader\'s first entry';
  return `${c.client} ${c.op} ${c.key}${c.value ? ` ${c.value}` : ''} (request #${c.seq})`;
}

// ---------------------------------------------------------------- the cluster

export class ClusterView {
  constructor(svg, onNode, tip) {
    this.svg = svg;
    this.onNode = onNode;
    this.tip = tip;
    this.shape = '';
    svg.addEventListener('pointermove', e => this.hover(e));
    svg.addEventListener('pointerleave', () => tip.hide());
  }

  build(sim) {
    const ids = sim.ids;
    const clients = Object.keys(sim.clients);
    const shape = `${ids.length}/${clients.length}`;
    if (shape === this.shape) return;
    this.shape = shape;
    this.svg.replaceChildren();
    this.svg.setAttribute('viewBox', '0 0 420 356');
    const R = ids.length > 3 ? 112 : 96;
    this.pos = {};
    ids.forEach((id, i) => {
      const a = -Math.PI / 2 + (2 * Math.PI * i) / ids.length;
      this.pos[id] = { x: 210 + R * Math.cos(a), y: 146 + R * Math.sin(a), r: 26 };
    });
    clients.forEach((id, i) => {
      this.pos[id] = { x: 210 + (i - (clients.length - 1) / 2) * 84, y: 328, r: 13 };
    });

    const links = svgEl('g', {}, this.svg);
    this.links = [];
    for (let i = 0; i < ids.length; i++) {
      for (let j = i + 1; j < ids.length; j++) {
        const a = this.pos[ids[i]];
        const b = this.pos[ids[j]];
        this.links.push({ a: ids[i], b: ids[j], line: svgEl('line', { class: 'link', x1: a.x, y1: a.y, x2: b.x, y2: b.y }, links) });
      }
    }
    this.msgLayer = svgEl('g', {}, this.svg);
    this.dots = [];
    const nodes = svgEl('g', {}, this.svg);
    this.nodes = {};
    for (const id of ids) {
      const p = this.pos[id];
      const g = svgEl('g', { class: 'node', transform: `translate(${p.x.toFixed(1)} ${p.y.toFixed(1)})`, tabindex: '0', role: 'button' }, nodes);
      const disc = svgEl('circle', { class: 'disc', r: p.r }, g);
      const name = svgEl('text', { class: 'name', 'text-anchor': 'middle', dy: '0.35em' }, g);
      name.textContent = id;
      const cap = svgEl('text', { class: 'cap', 'text-anchor': 'middle', y: p.r + 15 }, g);
      const cap2 = svgEl('text', { class: 'cap cap2', 'text-anchor': 'middle', y: p.r + 29 }, g);
      g.addEventListener('click', () => this.onNode(id));
      g.addEventListener('keydown', e => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          this.onNode(id);
        }
      });
      this.nodes[id] = { g, disc, cap, cap2, sig: '' };
    }
    for (const id of clients) {
      const p = this.pos[id];
      const g = svgEl('g', { class: 'client', transform: `translate(${p.x} ${p.y})` }, nodes);
      svgEl('rect', { x: -22, y: -13, width: 44, height: 26, rx: 7 }, g);
      svgEl('text', { 'text-anchor': 'middle', dy: '0.35em' }, g).textContent = id;
    }
  }

  update(sim) {
    this.build(sim);
    this.sim = sim;
    for (const l of this.links) l.line.classList.toggle('cut', !sim.linked(l.a, l.b) || !sim.linked(l.b, l.a));
    for (const id of sim.ids) {
      const s = serverView(sim, id);
      const v = this.nodes[id];
      const role = s.role;
      const cap = `${role} · term ${s.term}`;
      const votes = (role === CANDIDATE || role === PRECANDIDATE) && s.votes ? `${s.votes.size} of ${sim.ids.length} ${role === PRECANDIDATE ? 'pre-votes' : 'votes'}` : '';
      const skew = sim.rate[id] !== 100 ? `clock at ${sim.rate[id]}%` : '';
      const cap2 = [votes, skew].filter(Boolean).join(' · ');
      const sig = `${role}|${cap}|${cap2}`;
      if (sig === v.sig) continue;
      v.sig = sig;
      v.g.setAttribute('class', `node r-${role}`);
      v.cap.textContent = cap;
      v.cap2.textContent = cap2;
      v.g.setAttribute('aria-label', `${id}: ${cap}${cap2 ? `, ${cap2}` : ''}. Press to ${s.up ? 'crash' : 'restart'} it.`);
    }

    // messages on the wire, each in its own lane so the two directions of a link don't overlap
    const t = sim.time;
    const msgs = sim.inFlight();
    this.shown = msgs;
    while (this.dots.length < msgs.length) this.dots.push(svgEl('circle', {}, this.msgLayer));
    for (let i = 0; i < this.dots.length; i++) {
      const d = this.dots[i];
      if (i >= msgs.length) {
        if (d.getAttribute('visibility') !== 'hidden') d.setAttribute('visibility', 'hidden');
        continue;
      }
      const m = msgs[i];
      const a = this.pos[m.from];
      const b = this.pos[m.to];
      if (!a || !b) continue;
      const dx = b.x - a.x;
      const dy = b.y - a.y;
      const len = Math.hypot(dx, dy) || 1;
      const ux = dx / len;
      const uy = dy / len;
      const p = clamp((t - m.sent) / Math.max(1, m.time - m.sent), 0, 1);
      const x0 = a.x + ux * a.r;
      const y0 = a.y + uy * a.r;
      const x1 = b.x - ux * b.r;
      const y1 = b.y - uy * b.r;
      const x = x0 + (x1 - x0) * p - uy * 4;
      const y = y0 + (y1 - y0) * p + ux * 4;
      d.setAttribute('cx', x.toFixed(1));
      d.setAttribute('cy', y.toFixed(1));
      d.setAttribute('r', REPLY.has(m.msg.type) ? 3.2 : 4);
      d.setAttribute('class', `dot ${GROUP[m.msg.type] ?? 'rep'}${REPLY.has(m.msg.type) ? ' reply' : ''}`);
      d.setAttribute('visibility', 'visible');
      d._m = m;
    }
  }

  hover(e) {
    const t = e.target;
    if (t._m && this.shown?.includes(t._m)) {
      const m = t._m;
      const extra = m.msg.type === 'AE' ? (m.msg.entries.length ? `${m.msg.entries.length} entries after ${m.msg.prevIndex}` : 'heartbeat')
        : m.msg.type === 'RV' && m.msg.pre ? 'pre-vote' : m.msg.type === 'REQ' ? `${m.msg.op} ${m.msg.key}` : '';
      this.tip.show([`${NAMES[m.msg.type] ?? m.msg.type}${extra ? `: ${extra}` : ''}`, `${m.from} → ${m.to}${m.msg.term === undefined ? '' : `, term ${m.msg.term}`}`, `sent ${secs(m.sent)} s, arrives ${secs(m.time)} s`], e.clientX, e.clientY);
      return;
    }
    const g = t.closest?.('.node');
    if (g) {
      const id = Object.keys(this.nodes).find(k => this.nodes[k].g === g);
      const s = serverView(this.sim, id);
      this.tip.show([`${id}: ${s.role}, term ${s.term}`, `log ends at entry ${s.snapIndex + s.log.length}, committed to ${s.commit}`, s.up ? 'Click to crash it' : 'Click to restart it from its disk'], e.clientX, e.clientY);
      return;
    }
    this.tip.hide();
  }
}

// ---------------------------------------------------------------- the logs

export class LogView {
  constructor(root, tip) {
    this.root = root;
    this.tip = tip;
    this.key = '';
    root.addEventListener('pointermove', e => this.hover(e));
    root.addEventListener('pointerleave', () => tip.hide());
  }

  layout(sim) {
    const width = this.root.clientWidth;
    this.narrow = width < 520;
    const name = this.narrow ? 98 : 132; // matches --name in style.css
    const cols = clamp(Math.floor((width - name) / (width < 520 ? 21 : 25)), 6, 48);
    const key = `${sim.ids.join()}|${cols}`;
    if (key === this.key) return;
    this.key = key;
    this.cols = cols;
    this.lo = -1;
    this.root.replaceChildren();
    this.root.style.setProperty('--cols', cols);
    const head = htmlEl('div', 'lrow lhead', this.root);
    htmlEl('div', 'lname', head, 'entry');
    this.head = Array.from({ length: cols }, () => htmlEl('div', 'lidx', head));
    this.rows = sim.ids.map(id => {
      const row = htmlEl('div', 'lrow', this.root);
      const name = htmlEl('div', 'lname', row);
      const top = htmlEl('span', 'ltop', name);
      htmlEl('b', '', top, id);
      const role = htmlEl('span', 'lrole', top);
      const meta = htmlEl('span', 'lmeta', name);
      const cells = Array.from({ length: cols }, (_, k) => {
        const c = htmlEl('div', 'cell', row);
        c.dataset.k = k;
        c.dataset.id = id;
        return c;
      });
      return { id, row, role, meta, cells, sig: new Array(cols).fill(''), metaSig: '' };
    });
  }

  update(sim) {
    this.layout(sim);
    this.sim = sim;
    let hi = 0;
    const views = {};
    for (const id of sim.ids) {
      views[id] = serverView(sim, id);
      hi = Math.max(hi, views[id].snapIndex + views[id].log.length);
    }
    hi = Math.max(hi, this.cols);
    const lo = hi - this.cols + 1;
    if (lo !== this.lo) {
      this.lo = lo;
      this.head.forEach((c, k) => {
        c.textContent = (lo + k) % 5 === 0 ? lo + k : '';
      });
    }
    for (const r of this.rows) {
      const s = views[r.id];
      const meta = this.narrow ? `t${s.term} · commit ${s.commit}` : `term ${s.term} · commit ${s.commit}`;
      if (meta + s.role !== r.metaSig) {
        r.metaSig = meta + s.role;
        r.role.textContent = s.role;
        r.meta.textContent = meta;
        r.row.className = `lrow r-${s.role}`;
      }
      const last = s.snapIndex + s.log.length;
      for (let k = 0; k < this.cols; k++) {
        const i = lo + k;
        let cls = 'cell';
        let text = '';
        if (i <= s.snapIndex) {
          cls += ' snap';
        } else if (i <= last) {
          const e = s.log[i - s.snapIndex - 1];
          cls += i <= s.commit ? ' c' : ' u';
          if (e.cmd.type === 'noop') cls += ' noop';
          text = String(e.term);
        }
        const sig = `${cls}|${text}`;
        if (sig !== r.sig[k]) {
          r.sig[k] = sig;
          r.cells[k].className = cls;
          r.cells[k].textContent = text;
        }
      }
    }
  }

  hover(e) {
    const c = e.target.closest?.('.cell');
    if (!c || !this.sim) {
      this.tip.hide();
      return;
    }
    const id = c.dataset.id;
    const i = this.lo + Number(c.dataset.k);
    const s = serverView(this.sim, id);
    const last = s.snapIndex + s.log.length;
    let lines;
    if (i <= s.snapIndex) lines = [`${id}, entry ${i}`, `In ${id}'s snapshot, which covers entries 1 to ${s.snapIndex}`];
    else if (i > last) lines = [`${id}, entry ${i}`, `${id}'s log ends at entry ${last}`];
    else {
      const e = s.log[i - s.snapIndex - 1];
      const state = !s.up ? 'on the disk of a server that is down'
        : i <= s.applied ? 'committed and applied'
          : i <= s.commit ? 'committed, not yet applied' : 'not known to be committed yet';
      lines = [`${id}, entry ${i}, term ${e.term}`, describeEntry(e), state];
    }
    this.tip.show(lines, e.clientX, e.clientY);
  }
}

// ---------------------------------------------------------------- client operations

const LANE = 26;
const GUTTER = 40;

function niceStep(span, target) {
  const raw = span / target;
  const p = 10 ** Math.floor(Math.log10(raw));
  for (const m of [1, 2, 2.5, 5, 10]) if (m * p >= raw) return m * p;
  return 10 * p;
}

export class HistoryView {
  constructor(svg, tip) {
    this.svg = svg;
    this.tip = tip;
    this.bars = [];
    this.pool = [];
    this.labels = [];
    svg.addEventListener('pointermove', e => this.hover(e));
    svg.addEventListener('pointerleave', () => tip.hide());
    const defs = svgEl('defs', {}, svg);
    const pat = svgEl('pattern', { id: 'hatch', width: 6, height: 6, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)' }, defs);
    svgEl('rect', { width: 6, height: 6, class: 'hatch-bg' }, pat);
    svgEl('line', { x1: 0, y1: 0, x2: 0, y2: 6, class: 'hatch-line' }, pat);
    this.grid = svgEl('g', { class: 'hgrid' }, svg);
    this.lanes = svgEl('g', { class: 'hlanes' }, svg);
    this.layer = svgEl('g', {}, svg);
    this.mark = svgEl('g', { class: 'hmark' }, svg);
  }

  /**
   * @param {object} o from, to: the time window; focus: the history id of an operation to flag;
   *   key: if set, operations on other keys are dimmed
   */
  update(sim, { from, to, focus = -1, key = null }) {
    this.sim = sim;
    const width = Math.max(280, this.svg.parentElement.clientWidth);
    const clients = Object.keys(sim.clients);
    const height = clients.length * LANE + 26;
    this.svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
    this.svg.setAttribute('height', height);
    const X = t => GUTTER + ((t - from) / (to - from)) * (width - GUTTER - 8);
    this.X = X;
    this.from = from;
    this.to = to;

    // axis and lane labels
    const step = niceStep(to - from, width < 500 ? 4 : 7);
    this.grid.replaceChildren();
    for (let t = Math.ceil(from / step) * step; t <= to; t += step) {
      const x = X(t);
      svgEl('line', { x1: x, x2: x, y1: 0, y2: height - 22, class: 'tick' }, this.grid);
      svgEl('text', { x, y: height - 7, 'text-anchor': 'middle', class: 'tick-label' }, this.grid).textContent = `${+(t / 1000).toFixed(3)} s`;
    }
    if (this.lanes.childElementCount !== clients.length) {
      this.lanes.replaceChildren();
      clients.forEach((c, i) => {
        svgEl('text', { x: 0, y: i * LANE + LANE / 2 + 4, class: 'lane-label' }, this.lanes).textContent = c;
      });
    }

    // operations in the window
    const lane = Object.fromEntries(clients.map((c, i) => [c, i]));
    const now = sim.time;
    this.bars = [];
    for (const h of sim.history) {
      if (h.call > to) break;
      const end = h.status === 'ok' ? h.ret : h.status === 'info' ? (h.gaveUp ?? now) : now;
      if (end < from) continue;
      const x0 = Math.max(GUTTER, X(h.call));
      const x1 = Math.min(width - 8, X(end));
      let cls = h.status === 'ok' ? 'op ok' : h.status === 'info' ? 'op info' : 'op open';
      if (h.id === focus) cls += ' bad';
      else if (key && h.key !== key) cls += ' dim';
      this.bars.push({ h, x0, x1: Math.max(x1, x0 + 2), y: lane[h.client] * LANE + 4, cls });
    }
    while (this.pool.length < this.bars.length) this.pool.push(svgEl('rect', { rx: 3, height: LANE - 8 }, this.layer));
    this.pool.forEach((r, i) => {
      const b = this.bars[i];
      if (!b) {
        if (r.getAttribute('visibility') !== 'hidden') r.setAttribute('visibility', 'hidden');
        return;
      }
      r.setAttribute('x', b.x0.toFixed(1));
      r.setAttribute('y', b.y);
      r.setAttribute('width', (b.x1 - b.x0).toFixed(1));
      r.setAttribute('class', b.cls);
      r.setAttribute('visibility', 'visible');
    });
    // labels inside bars wide enough to hold one
    this.labels.forEach(l => l.remove());
    this.labels = [];
    for (const b of this.bars) {
      if (b.x1 - b.x0 < 46) continue;
      const text = b.h.op === 'get' ? `get ${b.h.key}` : `${b.h.op === 'append' ? 'app' : 'put'} ${b.h.key}`;
      const label = svgEl('text', { x: b.x0 + 5, y: b.y + LANE / 2 - 0.5, class: `op-label${b.cls.includes('bad') ? ' on-bad' : ''}` }, this.layer);
      label.textContent = text;
      this.labels.push(label);
    }
    // the play head, and the flagged operation
    this.mark.replaceChildren();
    if (now >= from && now <= to) svgEl('line', { x1: X(now), x2: X(now), y1: 0, y2: height - 22, class: 'now' }, this.mark);
    const bad = this.bars.find(b => b.h.id === focus);
    if (bad) {
      const cx = bad.x1 + 9;
      svgEl('circle', { cx, cy: bad.y + (LANE - 8) / 2, r: 7, class: 'bad-icon' }, this.mark);
      svgEl('text', { x: cx, y: bad.y + (LANE - 8) / 2 + 4, 'text-anchor': 'middle', class: 'bad-icon-text' }, this.mark).textContent = '!';
    }
  }

  hover(e) {
    const r = this.svg.getBoundingClientRect();
    const vb = this.svg.viewBox.baseVal;
    const x = ((e.clientX - r.left) / r.width) * vb.width;
    const y = ((e.clientY - r.top) / r.height) * vb.height;
    let best = null;
    let bestD = 7;
    for (const b of this.bars) {
      if (y < b.y - 2 || y > b.y + LANE - 6) continue;
      const d = x < b.x0 ? b.x0 - x : x > b.x1 ? x - b.x1 : 0;
      if (d < bestD) {
        best = b;
        bestD = d;
      }
    }
    if (!best) {
      this.tip.hide();
      return;
    }
    const h = best.h;
    const what = h.op === 'get' ? `${h.process} read ${h.key}` : `${h.process} ${h.op === 'put' ? 'put' : 'appended'} ${h.value} ${h.op === 'put' ? 'into' : 'to'} ${h.key}`;
    const result = h.status === 'ok' ? (h.op === 'get' ? `got ${h.output === '' ? 'nothing' : `"${h.output}"`}` : 'done')
      : h.status === 'info' ? 'gave up: it may or may not have taken effect' : 'waiting for an answer';
    const when = `${secs(h.call)} → ${h.status === 'ok' ? `${secs(h.ret)} s` : '…'} · ${h.tries} ${h.tries === 1 ? 'try' : 'tries'}`;
    this.tip.show([what, result, when], e.clientX, e.clientY);
  }
}

// ---------------------------------------------------------------- the event feed

export class FeedView {
  constructor(list, max = 400) {
    this.list = list;
    this.max = max;
    this.feed = null;
    this.n = 0;
  }

  update(sim) {
    if (sim.feed !== this.feed) {
      this.feed = sim.feed;
      this.n = 0;
      this.list.replaceChildren();
    }
    const f = sim.feed;
    if (!f || this.n === f.length) return;
    const box = this.list.parentElement;
    const stick = box.scrollTop + box.clientHeight >= box.scrollHeight - 30;
    const frag = document.createDocumentFragment();
    for (let i = Math.max(this.n, f.length - this.max); i < f.length; i++) {
      const e = f[i];
      const li = htmlEl('li', `k-${e.kind}`, frag);
      htmlEl('time', '', li, secs(e.t));
      htmlEl('span', '', li, e.text);
    }
    this.n = f.length;
    this.list.appendChild(frag);
    while (this.list.childElementCount > this.max) this.list.firstElementChild.remove();
    if (stick) box.scrollTop = box.scrollHeight;
  }
}

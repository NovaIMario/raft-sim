// Linearizability checking for the key-value store's history: Wing and Gong's search (1993) with
// Lowe's memoisation (2017), the algorithm behind Porcupine and Knossos.
//
// Every operation has a call time and a return time. A history is linearizable if each operation
// can be given one instant between its call and its return at which it takes effect, so that the
// results match a sequential run of the store. An operation the client gave up on has no return
// time: it may take effect at any point after its call, or never. Linearizability is compositional
// (Herlihy and Wing 1990), so each key is checked on its own, which keeps the search small.

/** The sequential specification of one key. step returns [result matches, new state]. */
export const registerModel = {
  init: '',
  step(state, op) {
    if (op.op === 'put') return [true, op.value];
    if (op.op === 'append') return [true, `${state} ${op.value}`.trimStart()];
    return [op.output === state, state];
  },
};

/**
 * Check one key's operations. Returns {ok: true, order} with a valid order of operation indices,
 * {ok: false, best} with the longest valid prefix found, or {ok: null} if the search ran out of budget.
 */
export function checkOps(ops, model = registerModel, maxSteps = 5e6) {
  const n = ops.length;
  if (!n) return { ok: true, order: [] };
  const events = [];
  ops.forEach((op, i) => {
    events.push({ t: op.call, ret: 0, id: i });
    events.push({ t: op.ret, ret: 1, id: i });
  });
  // calls sort before returns at the same instant: touching intervals overlap
  events.sort((a, b) => (a.t === b.t ? a.ret - b.ret || a.id - b.id : a.t < b.t ? -1 : 1));

  // a doubly linked list of events, with each call pointing at its return
  const head = { next: null, prev: null };
  const calls = new Array(n);
  const rets = new Array(n);
  let prev = head;
  for (const e of events) {
    const node = { id: e.id, ret: e.ret, prev, next: null, match: null };
    prev.next = node;
    prev = node;
    (e.ret ? rets : calls)[e.id] = node;
  }
  for (let i = 0; i < n; i++) calls[i].match = rets[i];
  const unlink = x => {
    x.prev.next = x.next;
    if (x.next) x.next.prev = x.prev;
  };
  const relink = x => {
    x.prev.next = x;
    if (x.next) x.next.prev = x;
  };

  const words = new Uint32Array((n + 31) >>> 5);
  const flip = id => {
    words[id >>> 5] ^= 1 << (id & 31);
  };
  const bitsKey = () => {
    let s = '';
    for (let i = 0; i < words.length; i++) s += String.fromCharCode(words[i] & 0xffff, words[i] >>> 16);
    return s;
  };
  const seen = new Map(); // linearized set -> states already explored with it
  const stack = [];
  let best = [];
  let stuck = -1; // the operation the longest prefix could not be extended past
  let state = model.init;
  let entry = head.next;
  let steps = 0;

  while (head.next) {
    if (++steps > maxSteps) return { ok: null, steps };
    if (!entry.ret) {
      const [fits, next] = model.step(state, ops[entry.id]);
      if (fits) {
        flip(entry.id);
        const key = bitsKey();
        let states = seen.get(key);
        if (!states || !states.has(next)) {
          if (!states) seen.set(key, (states = new Set()));
          states.add(next);
          stack.push({ entry, state });
          state = next;
          unlink(entry);
          unlink(entry.match);
          if (stack.length > best.length) {
            best = stack.map(s => s.entry.id);
            stuck = -1;
          }
          entry = head.next;
          continue;
        }
        flip(entry.id);
      }
      entry = entry.next;
    } else {
      // reached the return of an operation that hasn't been placed: undo the last choice
      if (stuck < 0 && stack.length === best.length) stuck = entry.id;
      if (!stack.length) return { ok: false, best, stuck, steps };
      const top = stack.pop();
      entry = top.entry;
      state = top.state;
      flip(entry.id);
      relink(entry.match);
      relink(entry);
      entry = entry.next;
    }
  }
  return { ok: true, order: stack.map(s => s.entry.id), steps };
}

/**
 * Check a whole history from the simulator. Gets that never returned are dropped (they changed
 * nothing); writes that never returned are kept with an open-ended interval.
 * Returns {ok, steps}, plus for a failure the key, the culprit's history id, an explanation and a time.
 */
export function checkHistory(history, maxSteps = 5e6) {
  const byKey = new Map();
  for (const h of history) {
    if (h.status !== 'ok' && h.op === 'get') continue;
    if (!byKey.has(h.key)) byKey.set(h.key, []);
    byKey.get(h.key).push({ ...h, ret: h.status === 'ok' ? h.ret : Infinity });
  }
  let steps = 0;
  for (const key of [...byKey.keys()].sort()) {
    const ops = byKey.get(key);
    const r = checkOps(ops, registerModel, maxSteps);
    steps += r.steps ?? 0;
    if (r.ok === true) continue;
    if (r.ok === null) return { ok: null, key, steps };
    return { ok: false, key, steps, ...explain(ops, r.best, r.stuck) };
  }
  return { ok: true, steps };
}

/**
 * Explain a failure in terms a person can check: the operation the search could not place, what
 * it returned, and the evidence that no order of operations allows that.
 */
function explain(ops, best, stuck) {
  let state = registerModel.init;
  for (const i of best) state = registerModel.step(state, ops[i])[1];
  const op = ops[stuck >= 0 ? stuck : best.length < ops.length ? ops.findIndex((_, i) => !best.includes(i)) : 0];
  const show = v => (v === '' ? 'nothing' : `"${v.trim()}"`);
  const when = `${fmt(op.call)}–${Number.isFinite(op.ret) ? fmt(op.ret) : '?'} s`;
  let text;
  if (op.op === 'get') {
    text = `${op.process} read ${op.key} at ${when} and got ${show(op.output)}.`;
    const tokens = op.output.trim().split(' ').filter(Boolean);
    const twice = tokens.find((t, i) => tokens.indexOf(t) !== i);
    if (twice) {
      text += ` That holds the append ${twice} twice, but it was appended once: a retried request took effect twice.`;
    } else {
      let last = null;
      for (const w of ops) if (w.op !== 'get' && w.ret < op.call && (!last || w.ret > last.ret)) last = w;
      if (last) text += ` ${last.process}'s ${last.op} of ${last.value} to ${op.key} had already finished at ${fmt(last.ret)} s.`;
      text += ` No order of the operations on ${op.key} that respects real time gives that answer; the longest one the checker found has ${op.key} holding ${show(state)} here.`;
    }
  } else {
    text = `${op.process}'s ${op.op} of ${op.value} to ${op.key} at ${when} fits no order of the operations on ${op.key} that respects real time.`;
  }
  return { best: best.map(i => ops[i].id), culprit: op.id, explanation: text, time: Number.isFinite(op.ret) ? op.ret : op.call };
}

const fmt = ms => (ms / 1000).toFixed(3);

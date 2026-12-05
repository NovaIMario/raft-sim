import test from 'node:test';
import assert from 'node:assert/strict';
import { checkOps, checkHistory, registerModel } from '../js/linear.js';
import { Rng } from '../js/rng.js';

const put = (value, call, ret) => ({ op: 'put', key: 'x', value, call, ret });
const app = (value, call, ret) => ({ op: 'append', key: 'x', value, call, ret });
const get = (output, call, ret) => ({ op: 'get', key: 'x', output, call, ret });

test('sequential histories: a stale read is caught, a fresh one is fine', () => {
  assert.equal(checkOps([put('a', 0, 1), get('a', 2, 3)]).ok, true);
  assert.equal(checkOps([put('a', 0, 1), put('b', 2, 3), get('a', 4, 5)]).ok, false);
  assert.equal(checkOps([get('a', 0, 1), put('a', 2, 3)]).ok, false); // read from the future
});

test('overlapping operations may take effect in either order', () => {
  // the read overlaps both writes, so it may see either one
  assert.equal(checkOps([put('a', 0, 10), put('b', 1, 11), get('a', 5, 12)]).ok, true);
  assert.equal(checkOps([put('a', 0, 10), put('b', 1, 11), get('b', 5, 12)]).ok, true);
  // but two reads can't disagree about the order of writes that both finished first
  assert.equal(checkOps([put('a', 0, 10), put('b', 1, 11), get('a', 12, 13), get('b', 14, 15), get('a', 16, 17)]).ok, false);
  // touching intervals count as overlapping
  assert.equal(checkOps([put('a', 0, 5), get('', 5, 6)]).ok, true);
});

test('a write that never returned may or may not have happened', () => {
  assert.equal(checkOps([put('a', 0, Infinity), get('', 1, 2)]).ok, true);
  assert.equal(checkOps([put('a', 0, Infinity), get('a', 1, 2)]).ok, true);
  // ...but once seen, it can't be unseen
  assert.equal(checkOps([put('a', 0, Infinity), get('a', 1, 2), get('', 3, 4)]).ok, false);
});

test('appends are checked as a whole sequence, so a duplicate shows', () => {
  assert.equal(checkOps([app('a', 0, 1), app('b', 2, 3), get('a b', 4, 5)]).ok, true);
  assert.equal(checkOps([app('a', 0, 1), app('b', 2, 3), get('b a', 4, 5)]).ok, false);
  assert.equal(checkOps([app('a', 0, 10), get('a a', 4, 12)]).ok, false);
});

/** Try every order consistent with real time: the slow, obviously right reference. */
function brute(ops) {
  const n = ops.length;
  const used = new Array(n).fill(false);
  const go = (state, k) => {
    if (k === n) return true;
    for (let i = 0; i < n; i++) {
      if (used[i]) continue;
      // i can go next only if no unplaced operation finished before i started
      if (ops.some((o, j) => !used[j] && j !== i && o.ret < ops[i].call)) continue;
      const [fits, next] = registerModel.step(state, ops[i]);
      if (!fits) continue;
      used[i] = true;
      if (go(next, k + 1)) return true;
      used[i] = false;
    }
    return false;
  };
  return go(registerModel.init, 0);
}

test('the fast checker agrees with brute force on 3,000 random small histories', () => {
  const r = new Rng(2024);
  let yes = 0;
  for (let t = 0; t < 3000; t++) {
    const n = r.int(1, 6);
    const ops = [];
    for (let i = 0; i < n; i++) {
      const call = r.int(0, 20);
      const ret = r.chance(0.1) ? Infinity : call + r.int(0, 8);
      const kind = r.int(0, 2);
      if (kind === 0) ops.push(put(`v${r.int(1, 3)}`, call, ret));
      else if (kind === 1) ops.push(app(`a${i}`, call, ret));
      else if (ret !== Infinity) {
        const outs = ['', 'v1', 'v2', 'a0', 'v1 a1', `a${r.int(0, 3)}`, 'a0 a1'];
        ops.push(get(r.pick(outs), call, ret));
      }
    }
    const want = brute(ops);
    assert.equal(checkOps(ops).ok, want, JSON.stringify(ops));
    if (want) yes++;
  }
  assert.ok(yes > 300 && yes < 2700, `both outcomes should be common (${yes} linearizable)`);
});

test('a history split by key is checked key by key, with a readable explanation', () => {
  const h = [
    { id: 0, process: 'C1', status: 'ok', op: 'put', key: 'x', value: 'C1:1', call: 0, ret: 10 },
    { id: 1, process: 'C2', status: 'ok', op: 'put', key: 'y', value: 'C2:1', call: 0, ret: 10 },
    { id: 2, process: 'C3', status: 'ok', op: 'get', key: 'x', output: '', call: 20, ret: 30 },
    { id: 3, process: 'C3', status: 'info', op: 'get', key: 'y', output: null, call: 40, ret: Infinity },
  ];
  const r = checkHistory(h);
  assert.equal(r.ok, false);
  assert.equal(r.key, 'x');
  assert.equal(r.culprit, 2);
  assert.match(r.explanation, /C3 read x .* got nothing\. C1's put of C1:1 to x had already finished/);
  assert.equal(checkHistory(h.slice(0, 2).concat(h[3])).ok, true);
});

test('the search gives up rather than hang when its budget runs out', () => {
  const ops = [];
  for (let i = 0; i < 30; i++) ops.push(put(`v${i}`, 0, 100));
  ops.push(get('nope', 101, 102));
  assert.equal(checkOps(ops, registerModel, 1000).ok, null);
});

import test from 'node:test';
import assert from 'node:assert/strict';
import { Rng, hash32, stream } from '../js/rng.js';
import { EventQueue } from '../js/queue.js';
import { KV } from '../js/kv.js';

test('random streams are deterministic, independent and in range', () => {
  const a = new Rng(42);
  const b = new Rng(42);
  const xs = Array.from({ length: 100 }, () => a.u32());
  assert.deepEqual(xs, Array.from({ length: 100 }, () => b.u32()));
  assert.notDeepEqual(xs.slice(0, 5), Array.from({ length: 5 }, () => new Rng(43).u32()));
  // labelled streams from one seed differ from each other
  assert.notEqual(stream(7, 'net').u32(), stream(7, 'node/S1').u32());
  const r = new Rng(9);
  const counts = new Array(6).fill(0);
  for (let i = 0; i < 60000; i++) {
    const v = r.int(1, 6);
    assert.ok(v >= 1 && v <= 6);
    counts[v - 1]++;
  }
  for (const c of counts) assert.ok(Math.abs(c - 10000) < 400, `die counts ${counts}`);
  const s = new Rng(3).shuffle([1, 2, 3, 4, 5, 6, 7, 8]);
  assert.deepEqual([...s].sort((p, q) => p - q), [1, 2, 3, 4, 5, 6, 7, 8]);
});

test('a seed gives the numbers recorded when the bug reports were made', () => {
  // if these change, every recorded seed and repro replays differently
  const r = new Rng(1);
  assert.deepEqual([r.u32(), r.u32(), r.u32()], [1828152527, 3394835397, 2967886022]);
  assert.equal(hash32('raft'), 1276286540);
  assert.equal(stream(1, 'net').int(1, 100), 6);
});

test('the event queue pops by time, then class, then insertion order', () => {
  const q = new EventQueue();
  const r = new Rng(5);
  const ref = [];
  let n = 0;
  for (let i = 0; i < 2000; i++) {
    if (q.size && r.chance(0.4)) {
      const got = q.pop();
      ref.sort((a, b) => a.time - b.time || a.cls - b.cls || a.n - b.n);
      const want = ref.shift();
      assert.equal(got.n, want.n);
    } else {
      const ev = { n: n++ };
      const time = r.int(0, 50);
      const cls = r.int(0, 1);
      q.push(time, ev, cls);
      ref.push({ time, cls, n: ev.n });
    }
  }
});

test('the store applies operations once per client sequence number', () => {
  const kv = new KV();
  const op = (seq, o, value) => ({ type: 'op', client: 'C1', seq, op: o, key: 'x', value });
  assert.equal(kv.apply(op(1, 'put', 'a')), 'ok');
  assert.equal(kv.apply(op(2, 'append', 'b')), 'ok');
  assert.equal(kv.apply(op(2, 'append', 'b')), 'ok'); // a retry: answered, not applied again
  assert.equal(kv.read('x'), 'a b');
  assert.equal(kv.apply(op(1, 'put', 'z')), null); // older than the session: ignored
  assert.equal(kv.apply(op(3, 'get')), 'a b');
  // without sessions the retry lands twice
  const raw = new KV();
  raw.apply(op(1, 'append', 'b'), false);
  raw.apply(op(1, 'append', 'b'), false);
  assert.equal(raw.read('x'), 'b b');
});

test('snapshots are independent copies and states hash by content', () => {
  const kv = new KV();
  kv.apply({ type: 'op', client: 'C1', seq: 1, op: 'put', key: 'x', value: 'a' });
  const snap = kv.snapshot();
  kv.apply({ type: 'op', client: 'C1', seq: 2, op: 'put', key: 'x', value: 'b' });
  const back = new KV(snap);
  assert.equal(back.read('x'), 'a');
  assert.equal(snap.data.x, 'a');
  const other = new KV();
  other.apply({ type: 'op', client: 'C1', seq: 1, op: 'put', key: 'x', value: 'a' });
  assert.equal(back.hash(), other.hash());
  assert.notEqual(kv.hash(), other.hash());
});

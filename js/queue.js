// The simulator's event queue: a binary min-heap ordered by (time, class, insertion order).
// The order is total, so a run never depends on how a sort happens to break ties. The class puts
// scheduled faults after ordinary events at the same millisecond. That keeps a replay identical
// when a fault is injected by hand while it plays.

const before = (a, b) => a.time < b.time
  || (a.time === b.time && (a.cls < b.cls || (a.cls === b.cls && a.seq < b.seq)));

export class EventQueue {
  constructor() {
    this.h = [];
    this.n = 0;
  }

  get size() {
    return this.h.length;
  }

  peek() {
    return this.h[0];
  }

  push(time, ev, cls = 0) {
    ev.time = time;
    ev.cls = cls;
    ev.seq = this.n++;
    const h = this.h;
    h.push(ev);
    let i = h.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (!before(h[i], h[p])) break;
      [h[i], h[p]] = [h[p], h[i]];
      i = p;
    }
    return ev;
  }

  pop() {
    const h = this.h;
    const top = h[0];
    const last = h.pop();
    if (h.length) {
      h[0] = last;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1;
        const r = l + 1;
        let m = i;
        if (l < h.length && before(h[l], h[m])) m = l;
        if (r < h.length && before(h[r], h[m])) m = r;
        if (m === i) break;
        [h[i], h[m]] = [h[m], h[i]];
        i = m;
      }
    }
    return top;
  }
}

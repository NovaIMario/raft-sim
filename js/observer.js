// The observer sees every server at once, which only a simulation can, and checks Raft's safety
// properties (Figure 3 of the Raft paper) as the run goes:
//
//   election safety        at most one leader per term
//   leader completeness    a new leader's log holds every entry already committed
//   log matching           two logs with an entry of the same index and term agree up to it
//   state machine safety   no two servers apply different entries at the same index, and a
//                          snapshot installed at index i holds the state that index i produced

/** A short label that identifies an entry: its term and the command it carries. */
export const entryKey = e => (e.cmd.type === 'noop' ? `t${e.term} no-op` : `t${e.term} ${e.cmd.client}#${e.cmd.seq}`);

export class Observer {
  constructor(sim) {
    this.sim = sim;
    this.leaders = new Map(); // term -> server elected in it
    this.committed = []; // index -> { key, hash, by } from the first server to apply it
    this.maxApplied = 0;
    this.kinds = new Set();
  }

  violation(kind, detail) {
    if (this.kinds.has(kind)) return; // the first of each kind is the interesting one
    this.kinds.add(kind);
    this.sim.violations.push({ kind, time: this.sim.time, detail });
    this.sim.say(`Violation of ${kind.replace(/-/g, ' ')}: ${detail}`, 'violation');
  }

  elected(id) {
    const n = this.sim.nodes[id];
    const prev = this.leaders.get(n.term);
    if (prev !== undefined && prev !== id) {
      this.violation('election-safety', `${prev} and ${id} were both elected leader in term ${n.term}`);
    }
    this.leaders.set(n.term, id);
    for (let i = n.snapIndex + 1; i <= this.maxApplied; i++) {
      const rec = this.committed[i];
      if (!rec) continue;
      const e = i <= n.lastIndex() ? n.entry(i) : null;
      if (!e || entryKey(e) !== rec.key) {
        this.violation('leader-completeness',
          `${id} won term ${n.term} without committed entry ${i} (${rec.key}); its log has ${e ? entryKey(e) : 'nothing'} there`);
        return;
      }
    }
  }

  applied(id, i, e, kv) {
    const key = entryKey(e);
    const rec = this.committed[i];
    if (!rec) {
      this.committed[i] = { key, hash: kv.hash(), by: id };
      if (i > this.maxApplied) this.maxApplied = i;
    } else if (rec.key !== key) {
      this.violation('state-machine-safety', `${rec.by} applied ${rec.key} at index ${i}, but ${id} applied ${key}`);
    }
  }

  installed(id, i, kv) {
    const rec = this.committed[i];
    if (rec && rec.hash !== kv.hash()) {
      this.violation('state-machine-safety', `${id} installed a snapshot at index ${i} that differs from the state ${rec.by} reached there`);
    }
  }

  logMatching() {
    const live = this.sim.ids.map(id => this.sim.nodes[id]).filter(Boolean);
    for (let a = 0; a < live.length; a++) {
      for (let b = a + 1; b < live.length; b++) {
        const x = live[a];
        const y = live[b];
        const lo = Math.max(x.snapIndex, y.snapIndex) + 1;
        const hi = Math.min(x.lastIndex(), y.lastIndex());
        let agree = lo - 1;
        for (let i = hi; i >= lo; i--) {
          if (x.termAt(i) === y.termAt(i)) {
            agree = i;
            break;
          }
        }
        for (let i = lo; i <= agree; i++) {
          if (entryKey(x.entry(i)) !== entryKey(y.entry(i))) {
            this.violation('log-matching',
              `${x.id} and ${y.id} agree on entry ${agree} but differ at ${i}: ${entryKey(x.entry(i))} against ${entryKey(y.entry(i))}`);
            return;
          }
        }
      }
    }
  }
}

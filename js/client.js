// A client: one operation at a time, sent to whichever server it thinks is leader. It follows
// "not the leader" hints, retries on a timeout with the same sequence number (the server's session
// table makes that safe), and gives up after a while. A request it gave up on may or may not have
// taken effect, so the history marks it indeterminate and a fresh process takes over, as in Jepsen.

export const CLIENT_DEFAULTS = {
  timeout: 220, // retry after this long without an answer
  giveUp: 2000, // abandon an operation after this long
  think: 40, // pause up to this long between operations
  gets: 40, // operation mix, in percent; the rest are appends
  puts: 30,
};

export class Client {
  constructor(sim, id, rng) {
    this.sim = sim;
    this.id = id;
    this.rng = rng;
    this.o = sim.cfg.client;
    this.seq = 0;
    this.proc = 0; // bumped each time an operation is abandoned
    this.leader = rng.pick(sim.ids);
    this.cur = null;
    this.attempt = 0;
  }

  get process() {
    return this.proc ? `${this.id}.${this.proc}` : this.id;
  }

  later(delay, what) {
    // (not `seq`: the event queue stamps its own seq on every event)
    this.sim.q.push(this.sim.time + delay, { k: 'client', id: this.id, what, cseq: this.seq, attempt: this.attempt });
  }

  start() {
    this.later(this.rng.int(0, 50), 'next');
  }

  onEvent(ev) {
    if (ev.what === 'next') {
      this.next();
      return;
    }
    if (!this.cur || ev.cseq !== this.cur.seq || ev.attempt !== this.attempt) return; // superseded
    if (ev.what === 'timeout') this.leader = this.other(this.leader);
    this.send();
  }

  next() {
    const sim = this.sim;
    if (sim.time >= sim.clientsStop) return;
    const r = this.rng.int(1, 100);
    const op = r <= this.o.gets ? 'get' : r <= this.o.gets + this.o.puts ? 'put' : 'append';
    const key = this.rng.pick(sim.cfg.keys);
    this.seq++;
    const rec = {
      id: sim.history.length,
      client: this.id,
      process: this.process,
      op,
      key,
      value: op === 'get' ? null : `${this.id}:${this.seq}`,
      output: null,
      call: sim.time,
      ret: Infinity,
      status: 'pending',
      tries: 0,
    };
    sim.history.push(rec);
    this.cur = { seq: this.seq, rec };
    this.send();
  }

  send() {
    const { rec, seq } = this.cur;
    if (this.sim.time - rec.call >= this.o.giveUp) {
      rec.status = 'info';
      rec.gaveUp = this.sim.time; // for drawing; the checker treats it as never returning
      this.cur = null;
      this.proc++;
      this.later(this.rng.int(0, this.o.think), 'next');
      return;
    }
    this.attempt++;
    rec.tries++;
    this.sim.send(this.id, this.leader, { type: 'REQ', client: this.id, seq, op: rec.op, key: rec.key, value: rec.value });
    this.later(this.o.timeout, 'timeout');
  }

  receive(from, m) {
    if (!this.cur || m.seq !== this.cur.seq) return; // an answer to something already settled
    if (m.ok) {
      const rec = this.cur.rec;
      rec.ret = this.sim.time;
      rec.output = m.result;
      rec.status = 'ok';
      this.cur = null;
      this.leader = from;
      this.sim.lastOk = this.sim.time;
      this.later(this.rng.int(0, this.o.think), 'next');
      return;
    }
    this.attempt++; // the outstanding timeout no longer applies
    if (m.leader && m.leader !== from) {
      this.leader = m.leader;
      this.send();
    } else {
      this.leader = this.other(from); // no leader known there: try elsewhere after a pause
      this.later(25, 'retry');
    }
  }

  other(id) {
    return this.rng.pick(this.sim.ids.filter(x => x !== id));
  }
}

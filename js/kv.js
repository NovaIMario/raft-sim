// The replicated state machine: a key-value store with put, append and get. It keeps a session per
// client (the client's last sequence number and its result), so a request that a client retries
// is applied once however many times it reaches the log (Raft thesis, section 6.3).

import { hash32 } from './rng.js';

export class KV {
  /** @param {{data: object, sessions: object} | null} snap */
  constructor(snap = null) {
    // values are strings and session records are replaced, never edited, so shallow copies suffice
    this.data = snap ? { ...snap.data } : {};
    this.sessions = snap ? { ...snap.sessions } : {};
  }

  /** Apply a committed command and return its result. */
  apply(cmd, dedup = true) {
    if (cmd.type !== 'op') return null;
    const s = this.sessions[cmd.client];
    if (dedup && s && cmd.seq <= s.seq) return cmd.seq === s.seq ? s.result : null;
    let result = 'ok';
    if (cmd.op === 'put') this.data[cmd.key] = cmd.value;
    else if (cmd.op === 'append') this.data[cmd.key] = `${this.read(cmd.key)} ${cmd.value}`.trimStart();
    else result = this.read(cmd.key);
    this.sessions[cmd.client] = { seq: cmd.seq, result };
    return result;
  }

  read(key) {
    return this.data[key] ?? '';
  }

  snapshot() {
    return { data: { ...this.data }, sessions: { ...this.sessions } };
  }

  /** A fingerprint of the whole state, used to check that replicas pass through the same states. */
  hash() {
    let s = '';
    for (const k of Object.keys(this.data).sort()) s += `${k}=${this.data[k]}\n`;
    for (const c of Object.keys(this.sessions).sort()) {
      const x = this.sessions[c];
      s += `${c}:${x.seq}:${x.result}\n`;
    }
    return hash32(s);
  }
}

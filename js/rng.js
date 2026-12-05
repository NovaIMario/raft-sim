// Deterministic random streams. Only 32-bit integer arithmetic and exact floating-point operations
// are used (no Math.random, no Math.log), so a seed produces the same numbers in every JavaScript
// engine, and a run in the browser matches the same run in CI bit for bit.

/** FNV-1a with a murmur3 finaliser: a well-mixed 32-bit hash of a string. */
export function hash32(str) {
  let h = 0x811c9dc5;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  return (h ^ (h >>> 16)) >>> 0;
}

/** sfc32, Chris Doty-Humphrey's small fast counting generator, seeded through splitmix32. */
export class Rng {
  constructor(seed) {
    let s = seed >>> 0;
    const mix = () => {
      s = (s + 0x9e3779b9) >>> 0;
      let z = s;
      z = Math.imul(z ^ (z >>> 16), 0x85ebca6b);
      z = Math.imul(z ^ (z >>> 13), 0xc2b2ae35);
      return (z ^ (z >>> 16)) >>> 0;
    };
    this.a = mix();
    this.b = mix();
    this.c = mix();
    this.d = mix();
    for (let i = 0; i < 12; i++) this.u32();
  }

  u32() {
    let { a, b, c, d } = this;
    const t = (((a + b) | 0) + d) | 0;
    d = (d + 1) | 0;
    a = b ^ (b >>> 9);
    b = (c + (c << 3)) | 0;
    c = (c << 21) | (c >>> 11);
    c = (c + t) | 0;
    this.a = a;
    this.b = b;
    this.c = c;
    this.d = d;
    return t >>> 0;
  }

  /** A float in [0, 1), an exact multiple of 2^-32. */
  float() {
    return this.u32() / 4294967296;
  }

  /** An integer in [lo, hi]. The product is exact for ranges below 2^21, so engines agree. */
  int(lo, hi) {
    return lo + Math.floor(this.float() * (hi - lo + 1));
  }

  chance(p) {
    return this.float() < p;
  }

  pick(xs) {
    return xs[this.int(0, xs.length - 1)];
  }

  shuffle(xs) {
    const a = xs.slice();
    for (let i = a.length - 1; i > 0; i--) {
      const j = this.int(0, i);
      [a[i], a[j]] = [a[j], a[i]];
    }
    return a;
  }
}

/**
 * An independent stream for one part of a run (the network, one server's timers, one client...),
 * so that changing one part of a scenario leaves the randomness of the others alone.
 */
export const stream = (seed, label) => new Rng(hash32(`${seed}/${label}`));

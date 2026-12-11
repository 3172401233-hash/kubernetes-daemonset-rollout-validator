/**
 * Deterministic PRNG (Mulberry32) plus helpers used by workload generators.
 * The same seed always reproduces the same event sequence.
 */
export class Rng {
  constructor(seed) {
    if (!Number.isInteger(seed) || seed < 0) {
      throw new Error("Rng seed must be a non-negative integer");
    }
    this.#state = seed >>> 0;
    if (this.#state === 0) this.#state = 0x9e3779b9;
  }

  #state;

  /** Float in [0, 1). */
  next() {
    this.#state = (this.#state + 0x6d2b79f5) >>> 0;
    let value = this.#state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  }

  /** Integer in [min, max]. */
  int(min, max) {
    if (max < min) throw new Error("rng.int: max < min");
    return min + Math.floor(this.next() * (max - min + 1));
  }

  pick(items) {
    if (items.length === 0) throw new Error("rng.pick: empty list");
    return items[Math.floor(this.next() * items.length)];
  }

 chance(probability) {
    return this.next() < probability;
  }

  /** Exponential inter-arrival with the given rate per second. */
  exponential(ratePerSec) {
    const u = Math.max(this.next(), 1e-12);
    return -Math.log(u) / ratePerSec;
  }
}

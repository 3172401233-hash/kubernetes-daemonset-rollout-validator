/**
 * Virtual, deterministic simulation clock backed by a min-heap.
 * All simulated time flows through this class so that runs are fully
 * reproducible regardless of host scheduling.
 */
export class Clock {
  constructor() {
    this.#nowMs = 0;
    this.#seq = 0;
    this.#heap = [];
  }

  #nowMs;
  #seq;
  #heap;

  nowMs() {
    return this.#nowMs;
  }

  nowSec() {
    return this.#nowMs / 1000;
  }

  /**
   * Schedule `fn` after `delayMs` (or at absolute time `atMs`).
   * Returns an opaque timer id that can be passed to cancel().
   */
  schedule(delayMs, fn) {
    const id = ++this.#seq;
    const entry = { atMs: this.#nowMs + Math.max(0, delayMs), seq: id, fn, cancelled: false };
    this.#push(entry);
    return id;
  }

  scheduleAt(atMs, fn) {
    const id = ++this.#seq;
    const entry = { atMs: Math.max(this.#nowMs, atMs), seq: id, fn, cancelled: false };
    this.#push(entry);
    return id;
  }

  cancel(id) {
    const entry = this.#heap.find((item) => item.seq === id);
    if (entry) entry.cancelled = true;
  }

  /** Number of pending (non-cancelled) timers. */
  pending() {
    return this.#heap.reduce((acc, item) => acc + (item.cancelled ? 0 : 1), 0);
  }

  /** Advance the clock, firing every due timer in time order. */
  advance(deltaMs) {
    const stopAt = this.#nowMs + deltaMs;
    while (this.#heap.length > 0) {
      const next = this.#peek();
      if (next.cancelled) {
        this.#pop();
        continue;
      }
      if (next.atMs > stopAt) break;
      this.#pop();
      this.#nowMs = next.atMs;
      next.fn();
    }
    this.#nowMs = stopAt;
  }

  /** Run until no timers remain, or until `maxMs` simulated time elapses. */
  run(maxMs = Number.POSITIVE_INFINITY) {
    const stopAt = this.#nowMs + maxMs;
    while (this.#heap.length > 0 && this.#nowMs < stopAt) {
      const next = this.#peek();
      if (next.cancelled) {
        this.#pop();
        continue;
      }
      if (next.atMs > stopAt) break;
      this.#pop();
      this.#nowMs = next.atMs;
      next.fn();
    }
    if (this.#nowMs < stopAt) this.#nowMs = stopAt;
  }

  #push(entry) {
    const heap = this.#heap;
    heap.push(entry);
    let idx = heap.length - 1;
    while (idx > 0) {
      const parent = (idx - 1) >> 1;
      if (!this.#less(heap[idx], heap[parent])) break;
      [heap[parent], heap[idx]] = [heap[idx], heap[parent]];
      idx = parent;
    }
  }

  #pop() {
    const heap = this.#heap;
    const top = heap[0];
    const last = heap.pop();
    if (heap.length > 0) {
      heap[0] = last;
      let idx = 0;
      for (;;) {
        const left = idx * 2 + 1;
        const right = left + 1;
        let smallest = idx;
        if (left < heap.length && this.#less(heap[left], heap[smallest])) smallest = left;
        if (right < heap.length && this.#less(heap[right], heap[smallest])) smallest = right;
        if (smallest === idx) break;
        [heap[smallest], heap[idx]] = [heap[idx], heap[smallest]];
        idx = smallest;
      }
    }
    return top;
  }

  #peek() {
    return this.#heap[0];
  }

  #less(a, b) {
    if (a.atMs !== b.atMs) return a.atMs < b.atMs;
    return a.seq < b.seq;
  }
}

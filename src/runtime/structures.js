/**
 * Bounded in-memory data structures. Every collection the controller keeps
 * (matching cache, pod index, reservation table, wait queue) has a hard,
 * explicit capacity and eviction/rejection behaviour instead of growing
 * without limit.
 */

/** Fixed-capacity LRU map used for the node-matching cache. */
export class LruCache {
  constructor(capacity) {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new Error("LruCache capacity must be a positive integer");
    }
    this.capacity = capacity;
    this.#map = new Map();
  }

  #map;

  get size() {
    return this.#map.size;
  }

  get(key) {
    if (!this.#map.has(key)) return undefined;
    const value = this.#map.get(key);
    this.#map.delete(key);
    this.#map.set(key, value);
    return value;
  }

  has(key) {
    return this.#map.has(key);
  }

  set(key, value) {
    if (this.#map.has(key)) this.#map.delete(key);
    this.#map.set(key, value);
    while (this.#map.size > this.capacity) {
      const oldestKey = this.#map.keys().next().value;
      this.#map.delete(oldestKey);
    }
  }

  delete(key) {
    return this.#map.delete(key);
  }

  clear() {
    this.#map.clear();
  }

  keys() {
    return [...this.#map.keys()];
  }
}

/**
 * Fixed-capacity keyed table. Inserts beyond capacity are refused with
 * `false` so callers can expose backpressure rather than silently leaking.
 */
export class BoundedTable {
  constructor(capacity) {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new Error("BoundedTable capacity must be a positive integer");
    }
    this.capacity = capacity;
    this.#map = new Map();
  }

  #map;

  get size() {
    return this.#map.size;
  }

  get full() {
    return this.#map.size >= this.capacity;
  }

  has(key) {
    return this.#map.has(key);
  }

  get(key) {
    return this.#map.get(key);
  }

  set(key, value) {
    if (!this.#map.has(key) && this.#map.size >= this.capacity) return false;
    this.#map.set(key, value);
    return true;
  }

  delete(key) {
    return this.#map.delete(key);
  }

  keys() {
    return this.#map.keys();
  }

  values() {
    return this.#map.values();
  }

  entries() {
    return this.#map.entries();
  }

  clear() {
    this.#map.clear();
  }

  [Symbol.iterator]() {
    return this.#map[Symbol.iterator]();
  }
}

/**
 * Bounded FIFO wait queue with a hard size limit. Enqueue beyond capacity
 * returns false (backpressure); each node/ds pair may appear only once.
 */
export class BoundedWaitQueue {
  constructor(capacity) {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new Error("BoundedWaitQueue capacity must be a positive integer");
    }
    this.capacity = capacity;
    this.#items = [];
    this.#members = new Set();
    this.#highPriority = new Set();
  }

  #items;
  #members;
  #highPriority;

  get size() {
    return this.#items.length;
  }

  get full() {
    return this.#items.length >= this.capacity;
  }

  /** Returns true when enqueued, false when full or already present. */
  enqueue(key, highPriority = false) {
    if (this.#members.has(key)) return true;
    if (this.#items.length >= this.capacity) return false;
    this.#items.push(key);
    this.#members.add(key);
    if (highPriority) this.#highPriority.add(key);
    return true;
  }

  markHighPriority(key) {
    if (this.#members.has(key)) this.#highPriority.add(key);
  }

  isHighPriority(key) {
    return this.#highPriority.has(key);
  }

  dequeue() {
    const key = this.#items.shift();
    if (key === undefined) return undefined;
    this.#members.delete(key);
    return key;
  }

  remove(key) {
    const idx = this.#items.indexOf(key);
    if (idx === -1) return false;
    this.#items.splice(idx, 1);
    this.#members.delete(key);
    this.#highPriority.delete(key);
    return true;
  }

  has(key) {
    return this.#members.has(key);
  }

  clear() {
    this.#items.length = 0;
    this.#members.clear();
    this.#highPriority.clear();
  }

  /**
   * Drain-ready snapshot: high-priority keys first (FIFO among them),
   * followed by normal-priority keys in FIFO order.
   */
  orderedSnapshot() {
    const high = [];
    const normal = [];
    for (const key of this.#items) {
      if (this.#highPriority.has(key)) high.push(key);
      else normal.push(key);
    }
    return [...high, ...normal];
  }

  snapshot() {
    return [...this.#items];
  }
}

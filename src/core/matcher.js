import { LruCache } from "../runtime/structures.js";

/**
 * Selector matching with a bounded, version-keyed cache. A match result is
 * cached under (dsName, dsGeneration, nodeName, nodeEpoch) so a stale entry
 * can never outlive a selector change or a node-label change, while the
 * cache itself remains capped at a fixed number of entries.
 */
export class NodeMatcher {
  constructor(capacity = 4096) {
    this.cache = new LruCache(capacity);
    this.cacheHits = 0;
    this.cacheMisses = 0;
  }

  static matches(selector, labels) {
    for (const [key, value] of Object.entries(selector)) {
      if (labels[key] !== value) return false;
    }
    return true;
  }

  matches(ds, node) {
    const key = `${ds.name}#${ds.generation}|${node.name}#${node.epoch}`;
    const cached = this.cache.get(key);
    if (cached !== undefined) {
      this.cacheHits += 1;
      return cached;
    }
    this.cacheMisses += 1;
    const result = NodeMatcher.matches(ds.selector, node.labels);
    this.cache.set(key, result);
    return result;
  }

  /** Invalidate everything for a node (used when it terminates). */
  invalidateNode(nodeName) {
    for (const key of this.cache.keys()) {
      if (key.includes(`|${nodeName}#`)) this.cache.delete(key);
    }
  }
}

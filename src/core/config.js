/**
 * Hard configuration: timing model and, critically, the explicit memory
 * ceilings for every bounded collection.
 */
export const LIMITS = Object.freeze({
  tickMs: 100,

  // Simulated kubelet/runtime timings.
  podStartMs: 200,
  podReadyMs: 600,
  podTerminateMs: 400,
  terminalGcMs: 2000,

  // A brand-new node is excluded from coverage accounting until it has had
  // this much time to receive its first pod.
  nodeJoinGraceMs: 1000,

  // Reservations that never progress are reaped after this TTL.
  reservationTtlMs: 10000,

  // Hard memory ceilings.
  matchingCacheCapacity: 4096,
  podCapacity: 16384,
  reservationCapacity: 8192,
  waitQueueCapacity: 4096,
  networkStateCapacity: 8192,

  // Rollout concurrency as a fraction of matched nodes (surge budget).
  updateConcurrencyRatio: 0.1,
  // Separate concurrency for filling nodes that have no pod at all.
  gapFillConcurrencyRatio: 0.25,
  // SLO wall-clock bound for any matched node to regain service.
  maxGapMs: 10000,
});

export function concurrencyBudget(nodeCount, ratio) {
  return Math.max(1, Math.floor(nodeCount * ratio));
}

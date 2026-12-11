import { NodePhase, PodPhase } from "../core/models.js";

/**
 * Hard correctness invariants, evaluated against live world state.
 * A scenario calls `checkAll` at every tick; any violation is recorded with
 * the simulated timestamp and concrete offenders.
 */
export class InvariantMonitor {
  constructor(world) {
    this.world = world;
    this.violations = [];
  }

  record(name, detail) {
    this.violations.push({
      atMs: this.world.nowMs(),
      name,
      detail,
    });
  }

  checkAll() {
    this.#singleActivePerPair();
    this.#singleReadyPerPair();
    this.#noStaleReadyPod();
    this.#networkOwnership();
    this.#boundedMemory();
    return this.violations.length === 0;
  }

  #singleActivePerPair() {
    const starting = new Map();
    for (const pod of this.world.registry.pods.values()) {
      if (pod.phase !== PodPhase.STARTING) continue;
      const key = `${pod.dsName}@${pod.nodeName}`;
      const list = starting.get(key) ?? [];
      list.push(pod.uid);
      starting.set(key, list);
    }
    // Two Starting pods on one pair means two concurrent registrations: the
    // single-instance admission failed. One Starting + one Ready is the
    // legitimate surge window (old version serves while new version warms).
    for (const [key, uids] of starting) {
      if (uids.length > 1) this.record("dual-starting-instance", { key, uids });
    }
  }

  #singleReadyPerPair() {
    const seen = new Map();
    for (const pod of this.world.registry.pods.values()) {
      if (pod.phase !== PodPhase.READY) continue;
      const key = `${pod.dsName}@${pod.nodeName}`;
      const list = seen.get(key) ?? [];
      list.push(pod.uid);
      seen.set(key, list);
    }
    for (const [key, uids] of seen) {
      // At most one pod may be Ready per pair. The make-before-break handoff
      // retires the previous Ready pod in the same synchronous event, so if
      // two Ready pods are ever observed together the handoff contract broke.
      if (uids.length > 1) this.record("dual-ready-instance", { key, uids });
    }
  }

  /**
   * A Ready pod must be valid for its node. During a rolling update an
   * old-generation pod may legitimately keep serving ("previous available
   * version") until its replacement is admitted; it only becomes a violation
   * when its node epoch is stale (label/drain change) or the node no longer
   * matches the selector, since then it must have been fenced out.
   */
  #noStaleReadyPod() {
    for (const pod of this.world.registry.pods.values()) {
      if (pod.phase !== PodPhase.READY) continue;
      const ds = this.world.getDaemonSet(pod.dsName);
      const node = this.world.getNode(pod.nodeName);
      if (!ds || !node) {
        this.record("ready-pod-orphan", { pod: pod.uid });
        continue;
      }
      if (pod.fenceToken.nodeEpoch !== node.epoch) {
        this.record("stale-node-epoch-ready", { pod: pod.uid, podEpoch: pod.fenceToken.nodeEpoch, nodeEpoch: node.epoch });
      }
      // Ready pods created before a failover keep serving; fencing only
      // rejects new registrations and side effects from a stale epoch.
      if (
        pod.phase === PodPhase.STARTING &&
        pod.controllerEpoch !== this.world.controller.leaderEpoch(pod.dsName)
      ) {
        this.record("stale-controller-starting", { pod: pod.uid, podEpoch: pod.controllerEpoch });
      }
      if (node.phase !== NodePhase.READY) {
        this.record("ready-pod-on-nonready-node", { pod: pod.uid, nodePhase: node.phase });
      }
      if (!this.world.matcher.matches(ds, node)) {
        this.record("ready-pod-selector-mismatch", { pod: pod.uid });
      }
    }
  }

  /** Network state, when present, must belong to the node's current active pod. */
  #networkOwnership() {
    for (const node of this.world.nodes.values()) {
      const state = this.world.network.get(node.name);
      if (!state) continue;
      const ownerPod = [...this.world.registry.pods.values()].find(
        (pod) => pod.fenceToken.toString() === state.ownerToken,
      );
      if (!ownerPod) {
        this.record("orphan-network-state", { node: node.name });
        continue;
      }
      // A Terminating pod legitimately retains ownership until its fenced
      // teardown completes; only terminal history must not own state.
      if (ownerPod.phase === PodPhase.FAILED || ownerPod.phase === PodPhase.SUCCEEDED) {
        this.record("network-owned-by-inactive-pod", {
          node: node.name,
          pod: ownerPod.uid,
          phase: ownerPod.phase,
        });
      }
    }
  }

  #boundedMemory() {
    const checks = [
      ["matching-cache", this.world.matcher.cache.size, this.world.matcher.cache.capacity],
      ["pod-table", this.world.registry.pods.size, this.world.registry.podCapacity],
      ["reservation-table", this.world.registry.reservations.size, this.world.registry.reservationCapacity],
      ["wait-queue", this.world.controller.waitQueue.size, this.world.controller.waitQueue.capacity],
      ["network-state", this.world.network.size, this.world.network.capacity],
    ];
    for (const [name, size, capacity] of checks) {
      if (size > capacity) this.record("memory-overflow", { name, size, capacity });
    }
  }
}

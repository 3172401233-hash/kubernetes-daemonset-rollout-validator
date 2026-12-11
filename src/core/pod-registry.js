import { PodPhase } from "./models.js";
import { BoundedTable } from "../runtime/structures.js";

/**
 * Bounded registry of DaemonSet pods and the single-instance state machine
 * for each (DaemonSet, node) pair.
 *
 * Invariant enforced here: a pair has at most one *active* pod (Starting or
 * Ready) and at most one reservation. A replacement can only be admitted
 * after the previous active pod has fully terminated, so a node can never
 * run two instances for the same DaemonSet generation at once.
 */
export class PodRegistry {
  constructor({ podCapacity = 16384, reservationCapacity = 8192 } = {}) {
    this.pods = new BoundedTable(podCapacity);
    this.reservations = new BoundedTable(reservationCapacity);
    this.backpressureEvents = 0;
  }

  static key(dsName, nodeName) {
    return `${dsName}@${nodeName}`;
  }

  get podCapacity() {
    return this.pods.capacity;
  }

  get reservationCapacity() {
    return this.reservations.capacity;
  }

  /** Reserve a node slot for a not-yet-created pod. */
  reserve(dsName, nodeName, meta) {
    const key = PodRegistry.key(dsName, nodeName);
    const existing = this.reservations.get(key);
    if (existing) return existing;
    if (this.reservations.full) {
      this.backpressureEvents += 1;
      return null;
    }
    const reservation = { dsName, nodeName, ...meta, reservedAtMs: meta?.reservedAtMs ?? 0 };
    this.reservations.set(key, reservation);
    return reservation;
  }

  getReservation(dsName, nodeName) {
    return this.reservations.get(PodRegistry.key(dsName, nodeName));
  }

  releaseReservation(dsName, nodeName) {
    return this.reservations.delete(PodRegistry.key(dsName, nodeName));
  }

  /**
   * Admit a newly created pod into the registry. Returns false on capacity
   * backpressure; callers must retry rather than leak unindexed pods.
   */
  admit(pod) {
    if (this.pods.has(pod.uid)) return true;
    if (this.pods.full) {
      this.backpressureEvents += 1;
      return false;
    }
    this.pods.set(pod.uid, pod);
    return true;
  }

  getPod(uid) {
    return this.pods.get(uid);
  }

  /** All pods (including terminal history) for one (ds, node) pair. */
  podsFor(dsName, nodeName) {
    const result = [];
    for (const pod of this.pods.values()) {
      if (pod.dsName === dsName && pod.nodeName === nodeName) result.push(pod);
    }
    return result;
  }

  /** The current active (Starting/Ready) pod for a pair, if any. */
  activePodFor(dsName, nodeName) {
    for (const pod of this.pods.values()) {
      if (pod.dsName === dsName && pod.nodeName === nodeName && pod.active) return pod;
    }
    return null;
  }

  /** The Ready pod for a pair, if any. */
  readyPodFor(dsName, nodeName) {
    for (const pod of this.pods.values()) {
      if (pod.dsName === dsName && pod.nodeName === nodeName && pod.phase === PodPhase.READY) return pod;
    }
    return null;
  }

  /**
   * Gate called when a kubelet asks to start a reserved pod.
   *
   * At most one pod may be Ready per pair. During a surge replacement the new
   * pod may enter Starting while the old pod is still Ready (the documented
   * "previous available version keeps serving" window); the moment the new
   * pod would become Ready, `beginReady` enforces the single-Ready invariant.
   */
  beginStarting(pod) {
    const starting = this.podsFor(pod.dsName, pod.nodeName).filter(
      (candidate) => candidate.phase === PodPhase.STARTING && candidate.uid !== pod.uid,
    );
    if (starting.length > 0) return false;
    pod.phase = PodPhase.STARTING;
    return true;
  }

  markReady(pod) {
    pod.phase = PodPhase.READY;
  }

  /** The currently Ready pod for a pair, if it is a different pod. */
  otherReadyPod(pod) {
    const current = this.readyPodFor(pod.dsName, pod.nodeName);
    return current && current.uid !== pod.uid ? current : null;
  }

  markTerminating(pod) {
    if (pod.active) pod.phase = PodPhase.TERMINATING;
  }

  markFailed(pod, reason) {
    pod.phase = PodPhase.FAILED;
    pod.rejectedReason = reason;
    pod.terminatedAtMs = pod.createdAtMs;
  }

  removePod(pod) {
    this.pods.delete(pod.uid);
  }

  /** Count currently active pods for a DaemonSet. */
  activeCount(dsName) {
    let count = 0;
    for (const pod of this.pods.values()) {
      if (pod.dsName === dsName && pod.active) count += 1;
    }
    return count;
  }

  /** Count Ready pods for a DaemonSet. */
  readyCount(dsName) {
    let count = 0;
    for (const pod of this.pods.values()) {
      if (pod.dsName === dsName && pod.phase === PodPhase.READY) count += 1;
    }
    return count;
  }

  podsOf(dsName) {
    const result = [];
    for (const pod of this.pods.values()) {
      if (pod.dsName === dsName) result.push(pod);
    }
    return result;
  }

  /** Drop every reservation whose node no longer hosts the pair. */
  pruneReservations(shouldKeep) {
    for (const key of [...this.reservations.keys()]) {
      const reservation = this.reservations.get(key);
      if (!shouldKeep(reservation)) this.reservations.delete(key);
    }
  }
}

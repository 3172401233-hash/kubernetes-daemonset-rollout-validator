/**
 * Core domain objects. These mirror the small subset of the Kubernetes API
 * that matters for DaemonSet rollout correctness.
 */

export const PodPhase = Object.freeze({
  PENDING: "Pending",
  STARTING: "Starting",
  READY: "Ready",
  TERMINATING: "Terminating",
  FAILED: "Failed",
  SUCCEEDED: "Succeeded",
});

export const NodePhase = Object.freeze({
  READY: "Ready",
  DRAINING: "Draining",
  TERMINATED: "Terminated",
});

let podSequence = 0;

export function resetPodSequence() {
  podSequence = 0;
}

export class Pod {
  constructor({ nodeName, dsName, generation, image, controllerEpoch, fenceToken }) {
    this.uid = `pod-${dsName}-${++podSequence}`;
    this.nodeName = nodeName;
    this.dsName = dsName;
    this.generation = generation;
    this.image = image;
    this.controllerEpoch = controllerEpoch;
    this.fenceToken = fenceToken;
    this.phase = PodPhase.PENDING;
    this.createdAtMs = 0;
    this.readyAtMs = null;
    this.terminatedAtMs = null;
    /** Set when registration is rejected by the fence guard. */
    this.rejectedReason = null;
  }

  get active() {
    return this.phase === PodPhase.STARTING || this.phase === PodPhase.READY;
  }

  get ready() {
    return this.phase === PodPhase.READY;
  }
}

export class Node {
  constructor(name, labels = {}) {
    this.name = name;
    this.labels = { ...labels };
    this.phase = NodePhase.READY;
    /** Monotonic per-node epoch; bumped on every label change and on drain. */
    this.epoch = 1;
    this.joinedAtMs = 0;
  }

  setLabels(labels) {
    this.labels = { ...labels };
    this.epoch += 1;
  }

  patchLabels(patch) {
    this.labels = { ...this.labels, ...patch };
    this.epoch += 1;
  }

  drain() {
    this.phase = NodePhase.DRAINING;
    this.epoch += 1;
  }

  terminate() {
    this.phase = NodePhase.TERMINATED;
    this.epoch += 1;
  }

  get isReady() {
    return this.phase === NodePhase.READY;
  }
}

export class DaemonSet {
  constructor(name, { selector = {}, image = "app:v1", maxSurge = 0.1, maxUnavailable = 0 } = {}) {
    this.name = name;
    this.selector = { ...selector };
    this.image = image;
    /** Observed generation; each template bump increments it. */
    this.generation = 1;
    this.maxSurge = maxSurge;
    this.maxUnavailable = maxUnavailable;
  }

  /**
   * Publish a new rollout revision. A new image marks a template change and
   * therefore creates a fresh generation.
   */
  rollout(image) {
    this.image = image;
    this.generation += 1;
    return this.generation;
  }

  updateSelector(selector) {
    this.selector = { ...selector };
    this.generation += 1;
    return this.generation;
  }
}

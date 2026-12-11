import { Clock } from "../runtime/clock.js";
import { NodeMatcher } from "../core/matcher.js";
import { FenceGuard, FenceToken, Reject } from "../core/fencing.js";
import { NetworkStateStore } from "../core/network-state.js";
import { PodRegistry } from "../core/pod-registry.js";
import { Node, NodePhase, Pod, PodPhase } from "../core/models.js";
import { LIMITS } from "../core/config.js";

/**
 * Simulated cluster: virtual clock, node/ds store, kubelet pod lifecycle and
 * the fenced network-state store. All side effects flow through the fence
 * guard, so stale registrations and stale teardowns are observable as
 * rejected events rather than corrupting node state.
 */
export class World {
  constructor({ limits = LIMITS } = {}) {
    this.limits = limits;
    this.clock = new Clock();
    this.matcher = new NodeMatcher(limits.matchingCacheCapacity);
    this.guard = new FenceGuard();
    this.registry = new PodRegistry({
      podCapacity: limits.podCapacity,
      reservationCapacity: limits.reservationCapacity,
    });
    this.network = new NetworkStateStore(this.guard, {
      capacity: limits.networkStateCapacity,
    });

    this.nodes = new Map();
    this.daemonSets = new Map();

    this.schedulingLatenciesMs = [];
    this.latencyRecords = [];
    this.coverageSamples = [];
    this.memoryPeak = new Map();
    this.createdPods = 0;
    this.readyPods = 0;
    this.rejectedRegistrations = 0;
    this.rejectedSideEffects = 0;

    this.#scheduleTick();
    this.#scheduleSampling();
  }

  #ticking = false;

  nowMs() {
    return this.clock.nowMs();
  }

  listNodes() {
    return [...this.nodes.values()];
  }

  getNode(name) {
    return this.nodes.get(name);
  }

  addNode(node) {
    node.joinedAtMs = this.clock.nowMs();
    this.nodes.set(node.name, node);
    return node;
  }

  removeNode(name) {
    const node = this.nodes.get(name);
    if (node) node.terminate();
    this.network.purge(name);
    this.matcher.invalidateNode(name);
  }

  /** Controller hook: drop all node-level state for a removed node. */
  purgeNodeState(name) {
    this.network.purge(name);
    this.matcher.invalidateNode(name);
  }

  listDaemonSets() {
    return [...this.daemonSets.values()];
  }

  getDaemonSet(name) {
    return this.daemonSets.get(name);
  }

  addDaemonSet(ds) {
    this.daemonSets.set(ds.name, ds);
  }

  setController(controller) {
    this.controller = controller;
  }

  #scheduleTick() {
    this.clock.schedule(this.limits.tickMs, () => {
      if (!this.#ticking) {
        this.#ticking = true;
        try {
          this.controller?.tick();
        } finally {
          this.#ticking = false;
        }
      }
      this.#scheduleTick();
    });
  }

  #scheduleSampling() {
    this.clock.schedule(this.limits.tickMs, () => {
      this.sampleCoverage();
      this.sampleMemory();
      this.#scheduleSampling();
    });
  }

  /** Record the high-water mark of every bounded collection. */
  sampleMemory() {
    const readings = {
      matchingCache: { size: this.matcher.cache.size, capacity: this.matcher.cache.capacity },
      podTable: { size: this.registry.pods.size, capacity: this.registry.podCapacity },
      reservations: { size: this.registry.reservations.size, capacity: this.registry.reservationCapacity },
      waitQueue: {
        size: this.controller?.waitQueue.size ?? 0,
        capacity: this.limits.waitQueueCapacity,
      },
      networkState: { size: this.network.size, capacity: this.network.capacity },
    };
    for (const [name, reading] of Object.entries(readings)) {
      const previous = this.memoryPeak.get(name);
      if (!previous || reading.size > previous.peak) {
        this.memoryPeak.set(name, { peak: reading.size, capacity: reading.capacity });
      }
    }
  }

  advance(deltaMs) {
    this.clock.advance(deltaMs);
  }

  run(maxMs) {
    this.clock.run(maxMs);
  }

  /**
   * Create a pod already accepted into the bounded registry. Returns false
   * on capacity backpressure. The kubelet lifecycle is scheduled afterwards.
   */
  createPod(pod) {
    pod.createdAtMs = this.clock.nowMs();
    if (!this.registry.admit(pod)) return false;
    this.createdPods += 1;
    this.clock.schedule(this.limits.podStartMs, () => this.#kubeletStart(pod));
    return true;
  }

  /**
   * Kubelet asks the runtime to start a reserved pod. The registry enforces
   * the single-active-instance gate; if the previous pod is still terminating,
   * the start is retried with backoff instead of running two instances.
   */
  #kubeletStart(pod, attempt = 0) {
    const live = this.registry.getPod(pod.uid);
    if (!live || live.phase === PodPhase.TERMINATING || live.phase === PodPhase.FAILED) return;
    if (live.phase !== PodPhase.PENDING) return;

    const node = this.nodes.get(pod.nodeName);
    const ds = this.daemonSets.get(pod.dsName);
    if (!node || !ds || node.phase !== NodePhase.READY) {
      this.#failPod(pod, "node-gone");
      return;
    }

    const admitted = this.registry.beginStarting(pod);
    if (!admitted) {
      const backoff = Math.min(
        this.limits.podStartMs * (attempt + 1),
        this.limits.reservationTtlMs,
      );
      this.clock.schedule(backoff, () => this.#kubeletStart(pod, attempt + 1));
      return;
    }

    // Registration + network side effects are fenced. A stale pod (old node
    // epoch, old DS generation or superseded controller epoch) is rejected.
    try {
      this.guard.checkRegistration(
        pod.fenceToken,
        node,
        ds,
        this.controller.leaderEpoch(pod.dsName),
      );
      this.network.put(
        node,
        pod.fenceToken,
        { podUid: pod.uid, generation: pod.generation },
        this.controller.leaderEpoch(pod.dsName),
      );
    } catch (error) {
      if (error instanceof Reject) {
        this.rejectedRegistrations += 1;
        this.#failPod(pod, error.reason);
        return;
      }
      throw error;
    }

    this.clock.schedule(this.limits.podReadyMs, () => this.#kubeletReady(pod));
  }

  #kubeletReady(pod) {
    const live = this.registry.getPod(pod.uid);
    if (!live || live.phase !== PodPhase.STARTING) return;
    const node = this.nodes.get(pod.nodeName);
    if (!node || node.phase !== NodePhase.READY) {
      this.#failPod(pod, "node-gone");
      return;
    }

    // Make-before-break handoff: promote the warmed replacement to Ready and,
    // in the same synchronous event, retire the old Ready pod. Two Ready pods
    // therefore never coexist across a controller/sampling tick, while the
    // node always has at least one Ready pod during the replacement.
    const previousReady = this.registry.otherReadyPod(pod);
    this.registry.markReady(pod);
    pod.readyAtMs = this.clock.nowMs();
    this.readyPods += 1;
    if (previousReady) {
      this.requestTerminate(previousReady);
    }
    const latencyMs = pod.readyAtMs - pod.createdAtMs;
    this.schedulingLatenciesMs.push(latencyMs);
    this.latencyRecords.push({ podUid: pod.uid, readyAtMs: pod.readyAtMs, latencyMs });
  }

  requestTerminate(pod) {
    const live = this.registry.getPod(pod.uid);
    if (!live || live.phase === PodPhase.TERMINATING || live.phase === PodPhase.FAILED) {
      return;
    }
    this.registry.markTerminating(pod);
    if (pod.phase === PodPhase.PENDING) {
      this.clock.schedule(0, () => this.#finishTermination(pod));
      return;
    }
    this.clock.schedule(this.limits.podTerminateMs, () => this.#finishTermination(pod));
  }

  #finishTermination(pod) {
    const live = this.registry.getPod(pod.uid);
    if (!live) return;
    const node = this.nodes.get(pod.nodeName);

    // Fenced teardown: an old pod whose node epoch/controller epoch is stale
    // cannot delete a newer pod's network state. If the fenced delete is
    // rejected, the state belongs to a superseded token and is reaped here.
    if (node) {
      try {
        const deleted = this.network.delete(
          node,
          pod.fenceToken,
          this.controller.leaderEpoch(pod.dsName),
        );
        if (!deleted && this.network.get(node.name)?.ownerToken === pod.fenceToken.toString()) {
          this.network.purge(node.name);
        }
      } catch (error) {
        if (error instanceof Reject) {
          this.rejectedSideEffects += 1;
          if (this.network.get(node.name)?.ownerToken === pod.fenceToken.toString()) {
            this.network.purge(node.name);
          }
        } else {
          throw error;
        }
      }
    }

    const wasReady = live.phase === PodPhase.TERMINATING && live.readyAtMs !== null;
    live.phase = PodPhase.SUCCEEDED;
    live.terminatedAtMs = this.clock.nowMs();
    if (wasReady) this.readyPods = Math.max(0, this.readyPods - 1);
    this.registry.releaseReservation(pod.dsName, pod.nodeName);
    this.clock.schedule(this.limits.terminalGcMs, () => {
      const current = this.registry.getPod(pod.uid);
      if (current && (current.phase === PodPhase.SUCCEEDED || current.phase === PodPhase.FAILED)) {
        this.registry.removePod(current);
      }
    });
  }

  #failPod(pod, reason) {
    const live = this.registry.getPod(pod.uid);
    if (!live) return;
    this.registry.markFailed(live, reason);
    live.terminatedAtMs = this.clock.nowMs();
    this.registry.releaseReservation(pod.dsName, pod.nodeName);
    this.clock.schedule(this.limits.terminalGcMs, () => {
      const current = this.registry.getPod(pod.uid);
      if (current && current.phase === PodPhase.FAILED) this.registry.removePod(current);
    });
  }

  /**
   * Coverage sample: fraction of eligible matched Ready nodes that have a
   * Ready pod. Newly joined nodes get a short grace period so scheduling
   * startup is not counted as a coverage regression.
   */
  sampleCoverage() {
    for (const ds of this.daemonSets.values()) {
      let eligible = 0;
      let covered = 0;
      for (const node of this.nodes.values()) {
        if (node.phase !== NodePhase.READY) continue;
        if (!this.matcher.matches(ds, node)) continue;
        if (this.clock.nowMs() - node.joinedAtMs < this.limits.nodeJoinGraceMs) continue;
        eligible += 1;
        if (this.registry.readyPodFor(ds.name, node.name)) covered += 1;
      }
      const ratio = eligible === 0 ? 1 : covered / eligible;
      this.coverageSamples.push({
        atMs: this.clock.nowMs(),
        dsName: ds.name,
        eligible,
        covered,
        ratio,
      });
    }
  }

  /** Current per-DS coverage across eligible matched nodes. */
  coverage(dsName) {
    let eligible = 0;
    let covered = 0;
    for (const node of this.nodes.values()) {
      if (node.phase !== NodePhase.READY) continue;
      const ds = this.daemonSets.get(dsName);
      if (!this.matcher.matches(ds, node)) continue;
      if (this.clock.nowMs() - node.joinedAtMs < this.limits.nodeJoinGraceMs) continue;
      eligible += 1;
      if (this.registry.readyPodFor(dsName, node.name)) covered += 1;
    }
    return { eligible, covered, ratio: eligible === 0 ? 1 : covered / eligible };
  }

  /** Simulate a duplicate (stale) controller creating a pod without a valid token. */
  simulateDuplicateControllerCreate(dsName, nodeName, staleEpoch) {
    const ds = this.daemonSets.get(dsName);
    const node = this.nodes.get(nodeName);
    if (!ds || !node) return null;
    const staleToken = new FenceToken(dsName, nodeName, node.epoch, ds.generation, staleEpoch);
    staleToken.issuedAtMs = this.clock.nowMs();
    const pod = new Pod({
      nodeName,
      dsName,
      generation: ds.generation,
      image: ds.image,
      controllerEpoch: staleEpoch,
      fenceToken: staleToken,
    });
    if (!this.registry.admit(pod)) return null;
    this.createdPods += 1;
    this.clock.schedule(this.limits.podStartMs, () => this.#kubeletStart(pod));
    return pod;
  }
}

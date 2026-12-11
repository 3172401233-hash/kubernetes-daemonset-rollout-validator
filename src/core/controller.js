import { FenceToken } from "./fencing.js";
import { NodePhase, Pod } from "./models.js";
import { BoundedWaitQueue } from "../runtime/structures.js";
import { LIMITS, concurrencyBudget } from "./config.js";

/**
 * DaemonSet controller with explicit fencing, single-instance admission and
 * budgeted rolling replacement.
 *
 * It drives a `world` abstraction (the simulator, or a fake in unit tests)
 * that owns node/ds state, the clock and the pod lifecycle.
 */
export class DaemonSetController {
  constructor(world, { limits = LIMITS } = {}) {
    this.world = world;
    this.limits = limits;
    this.registry = world.registry;
    this.matcher = world.matcher;
    this.guard = world.guard;
    this.waitQueue = new BoundedWaitQueue(limits.waitQueueCapacity);
    /** dsName -> active leader epoch; bumped on failover. */
    this.activeEpoch = new Map();
    this.tickCount = 0;
    this.queueRejections = 0;
  }

  leaderEpoch(dsName) {
    return this.activeEpoch.get(dsName) ?? 1;
  }

  /** Simulate controller failover / leader election: new fence epoch. */
  failover(dsName) {
    const next = (this.activeEpoch.get(dsName) ?? 1) + 1;
    this.activeEpoch.set(dsName, next);
    return next;
  }

  tick() {
    this.tickCount += 1;
    for (const ds of this.world.listDaemonSets()) {
      this.#reconcile(ds);
    }
  }

  #enqueue(dsName, nodeName, highPriority) {
    const key = `${dsName}@${nodeName}`;
    if (this.waitQueue.has(key)) {
      if (highPriority) this.waitQueue.markHighPriority(key);
      return;
    }
    const ok = this.waitQueue.enqueue(key, highPriority);
    if (!ok) this.queueRejections += 1;
  }

  #reconcile(ds) {
    const nowMs = this.world.nowMs();
    const controllerEpoch = this.leaderEpoch(ds.name);
    const nodes = this.world.listNodes();

    const desired = new Map();
    for (const node of nodes) {
      desired.set(
        node.name,
        node.phase !== NodePhase.TERMINATED && this.matcher.matches(ds, node),
      );
    }

    // Reap dead or stale reservations so the bounded table cannot fill up.
    this.registry.pruneReservations((reservation) => {
      if (reservation.dsName !== ds.name) return true;
      const node = this.world.getNode(reservation.nodeName);
      if (!node || node.phase === NodePhase.TERMINATED) return false;
      if (nowMs - reservation.reservedAtMs > this.limits.reservationTtlMs) return false;
      if (reservation.generation !== ds.generation) return false;
      if (reservation.controllerEpoch !== controllerEpoch) return false;
      return true;
    });

    const gapNodes = [];
    const updateNodes = [];

    for (const node of nodes) {
      const key = `${ds.name}@${node.name}`;
      const activePods = this.registry
        .podsFor(ds.name, node.name)
        .filter((pod) => pod.active);
      const active = activePods[0] ?? null;
      const reservation = this.registry.getReservation(ds.name, node.name);
      const wanted = desired.get(node.name) === true && node.phase === NodePhase.READY;

      if (!wanted) {
        // Drain, termination or selector mismatch: fence everything out.
        if (reservation) this.registry.releaseReservation(ds.name, node.name);
        for (const pod of activePods) this.world.requestTerminate(pod);
        if (node.phase === NodePhase.TERMINATED) this.world.purgeNodeState?.(node.name);
        this.waitQueue.remove(key);
        continue;
      }

      // A stale Starting pod (already superseded before it became Ready) is
      // discarded immediately. Stale *Ready* pods keep serving until their
      // budgeted replacement completes the single-Ready handoff.
      for (const pod of activePods) {
        if (!pod.ready && this.#podIsStale(pod, ds, node, controllerEpoch)) {
          this.world.requestTerminate(pod);
          if (reservation?.podUid === pod.uid) {
            this.registry.releaseReservation(ds.name, node.name);
          }
        }
      }
      const liveReservation = this.registry.getReservation(ds.name, node.name);
      const freshReady = activePods.some(
        (pod) => pod.ready && !this.#podIsStale(pod, ds, node, controllerEpoch),
      );
      const hasServingPod = activePods.some((pod) => pod.ready);
      const needsReplacement =
        !freshReady &&
        activePods.some((pod) => this.#podIsStale(pod, ds, node, controllerEpoch));

      if (!active) {
        if (!liveReservation || this.#reservationIsStale(liveReservation, ds, controllerEpoch)) {
          if (liveReservation) this.registry.releaseReservation(ds.name, node.name);
          gapNodes.push(node.name);
        }
      } else if (!hasServingPod) {
        gapNodes.push(node.name);
      } else if (needsReplacement) {
        updateNodes.push(node.name);
      }
    }

    // Drop queued keys whose work no longer exists or is already covered.
    for (const key of this.waitQueue.snapshot()) {
      const [dsName, nodeName] = key.split("@");
      if (dsName !== ds.name) continue;
      const node = this.world.getNode(nodeName);
      const wanted = node && node.phase === NodePhase.READY && desired.get(nodeName) === true;
      if (!wanted) {
        this.waitQueue.remove(key);
        continue;
      }
      const active = this.registry.activePodFor(ds.name, nodeName);
      if (active && !this.#podIsStale(active, ds, node, controllerEpoch)) {
        this.waitQueue.remove(key);
      }
    }

    for (const nodeName of gapNodes) this.#enqueue(ds.name, nodeName, true);
    for (const nodeName of updateNodes) this.#enqueue(ds.name, nodeName, false);

    const matchedCount = Math.max(1, nodes.filter((node) => desired.get(node.name)).length);
    const gapBudget = concurrencyBudget(matchedCount, this.limits.gapFillConcurrencyRatio);
    const surgeBudget = concurrencyBudget(matchedCount, this.limits.updateConcurrencyRatio);

    let gapInflight = 0;
    let surgeInflight = 0;
    for (const node of nodes) {
      if (!desired.get(node.name) || node.phase !== NodePhase.READY) continue;
      const active = this.registry.activePodFor(ds.name, node.name);
      const reservation = this.registry.getReservation(ds.name, node.name);
      if (!reservation) continue;
      if (!active) gapInflight += 1;
      else if (this.#podIsStale(active, ds, node, controllerEpoch)) surgeInflight += 1;
    }

    this.#dispatch(
      ds,
      controllerEpoch,
      Math.max(0, gapBudget - gapInflight),
      Math.max(0, surgeBudget - surgeInflight),
    );
  }

  #reservationIsStale(reservation, ds, controllerEpoch) {
    return (
      reservation.generation !== ds.generation ||
      reservation.controllerEpoch !== controllerEpoch
    );
  }

  /**
   * An active pod is stale and must be replaced when its DS generation, node
   * epoch (label/drain change) or controller epoch no longer matches.
   */
  #podIsStale(pod, ds, node, controllerEpoch) {
    return (
      pod.generation !== ds.generation ||
      pod.fenceToken.nodeEpoch !== node.epoch ||
      pod.controllerEpoch !== controllerEpoch
    );
  }

  #dispatch(ds, controllerEpoch, gapRemaining, surgeRemaining) {
    for (const key of this.waitQueue.orderedSnapshot()) {
      const highPriority = this.waitQueue.isHighPriority(key);
      // Ordered snapshot is high-priority first. Once both budgets are
      // exhausted there is nothing left to do this tick.
      if (gapRemaining === 0 && surgeRemaining === 0) break;
      if (highPriority && gapRemaining === 0) continue;
      if (!highPriority && surgeRemaining === 0) break;
      const [dsName, nodeName] = key.split("@");
      if (dsName !== ds.name) continue;

      const node = this.world.getNode(nodeName);
      if (!node || node.phase !== NodePhase.READY) continue;
      if (!this.matcher.matches(ds, node)) continue;

      const active = this.registry.activePodFor(ds.name, nodeName);
      const reservation = this.registry.getReservation(ds.name, nodeName);

      if (highPriority) {
        if (active) {
          this.waitQueue.remove(key);
          continue;
        }
        if (reservation) continue;
      } else {
        if (!active || !this.#podIsStale(active, ds, node, controllerEpoch)) {
          this.waitQueue.remove(key);
          continue;
        }
        if (reservation) continue;
      }

      const token = new FenceToken(ds.name, nodeName, node.epoch, ds.generation, controllerEpoch);
      token.issuedAtMs = this.world.nowMs();
      const pod = new Pod({
        nodeName,
        dsName: ds.name,
        generation: ds.generation,
        image: ds.image,
        controllerEpoch,
        fenceToken: token,
      });
      const reserved = this.registry.reserve(ds.name, nodeName, {
        generation: ds.generation,
        controllerEpoch,
        nodeEpoch: node.epoch,
        podUid: null,
        reservedAtMs: this.world.nowMs(),
      });
      if (!reserved) {
        this.queueRejections += 1;
        break;
      }
      const created = this.world.createPod(pod);
      if (!created) {
        this.registry.releaseReservation(ds.name, nodeName);
        break;
      }
      reserved.podUid = pod.uid;
      this.waitQueue.remove(key);
      if (highPriority) gapRemaining -= 1;
      else surgeRemaining -= 1;
    }
  }
}

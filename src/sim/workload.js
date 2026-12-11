import { Rng } from "../runtime/rng.js";
import { DaemonSet, Node } from "../core/models.js";

/**
 * Deterministic workload generators. Every random choice goes through the
 * seeded Rng so a scenario is fully reproducible.
 */

export function buildBaseCluster(world, { nodeCount = 60, seed = 1, dsName = "ds", selector = { role: "worker" } } = {}) {
  const rng = new Rng(seed);
  const ds = new DaemonSet(dsName, { selector, image: "app:v1" });
  world.addDaemonSet(ds);
  for (let i = 0; i < nodeCount; i += 1) {
    const labels = { role: "worker", zone: `z${rng.int(1, 3)}`, id: `n${i}` };
    world.addNode(new Node(`node-${i}`, labels));
  }
  return { ds, rng };
}

/**
 * Baseline: stable cluster, one rolling update across all matched nodes.
 * No churn; establishes throughput and latency baselines.
 */
export function scheduleBaseline(world, { durationMs = 20_000, rolloutAtMs = 2_000, anchorMs = null } = {}) {
  const ds = world.listDaemonSets()[0];
  const atMs = anchorMs ?? world.clock.nowMs() + rolloutAtMs;
  world.clock.scheduleAt(atMs, () => ds.rollout("app:v2"));
  return { durationMs, rolloutAtMs };
}

/**
 * Chaos: rapid label flips, drains, new-node joins and repeated rollouts,
 * including controller failover. Reproduces the original race conditions.
 */
export function scheduleChaos(world, {
  seed = 42,
  durationMs = 30_000,
  rolloutAtMs = 2_000,
  churnIntervalMs = 1_200,
  joinEveryMs = 1_500,
  drainEveryMs = 2_500,
  failoverAtMs = [6_000, 14_000, 22_000],
  churnRatio = 0.02,
} = {}) {
  const rng = new Rng(seed);
  const ds = world.listDaemonSets()[0];
  const events = [];
  let nextNodeId = world.listNodes().length;

  world.clock.scheduleAt(rolloutAtMs, () => {
    ds.rollout("app:v2");
    events.push({ atMs: world.nowMs(), type: "rollout", generation: ds.generation });
  });

  // Rapid label churn: flip the selector-relevant label on random nodes.
  for (let at = churnIntervalMs; at < durationMs; at += churnIntervalMs) {
    world.clock.scheduleAt(at, () => {
      const ready = world.listNodes().filter((candidate) => candidate.phase === "Ready");
      const flipCount = Math.max(1, Math.floor(ready.length * churnRatio));
      for (let i = 0; i < flipCount; i += 1) {
        const node = rng.pick(ready);
        const flipIn = node.labels.role === "worker";
        if (flipIn) node.patchLabels({ role: "other" });
        else node.patchLabels({ role: "worker" });
        events.push({ atMs: world.nowMs(), type: "label-flip", node: node.name, matches: !flipIn });
      }
    });
  }

  // Drain matched nodes periodically.
  for (let at = drainEveryMs; at < durationMs; at += drainEveryMs) {
    world.clock.scheduleAt(at, () => {
      const candidates = world
        .listNodes()
        .filter((candidate) => candidate.phase === "Ready" && candidate.labels.role === "worker");
      const node = candidates.length ? rng.pick(candidates) : null;
      if (node) {
        node.drain();
        events.push({ atMs: world.nowMs(), type: "drain", node: node.name });
        // Re-join a replacement node shortly after.
        world.clock.schedule(800, () => {
          node.terminate();
        });
      }
    });
  }

  // New nodes join and match the selector.
  for (let at = joinEveryMs; at < durationMs; at += joinEveryMs) {
    world.clock.scheduleAt(at, () => {
      const name = `node-new-${nextNodeId++}`;
      const node = new Node(name, { role: "worker", zone: `z${rng.int(1, 3)}`, id: name });
      world.addNode(node);
      events.push({ atMs: world.nowMs(), type: "join", node: name });
    });
  }

  // Extra rollout revisions mid-churn.
  world.clock.scheduleAt(Math.floor(durationMs * 0.45), () => {
    ds.rollout("app:v3");
    events.push({ atMs: world.nowMs(), type: "rollout", generation: ds.generation });
  });
  world.clock.scheduleAt(Math.floor(durationMs * 0.75), () => {
    ds.rollout("app:v4");
    events.push({ atMs: world.nowMs(), type: "rollout", generation: ds.generation });
  });

  // Controller failovers: new fence epoch must invalidate stale replicas.
  for (const at of failoverAtMs) {
    world.clock.scheduleAt(at, () => {
      const epoch = world.controller.failover(ds.name);
      events.push({ atMs: world.nowMs(), type: "failover", epoch });
    });
  }

  return { durationMs, events };
}

/**
 * Explicit reproduction of the three reported bugs:
 *  1. old-generation pod on a node that lost selector match tries to register;
 *  2. two controllers create replicas for one new node;
 *  3. an old pod's teardown attempts to delete the new pod's network state.
 */
export function scheduleRaceReproduction(world) {
  const ds = world.listDaemonSets()[0];
  const node = world.listNodes()[0];
  const log = [];

  world.clock.scheduleAt(1_000, () => {
    ds.rollout("app:v2");
    // Node label changes immediately: the in-flight old pod is now stale.
    node.patchLabels({ role: "other" });
    log.push({ atMs: world.nowMs(), type: "label-flip-out", node: node.name });
  });

  world.clock.scheduleAt(1_500, () => {
    // A stale controller (epoch behind the leader) creates a duplicate.
    const leaderEpoch = world.controller.leaderEpoch(ds.name);
    const stale = world.simulateDuplicateControllerCreate(ds.name, node.name, leaderEpoch - 1);
    log.push({ atMs: world.nowMs(), type: "duplicate-create", pod: stale?.uid ?? null });
  });

  world.clock.scheduleAt(2_500, () => {
    node.patchLabels({ role: "worker" });
    log.push({ atMs: world.nowMs(), type: "label-flip-in", node: node.name });
  });

  return { durationMs: 8_000, log };
}

/** Long soak to prove bounded memory under sustained churn. */
export function scheduleSoak(world, { seed = 7, durationMs = 120_000 } = {}) {
  const chaos = scheduleChaos(world, {
    seed,
    durationMs,
    rolloutAtMs: 1_000,
    churnIntervalMs: 750,
    joinEveryMs: 2_000,
    drainEveryMs: 3_000,
    failoverAtMs: [10_000, 40_000, 70_000, 100_000],
  });
  return chaos;
}

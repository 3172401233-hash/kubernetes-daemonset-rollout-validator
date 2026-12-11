import { test } from "node:test";
import assert from "node:assert/strict";
import { World } from "../src/sim/world.js";
import { DaemonSetController } from "../src/core/controller.js";
import { InvariantMonitor } from "../src/sim/invariants.js";
import { buildBaseCluster } from "../src/sim/workload.js";
import { LIMITS } from "../src/core/config.js";
import { PodPhase } from "../src/core/models.js";

function build() {
  const world = new World();
  const controller = new DaemonSetController(world);
  world.setController(controller);
  buildBaseCluster(world, { nodeCount: 12, seed: 3 });
  const monitor = new InvariantMonitor(world);
  return { world, controller, monitor };
}

test("rollout handoff never leaves two Ready pods and never drops coverage", () => {
  const { world, monitor } = build();
  for (let i = 0; i < 30; i += 1) world.advance(LIMITS.tickMs);

  world.getDaemonSet("ds").rollout("app:v2");
  let minReady = Infinity;
  for (let i = 0; i < 200; i += 1) {
    world.advance(LIMITS.tickMs);
    monitor.checkAll();
    let ready = 0;
    for (const node of world.listNodes()) {
      if (world.registry.readyPodFor("ds", node.name)) ready += 1;
    }
    minReady = Math.min(minReady, ready);
  }

  assert.equal(monitor.violations.length, 0);
  // Every matched node keeps a Ready pod at every sampled tick.
  assert.equal(minReady, 12);
});

test("duplicate controller pod is fenced and cannot become Ready", async () => {
  const { world, controller, monitor } = build();
  for (let i = 0; i < 30; i += 1) world.advance(LIMITS.tickMs);

  const leaderEpoch = controller.leaderEpoch("ds");
  const stale = world.simulateDuplicateControllerCreate("ds", "node-0", leaderEpoch - 1);
  for (let i = 0; i < 20; i += 1) {
    world.advance(LIMITS.tickMs);
    monitor.checkAll();
  }

  const live = world.registry.getPod(stale.uid);
  assert.equal(live.phase, PodPhase.FAILED);
  assert.equal(live.rejectedReason, "stale-controller-epoch");
  assert.equal(monitor.violations.length, 0);
  // The legitimate Ready pod on node-0 still serves.
  assert.ok(world.registry.readyPodFor("ds", "node-0"));
});

test("a node that loses selector match has its pod fenced out", () => {
  const { world, monitor } = build();
  for (let i = 0; i < 30; i += 1) world.advance(LIMITS.tickMs);
  const node = world.getNode("node-1");
  const before = world.registry.readyPodFor("ds", "node-1");
  assert.ok(before);

  node.patchLabels({ role: "other" });
  for (let i = 0; i < 20; i += 1) {
    world.advance(LIMITS.tickMs);
    monitor.checkAll();
  }

  assert.equal(world.registry.readyPodFor("ds", "node-1"), null);
  assert.equal(monitor.violations.length, 0);
});

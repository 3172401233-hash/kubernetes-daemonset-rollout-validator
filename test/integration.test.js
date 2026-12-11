import { test } from "node:test";
import assert from "node:assert/strict";
import {
  runBaseline,
  runChaos,
  runFullValidation,
  runRaceReproduction,
  runSoak,
} from "../src/sim/runner.js";
import { SLO } from "../src/sim/metrics.js";
import { World } from "../src/sim/world.js";
import { DaemonSetController } from "../src/core/controller.js";
import { InvariantMonitor } from "../src/sim/invariants.js";
import { buildBaseCluster } from "../src/sim/workload.js";
import { LIMITS } from "../src/core/config.js";

test("race reproduction: stale registrations and side effects are fenced", () => {
  const result = runRaceReproduction({ nodeCount: 20, seed: 5 });
  assert.equal(result.violations.length, 0);
  assert.ok(result.rejectedRegistrations >= 1, "duplicate controller registration must be rejected");
  assert.ok(result.guardRejections.total >= 1);
  assert.equal(result.finalCoverage.ratio, 1);
});

test("chaos run satisfies every rollout SLO with zero invariant violations", () => {
  const chaos = runChaos({ nodeCount: 60, seed: 42 });
  const baseline = runBaseline({ nodeCount: 60, seed: 1 });

  assert.equal(chaos.monitorViolations.length, 0);
  assert.ok(
    chaos.settleConvergenceMs !== null && chaos.settleConvergenceMs <= SLO.convergenceMs,
    `convergence ${chaos.settleConvergenceMs}`,
  );
  assert.ok(chaos.minCoverage >= SLO.minCoverageRatio, `coverage ${chaos.minCoverage}`);
  assert.ok(chaos.maxGapMs <= SLO.convergenceMs, `gap ${chaos.maxGapMs}`);
  assert.ok(
    chaos.throughput >= baseline.throughput * SLO.throughputRatio,
    `throughput ${chaos.throughput} vs ${baseline.throughput}`,
  );
  const p99Increase = (chaos.latency.p99 - baseline.latency.p99) / baseline.latency.p99;
  assert.ok(p99Increase <= SLO.p99IncreaseRatio, `p99 increase ${p99Increase}`);
});

test("soak run keeps every bounded collection under its ceiling", () => {
  const soak = runSoak({ nodeCount: 40, seed: 7, durationMs: 30_000 });
  assert.equal(soak.violations.length, 0);
  assert.equal(soak.overLimit.length, 0);
  for (const [name, value] of Object.entries(soak.memoryPeak)) {
    assert.ok(value.peak <= value.capacity, `${name} ${value.peak} > ${value.capacity}`);
  }
  assert.equal(soak.finalCoverage.ratio, 1);
});

test("unaffected nodes keep a Ready pod throughout the run", () => {
  const world = new World();
  const controller = new DaemonSetController(world);
  world.setController(controller);
  buildBaseCluster(world, { nodeCount: 30, seed: 11 });
  const monitor = new InvariantMonitor(world);

  // Reach steady state.
  for (let i = 0; i < 30; i += 1) world.advance(LIMITS.tickMs);

  const untouchedNode = "node-29";
  const dsName = "ds";
  let everUncovered = false;

  // Only churn the first five nodes; node-29 never changes labels or phase.
  const ds = world.getDaemonSet(dsName);
  ds.rollout("app:v2");
  for (let tick = 0; tick < 200; tick += 1) {
    if (tick % 20 === 0) {
      const target = world.getNode(`node-${tick % 5}`);
      target.patchLabels({ role: target.labels.role === "worker" ? "other" : "worker" });
    }
    world.advance(LIMITS.tickMs);
    monitor.checkAll();
    if (!world.registry.readyPodFor(dsName, untouchedNode)) everUncovered = true;
  }

  assert.equal(everUncovered, false);
  assert.equal(monitor.violations.length, 0);
});

test("full validation report passes end to end", () => {
  const report = runFullValidation({ nodeCount: 60, seed: 42 });
  assert.equal(report.allPass, true);
  assert.equal(report.chaos.monitorViolations.length, 0);
  assert.equal(report.race.violations.length, 0);
  assert.equal(report.soak.violations.length, 0);
});

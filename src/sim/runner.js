import { World } from "./world.js";
import { DaemonSetController } from "../core/controller.js";
import { InvariantMonitor } from "./invariants.js";
import {
  buildBaseCluster,
  scheduleBaseline,
  scheduleChaos,
  scheduleSoak,
  scheduleRaceReproduction,
} from "./workload.js";
import {
  buildReport,
  convergenceMs,
  latencySummary,
  maxCoverageGapMs,
  minCoverage,
  throughput,
} from "./metrics.js";
import { LIMITS } from "../core/config.js";

function freshWorld(nodeCount, seed) {
  const world = new World();
  const controller = new DaemonSetController(world, { limits: LIMITS });
  world.setController(controller);
  buildBaseCluster(world, { nodeCount, seed });
  return { world, controller };
}

/** Drive the clock in fixed steps so newly scheduled timers keep firing. */
function stepRun(world, totalMs, stepMs = 500) {
  let remaining = totalMs;
  while (remaining > 0) {
    const chunk = Math.min(stepMs, remaining);
    world.advance(chunk);
    remaining -= chunk;
  }
}

function attachMonitor(world) {
  const monitor = new InvariantMonitor(world);
  world.clock.schedule(LIMITS.tickMs, function check() {
    monitor.checkAll();
    world.clock.schedule(LIMITS.tickMs, check);
  });
  return monitor;
}

function summarize(world, dsName, startMs) {
  const trace = world.coverageSamples.filter(
    (sample) => sample.dsName === dsName && sample.atMs >= startMs,
  );
  const convergence = convergenceMs(trace, dsName, startMs);
  const latencies = world.latencyRecords
    .filter((record) => record.readyAtMs >= startMs)
    .map((record) => record.latencyMs);
  const latency = latencySummary(latencies);
  const durationSec = Math.max(0.001, (world.nowMs() - startMs) / 1000);
  return {
    convergenceMs: convergence,
    minCoverage: minCoverage(trace),
    maxGapMs: maxCoverageGapMs(trace, dsName, startMs),
    latency,
    throughput: throughput(latencies.length, durationSec),
    finalCoverage: world.coverage(dsName),
  };
}

export function runBaseline({ nodeCount = 60, seed = 1 } = {}) {
  const { world } = freshWorld(nodeCount, seed);
  attachMonitor(world);
  const prewarmMs = 2_000;
  stepRun(world, prewarmMs);
  const measureStart = world.nowMs();
  const rolloutDelayMs = 500;
  const config = scheduleBaseline(world, {
    durationMs: 18_000,
    anchorMs: measureStart + rolloutDelayMs,
  });
  world.coverageSamples.length = 0;
  stepRun(world, rolloutDelayMs + config.durationMs);
  return summarize(world, world.listDaemonSets()[0].name, measureStart);
}

export function runChaos({ nodeCount = 60, seed = 42, durationMs = 30_000 } = {}) {
  const { world, controller } = freshWorld(nodeCount, seed);
  const monitor = attachMonitor(world);

  // Let the initial rollout to v1 reach steady state before churn starts.
  stepRun(world, 2_000);
  const churnStart = world.nowMs();
  const config = scheduleChaos(world, { seed, durationMs, rolloutAtMs: churnStart });
  stepRun(world, config.durationMs);

  // Settle window: stop injecting events and measure final convergence.
  const settleStart = world.nowMs();
  stepRun(world, 12_000);

  const summary = summarize(world, world.listDaemonSets()[0].name, churnStart);
  summary.settleConvergenceMs = convergenceMs(world.coverageSamples, world.listDaemonSets()[0].name, settleStart);
  summary.monitorViolations = monitor.violations;
  summary.fenceRejections = {
    total: world.guard.rejections,
    byReason: Object.fromEntries(world.guard.rejectionReasons),
  };
  summary.queueRejections = controller.queueRejections;
  summary.events = config.events.length;
  summary.memoryPeak = memoryPeak(world);
  return summary;
}

export function runRaceReproduction({ nodeCount = 20, seed = 5 } = {}) {
  const { world } = freshWorld(nodeCount, seed);
  const monitor = attachMonitor(world);
  stepRun(world, 2_000);
  const config = scheduleRaceReproduction(world);
  stepRun(world, config.durationMs);
  return {
    log: config.log,
    violations: monitor.violations,
    rejectedRegistrations: world.rejectedRegistrations,
    rejectedSideEffects: world.rejectedSideEffects,
    guardRejections: {
      total: world.guard.rejections,
      byReason: Object.fromEntries(world.guard.rejectionReasons),
    },
    finalCoverage: world.coverage(world.listDaemonSets()[0].name),
  };
}

export function runSoak({ nodeCount = 60, seed = 7, durationMs = 120_000 } = {}) {
  const { world, controller } = freshWorld(nodeCount, seed);
  const monitor = attachMonitor(world);
  stepRun(world, 2_000);
  const config = scheduleSoak(world, { seed, durationMs });
  stepRun(world, config.durationMs);
  stepRun(world, 12_000);

  const peak = memoryPeak(world);
  const overLimit = Object.entries(peak).filter(([, value]) => value.peak > value.capacity);
  return {
    durationMs: world.nowMs(),
    memoryPeak: peak,
    overLimit,
    violations: monitor.violations,
    finalCoverage: world.coverage(world.listDaemonSets()[0].name),
    guardRejections: world.guard.rejections,
  };
}

function memoryPeak(world) {
  return Object.fromEntries(world.memoryPeak);
}

export function runFullValidation(options = {}) {
  const baseline = runBaseline(options);
  const chaos = runChaos(options);
  const report = buildReport({
    baseline,
    chaos,
    name: "daemonset-rollout-under-node-churn",
  });
  report.race = runRaceReproduction(options);
  report.soak = runSoak(options);
  return report;
}

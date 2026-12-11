/**
 * SLO metric computation over collected simulation traces.
 */

export function percentile(sortedValues, p) {
  if (sortedValues.length === 0) return 0;
  const index = Math.min(sortedValues.length - 1, Math.ceil((p / 100) * sortedValues.length) - 1);
  return sortedValues[index];
}

export function latencySummary(latenciesMs) {
  const sorted = [...latenciesMs].sort((a, b) => a - b);
  return {
    count: sorted.length,
    p50: percentile(sorted, 50),
    p90: percentile(sorted, 90),
    p99: percentile(sorted, 99),
    max: sorted[sorted.length - 1] ?? 0,
    mean: sorted.length ? sorted.reduce((a, b) => a + b, 0) / sorted.length : 0,
  };
}

export function minCoverage(coverageSamples) {
  if (coverageSamples.length === 0) return 1;
  return Math.min(...coverageSamples.map((sample) => sample.ratio));
}

/**
 * Convergence time: wall-clock from `startMs` until the first tick at which
 * every eligible matched node has a Ready pod, and it stays covered for the
 * rest of the trace. Returns null if it never converges.
 */
export function convergenceMs(coverageSamples, dsName, startMs) {
    const trace = coverageSamples
      .filter((sample) => sample.dsName === dsName && sample.atMs >= startMs)
      .sort((a, b) => a.atMs - b.atMs);
    for (let i = 0; i < trace.length; i += 1) {
      if (trace[i].ratio < 1) continue;
      let stable = true;
      for (let j = i; j < trace.length; j += 1) {
        if (trace[j].ratio < 1) {
          stable = false;
          break;
        }
      }
      if (stable) return trace[i].atMs - startMs;
    }
    return null;
  }

/**
 * Longest continuous gap (ms) during which any eligible matched node lacked
 * a Ready pod. Sampling resolution is the controller tick.
 */
export function maxCoverageGapMs(coverageSamples, dsName, startMs = 0) {
  const trace = coverageSamples
    .filter((sample) => sample.dsName === dsName && sample.atMs >= startMs)
    .sort((a, b) => a.atMs - b.atMs);
  let worst = 0;
  let gapStart = null;
  let previousAt = startMs;
  for (const sample of trace) {
    if (sample.ratio < 1) {
      if (gapStart === null) gapStart = previousAt;
      worst = Math.max(worst, sample.atMs - gapStart + 100);
    } else {
      gapStart = null;
    }
    previousAt = sample.atMs;
  }
  return worst;
}

export function throughput(readyCount, durationSec) {
  if (durationSec <= 0) return 0;
  return readyCount / durationSec;
}

export function relativeIncrease(baseline, candidate) {
  if (baseline === 0) return candidate === 0 ? 0 : Number.POSITIVE_INFINITY;
  return (candidate - baseline) / baseline;
}

export const SLO = Object.freeze({
  convergenceMs: 10_000,
  minCoverageRatio: 0.9,
  throughputRatio: 0.8,
  p99IncreaseRatio: 0.15,
});

export function buildReport({ baseline, chaos, name }) {
  const checks = [
    {
      name: "post-churn convergence <= 10s",
      pass: chaos.settleConvergenceMs !== null && chaos.settleConvergenceMs <= SLO.convergenceMs,
      observed: chaos.settleConvergenceMs === null ? "never" : `${chaos.settleConvergenceMs}ms`,
      target: `<= ${SLO.convergenceMs}ms`,
    },
    {
      name: "coverage dip <= 10%",
      pass: chaos.minCoverage >= SLO.minCoverageRatio,
      observed: chaos.minCoverage.toFixed(4),
      target: `>= ${SLO.minCoverageRatio}`,
    },
    {
      name: "throughput >= 80% baseline",
      pass: chaos.throughput >= baseline.throughput * SLO.throughputRatio,
      observed: chaos.throughput.toFixed(3),
      target: `>= ${(baseline.throughput * SLO.throughputRatio).toFixed(3)}`,
    },
    {
      name: "p99 latency increase <= 15%",
      pass: relativeIncrease(baseline.latency.p99, chaos.latency.p99) <= SLO.p99IncreaseRatio,
      observed: `${(relativeIncrease(baseline.latency.p99, chaos.latency.p99) * 100).toFixed(2)}%`,
      target: `<= ${SLO.p99IncreaseRatio * 100}%`,
    },
    {
      name: "max coverage gap <= 10s",
      pass: chaos.maxGapMs <= SLO.convergenceMs,
      observed: `${chaos.maxGapMs}ms`,
      target: `<= ${SLO.convergenceMs}ms`,
    },
  ];
  return {
    name,
    allPass: checks.every((check) => check.pass),
    checks,
    baseline,
    chaos,
  };
}

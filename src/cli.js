#!/usr/bin/env node
import {
  runBaseline,
  runChaos,
  runFullValidation,
  runRaceReproduction,
  runSoak,
} from "./sim/runner.js";

function formatRow(check) {
  const status = check.pass ? "PASS" : "FAIL";
  return `  [${status}] ${check.name.padEnd(28)} observed=${String(check.observed).padStart(12)}  target=${check.target}`;
}

function printReport(report) {
  console.log(`\nDaemonSet rollout validation: ${report.name}`);
  console.log("=".repeat(72));
  for (const check of report.checks) console.log(formatRow(check));

  console.log("\nBaseline:");
  console.log(`  p99 scheduling latency: ${report.baseline.latency.p99}ms`);
  console.log(`  throughput:             ${report.baseline.throughput.toFixed(3)} pods/s`);
  console.log("\nChaos:");
  console.log(`  p99 scheduling latency: ${report.chaos.latency.p99}ms`);
  console.log(`  throughput:             ${report.chaos.throughput.toFixed(3)} pods/s`);
  console.log(`  min coverage:           ${report.chaos.minCoverage.toFixed(4)}`);
  console.log(`  settle convergence:     ${report.chaos.settleConvergenceMs}ms`);
  console.log(`  fence rejections:       ${report.chaos.fenceRejections.total} (${JSON.stringify(report.chaos.fenceRejections.byReason)})`);
  console.log(`  invariant violations:   ${report.chaos.monitorViolations.length}`);

  console.log("\nRace reproduction:");
  console.log(`  rejected registrations: ${report.race.rejectedRegistrations}`);
  console.log(`  rejected side effects:  ${report.race.rejectedSideEffects}`);
  console.log(`  invariant violations:   ${report.race.violations.length}`);

  console.log("\nSoak memory ceilings (peak / capacity):");
  for (const [name, value] of Object.entries(report.soak.memoryPeak)) {
    const ok = value.peak <= value.capacity ? "OK" : "OVERFLOW";
    console.log(`  [${ok}] ${name.padEnd(16)} ${String(value.peak).padStart(6)} / ${value.capacity}`);
  }
  console.log(`  soak invariant violations: ${report.soak.violations.length}`);

  const hardFail =
    !report.allPass ||
    report.chaos.monitorViolations.length > 0 ||
    report.race.violations.length > 0 ||
    report.soak.violations.length > 0 ||
    report.soak.overLimit.length > 0;
  console.log("\n" + (hardFail ? "RESULT: FAIL" : "RESULT: PASS"));
  process.exitCode = hardFail ? 1 : 0;
}

async function main() {
  const command = process.argv[2] ?? "validate";
  switch (command) {
    case "validate":
      printReport(runFullValidation());
      break;
    case "baseline":
      console.log(JSON.stringify(runBaseline(), null, 2));
      break;
    case "chaos":
      console.log(JSON.stringify(runChaos(), null, 2));
      break;
    case "race":
      console.log(JSON.stringify(runRaceReproduction(), null, 2));
      break;
    case "soak":
      console.log(JSON.stringify(runSoak(), null, 2));
      break;
    default:
      console.error(`Unknown command: ${command}`);
      console.error("Usage: ds-rollout-validator [validate|baseline|chaos|race|soak]");
      process.exitCode = 2;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});

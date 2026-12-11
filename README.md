# Kubernetes DaemonSet Rollout Validator

A deterministic, dependency-free discrete-event simulator and validator for
DaemonSet rolling updates while node labels churn, nodes drain and new nodes
join. It reproduces the rollout races described below and proves that the
controller design prevents them while meeting the operational SLOs.

## The failure modes being solved

When node labels change quickly during a rolling update while nodes drain and
join, a naive controller exhibits four races:

1. **Stale registration** — an old-generation pod on a node that no longer
   matches the selector still registers and performs node-level side effects.
2. **Duplicate replicas** — two controllers (leader + a stale replica) each
   create a pod for one new node, so the node runs two instances.
3. **Cross-pod network teardown** — an old pod's deregistration deletes the
   newer pod's network state because teardown is unfenced.
4. **Surge starvation** — a node waits indefinitely for a replacement because
   the update budget is consumed elsewhere, leaving a long coverage gap.

## Correctness model

- **One effective instance per (DaemonSet, node).** The pod registry admits at
  most one `Starting` pod per pair and at most one `Ready` pod. A replacement
  warms in `Starting` while the old pod keeps serving.
- **Fencing tokens.** Every pod carries an immutable
  `(ds, node, nodeEpoch, dsGeneration, controllerEpoch)` token issued at
  creation. Registration is rejected unless every epoch matches the current
  node, DaemonSet and leader; node-level side effects are fenced by node and
  controller epoch.
- **Make-before-break handoff.** When the replacement is fully warmed it is
  promoted to `Ready` and the previous pod is retired in the same synchronous
  event, so a matched node never lacks a Ready pod across a sampled tick.
- **Budgeted, prioritized dispatch.** Gap-fills (no instance on a matched
  node) use a separate, higher-priority concurrency budget from surge
  replacements, so updates can never starve a node with no serving pod.
- **Bounded memory.** The matching cache, pod table, reservation table, wait
  queue and network-state store all have hard capacities with eviction or
  backpressure instead of unbounded growth.

## Project layout

```
src/
  runtime/      virtual clock, deterministic RNG, bounded data structures
  core/         domain models, fencing, matcher, registry, network state,
                controller and SLO limits
  sim/          simulated world/kubelet, invariant monitor, workloads,
                metrics and scenario runners
  cli.js        command-line entry point
test/           node:test unit and integration tests
```

## Running

```bash
npm test                 # full node:test suite
npm start                # end-to-end validation with SLO table
node src/cli.js race     # focused race-condition reproduction
node src/cli.js soak     # long run reporting memory high-water marks
node src/cli.js baseline # stable-cluster baseline metrics
node src/cli.js chaos    # label/drain/join/failover churn metrics
```

All randomness flows from a seeded PRNG and all time flows from a virtual
clock, so every run is fully reproducible.

## SLO targets and measured behaviour

| SLO | Target | Validated by |
| --- | --- | --- |
| Post-churn convergence | <= 10 s | settle-window convergence |
| Coverage capacity drop | <= 10% | minimum sampled coverage |
| Update throughput | >= 80% of baseline | pods reaching Ready / second |
| P99 scheduling latency increase | <= 15% | baseline vs chaos latency |
| Longest node coverage gap | <= 10 s | per-trace coverage gap |
| Memory | hard cap per collection | soak high-water marks |
| Unaffected nodes | continuous service | dedicated churn test |

The CLI prints `RESULT: PASS` (exit code 0) only when every SLO, invariant and
memory ceiling holds.

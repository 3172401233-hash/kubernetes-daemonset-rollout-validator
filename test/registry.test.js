import { test } from "node:test";
import assert from "node:assert/strict";
import { PodRegistry } from "../src/core/pod-registry.js";
import { Pod, PodPhase } from "../src/core/models.js";
import { FenceToken } from "../src/core/fencing.js";

function makePod(uidSuffix, generation, phase) {
  const pod = new Pod({
    nodeName: "n1",
    dsName: "ds",
    generation,
    image: `app:v${generation}`,
    controllerEpoch: 1,
    fenceToken: new FenceToken("ds", "n1", 1, generation, 1),
  });
  pod.uid = `pod-${uidSuffix}`;
  pod.phase = phase;
  return pod;
}

test("at most one Starting pod is admitted per pair", () => {
  const registry = new PodRegistry();
  const first = makePod("a", 2, PodPhase.PENDING);
  const second = makePod("b", 2, PodPhase.PENDING);
  registry.admit(first);
  registry.admit(second);
  assert.equal(registry.beginStarting(first), true);
  assert.equal(registry.beginStarting(second), false);
});

test("make-before-break: old Ready stays while replacement warms", () => {
  const registry = new PodRegistry();
  const oldPod = makePod("old", 1, PodPhase.READY);
  const newPod = makePod("new", 2, PodPhase.PENDING);
  registry.admit(oldPod);
  registry.admit(newPod);
  assert.equal(registry.beginStarting(newPod), true);
  assert.equal(oldPod.phase, PodPhase.READY);
  assert.equal(newPod.phase, PodPhase.STARTING);
  // At promotion the previous Ready pod is reported for retirement.
  const previous = registry.otherReadyPod(newPod);
  assert.equal(previous?.uid, "pod-old");
  registry.markReady(newPod);
  assert.equal(newPod.phase, PodPhase.READY);
});

test("reservations are bounded and released on teardown", () => {
  const registry = new PodRegistry({ podCapacity: 4, reservationCapacity: 2 });
  assert.ok(registry.reserve("ds", "n1", { generation: 1 }));
  assert.ok(registry.reserve("ds", "n2", { generation: 1 }));
  assert.equal(registry.reserve("ds", "n3", { generation: 1 }), null);
  registry.releaseReservation("ds", "n1");
  assert.ok(registry.reserve("ds", "n3", { generation: 1 }));
});

test("pod table applies backpressure instead of growing unbounded", () => {
  const registry = new PodRegistry({ podCapacity: 1, reservationCapacity: 4 });
  assert.equal(registry.admit(makePod("a", 1, PodPhase.PENDING)), true);
  assert.equal(registry.admit(makePod("b", 1, PodPhase.PENDING)), false);
  assert.ok(registry.backpressureEvents > 0);
});

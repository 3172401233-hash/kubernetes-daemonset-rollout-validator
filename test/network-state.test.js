import { test } from "node:test";
import assert from "node:assert/strict";
import { FenceGuard, FenceToken, Reject } from "../src/core/fencing.js";
import { NetworkStateStore } from "../src/core/network-state.js";
import { Node } from "../src/core/models.js";

test("stale pod cannot delete a newer pod network state", () => {
  const guard = new FenceGuard();
  const store = new NetworkStateStore(guard);
  const node = new Node("n1", { role: "worker" });

  const oldToken = new FenceToken("ds", "n1", node.epoch, 1, 1);
  store.put(node, oldToken, { podUid: "old" }, 1);

  // Node label change bumps the epoch; a new pod writes fresh state.
  node.patchLabels({ role: "worker" });
  const newToken = new FenceToken("ds", "n1", node.epoch, 2, 1);
  store.put(node, newToken, { podUid: "new" }, 1);
  assert.equal(store.get("n1").payload.podUid, "new");

  // The old pod's fenced teardown is rejected and leaves the new state intact.
  assert.throws(
    () => store.delete(node, oldToken, 1),
    (error) => error instanceof Reject && error.reason === "stale-node-epoch",
  );
  assert.equal(store.get("n1").payload.podUid, "new");
});

test("owner can delete its own state; non-owner delete is a safe no-op", () => {
  const guard = new FenceGuard();
  const store = new NetworkStateStore(guard);
  const node = new Node("n2");
  const tokenA = new FenceToken("ds", "n2", node.epoch, 1, 1);
  const tokenB = new FenceToken("ds", "n2", node.epoch, 2, 1);
  store.put(node, tokenA, { podUid: "a" }, 1);
  store.put(node, tokenB, { podUid: "b" }, 1);
  assert.equal(store.delete(node, tokenA, 1), false);
  assert.equal(store.get("n2").payload.podUid, "b");
  assert.equal(store.delete(node, tokenB, 1), true);
  assert.equal(store.get("n2"), undefined);
});

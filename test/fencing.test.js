import { test } from "node:test";
import assert from "node:assert/strict";
import { FenceGuard, FenceToken, Reject } from "../src/core/fencing.js";
import { NodeMatcher } from "../src/core/matcher.js";
import { DaemonSet, Node } from "../src/core/models.js";

function setup() {
  const node = new Node("n1", { role: "worker" });
  const ds = new DaemonSet("ds", { selector: { role: "worker" } });
  const token = new FenceToken(ds.name, node.name, node.epoch, ds.generation, 1);
  return { node, ds, token };
}

test("current token passes registration and side-effect checks", () => {
  const guard = new FenceGuard();
  const { node, ds, token } = setup();
  assert.doesNotThrow(() => guard.checkRegistration(token, node, ds, 1));
  assert.doesNotThrow(() => guard.checkSideEffect(token, node, 1));
});

test("stale node epoch is rejected after a label change", () => {
  const guard = new FenceGuard();
  const { node, ds, token } = setup();
  node.patchLabels({ role: "other" });
  assert.throws(
    () => guard.checkRegistration(token, node, ds, 1),
    (error) => error instanceof Reject && error.reason === "stale-node-epoch",
  );
  assert.throws(
    () => guard.checkSideEffect(token, node, 1),
    (error) => error instanceof Reject && error.reason === "stale-node-epoch",
  );
});

test("old DS generation cannot register after a rollout", () => {
  const guard = new FenceGuard();
  const { node, ds, token } = setup();
  ds.rollout("app:v2");
  assert.throws(
    () => guard.checkRegistration(token, node, ds, 1),
    (error) => error.reason === "stale-ds-generation",
  );
});

test("stale controller epoch is rejected after failover", () => {
  const guard = new FenceGuard();
  const { node, ds, token } = setup();
  assert.throws(
    () => guard.checkRegistration(token, node, ds, 2),
    (error) => error.reason === "stale-controller-epoch",
  );
});

test("NodeMatcher cache is version keyed and never serves stale matches", () => {
  const matcher = new NodeMatcher(8);
  const node = new Node("n1", { role: "worker" });
  const ds = new DaemonSet("ds", { selector: { role: "worker" } });
  assert.equal(matcher.matches(ds, node), true);
  node.patchLabels({ role: "other" });
  assert.equal(matcher.matches(ds, node), false);
  ds.updateSelector({ role: "other" });
  assert.equal(matcher.matches(ds, node), true);
  assert.ok(matcher.cache.size <= 8);
});

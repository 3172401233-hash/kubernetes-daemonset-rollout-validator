import { test } from "node:test";
import assert from "node:assert/strict";
import { BoundedTable, BoundedWaitQueue, LruCache } from "../src/runtime/structures.js";
import { Clock } from "../src/runtime/clock.js";
import { Rng } from "../src/runtime/rng.js";

test("LruCache enforces capacity and evicts oldest", () => {
  const cache = new LruCache(2);
  cache.set("a", 1);
  cache.set("b", 2);
  cache.get("a");
  cache.set("c", 3);
  assert.equal(cache.has("b"), false);
  assert.equal(cache.has("a"), true);
  assert.equal(cache.size, 2);
});

test("BoundedTable refuses inserts beyond capacity", () => {
  const table = new BoundedTable(1);
  assert.equal(table.set("a", 1), true);
  assert.equal(table.set("b", 2), false);
  assert.equal(table.full, true);
  assert.equal(table.get("b"), undefined);
});

test("BoundedWaitQueue is FIFO, deduped, priority ordered and capped", () => {
  const queue = new BoundedWaitQueue(3);
  assert.equal(queue.enqueue("x", true), true);
  assert.equal(queue.enqueue("y", false), true);
  assert.equal(queue.enqueue("x", true), true);
  assert.equal(queue.size, 2);
  assert.deepEqual(queue.orderedSnapshot(), ["x", "y"]);
  assert.equal(queue.enqueue("z"), true);
  assert.equal(queue.enqueue("w"), false);
  assert.equal(queue.dequeue(), "x");
  assert.equal(queue.has("x"), false);
});

test("Clock fires timers in virtual time order", () => {
  const clock = new Clock();
  const order = [];
  clock.schedule(30, () => order.push("c"));
  clock.schedule(10, () => order.push("a"));
  clock.schedule(20, () => order.push("b"));
  clock.advance(100);
  assert.deepEqual(order, ["a", "b", "c"]);
  assert.equal(clock.nowMs(), 100);
});

test("Clock cancellation prevents execution", () => {
  const clock = new Clock();
  let fired = 0;
  const id = clock.schedule(10, () => { fired += 1; });
  clock.schedule(20, () => { fired += 1; });
  clock.cancel(id);
  clock.advance(50);
  assert.equal(fired, 1);
});

test("Rng is deterministic for a fixed seed", () => {
  const a = new Rng(123);
  const b = new Rng(123);
  const seqA = Array.from({ length: 8 }, () => a.int(0, 1_000_000));
  const seqB = Array.from({ length: 8 }, () => b.int(0, 1_000_000));
  assert.deepEqual(seqA, seqB);
});

import { Reject } from "./fencing.js";
import { BoundedTable } from "../runtime/structures.js";

/**
 * Simulated per-node network state (CNI attachment, veth, routes).
 *
 * Every write or delete is gated by a fencing check. State is keyed per
 * node, and the owning token travels with it. A terminating pod presenting
 * an older node/controller epoch is rejected, so old-pod teardown cannot
 * remove a newer pod's network state. The table is hard-capped.
 */
export class NetworkStateStore {
  constructor(guard, { capacity = 8192 } = {}) {
    this.guard = guard;
    this.table = new BoundedTable(capacity);
    this.writeCount = 0;
    this.deleteCount = 0;
  }

  put(node, token, payload, activeControllerEpoch) {
    this.guard.checkSideEffect(token, node, activeControllerEpoch);
    const ok = this.table.set(node.name, { ownerToken: token.toString(), payload, updatedAtMs: token.issuedAtMs });
    if (!ok) throw new Reject("network-table-full", token);
    this.writeCount += 1;
  }

  delete(node, token, activeControllerEpoch) {
    this.guard.checkSideEffect(token, node, activeControllerEpoch);
    const current = this.table.get(node.name);
    if (!current) return false;
    if (current.ownerToken !== token.toString()) {
      // A non-owner (e.g. an old pod whose state was superseded) must not
      // touch the newer owner's state. This is a safe no-op, not a failure.
      return false;
    }
    this.table.delete(node.name);
    this.deleteCount += 1;
    return true;
  }

  /** Force-remove state when a node terminates (no owner remains to fence). */
  purge(nodeName) {
    const existed = this.table.delete(nodeName);
    if (existed) this.deleteCount += 1;
    return existed;
  }

  get(nodeName) {
    return this.table.get(nodeName);
  }

  get size() {
    return this.table.size;
  }

  get capacity() {
    return this.table.capacity;
  }
}

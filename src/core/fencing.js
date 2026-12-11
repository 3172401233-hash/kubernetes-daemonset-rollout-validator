/**
 * Fencing tokens and the guard that validates registration and node-level
 * side effects. Every pod is issued an immutable token at creation; any
 * request carrying a token older than the node's current fence epoch, or
 * older than the DaemonSet's current generation for a registration, is
 * rejected before it can mutate shared node state.
 */
export class FenceToken {
  constructor(dsName, nodeName, nodeEpoch, dsGeneration, controllerEpoch) {
    this.dsName = dsName;
    this.nodeName = nodeName;
    this.nodeEpoch = nodeEpoch;
    this.dsGeneration = dsGeneration;
    this.controllerEpoch = controllerEpoch;
    this.issuedAtMs = 0;
  }

  toString() {
    return `${this.dsName}/${this.nodeName}/n${this.nodeEpoch}/g${this.dsGeneration}/c${this.controllerEpoch}`;
  }
}

export class Reject extends Error {
  constructor(reason, token) {
    super(`${reason} (token=${token ? token.toString() : "none"})`);
    this.name = "FenceReject";
    this.reason = reason;
    this.token = token;
  }
}

export class FenceGuard {
  constructor() {
    this.rejections = 0;
    this.rejectionReasons = new Map();
  }

  #record(reason) {
    this.rejections += 1;
    this.rejectionReasons.set(reason, (this.rejectionReasons.get(reason) ?? 0) + 1);
  }

  /**
   * Validate pod registration. Registration additionally requires the
   * token's DS generation to be current: an old-generation pod that lost
   * selector match must never register on the node.
   */
  checkRegistration(token, node, ds, activeControllerEpoch) {
    if (!token || !(token instanceof FenceToken)) {
      this.#record("missing-token");
      throw new Reject("missing-token", token);
    }
    if (token.nodeName !== node.name || token.dsName !== ds.name) {
      this.#record("identity-mismatch");
      throw new Reject("identity-mismatch", token);
    }
    if (token.nodeEpoch !== node.epoch) {
      this.#record("stale-node-epoch");
      throw new Reject("stale-node-epoch", token);
    }
    if (token.dsGeneration !== ds.generation) {
      this.#record("stale-ds-generation");
      throw new Reject("stale-ds-generation", token);
    }
    if (token.controllerEpoch !== activeControllerEpoch) {
      this.#record("stale-controller-epoch");
      throw new Reject("stale-controller-epoch", token);
    }
    return true;
  }

  /**
   * Validate a node-level side effect (network state write/delete, CNI
   * attachment, local socket setup). Side effects from a pod that was valid
   * when created are only fenced by the node epoch and controller epoch, so
   * a terminating old pod can never delete a newer pod's node state.
   */
  checkSideEffect(token, node, activeControllerEpoch) {
    if (!token || !(token instanceof FenceToken)) {
      this.#record("missing-token");
      throw new Reject("missing-token", token);
    }
    if (token.nodeName !== node.name) {
      this.#record("identity-mismatch");
      throw new Reject("identity-mismatch", token);
    }
    if (token.nodeEpoch !== node.epoch) {
      this.#record("stale-node-epoch");
      throw new Reject("stale-node-epoch", token);
    }
    if (token.controllerEpoch !== activeControllerEpoch) {
      this.#record("stale-controller-epoch");
      throw new Reject("stale-controller-epoch", token);
    }
    return true;
  }
}

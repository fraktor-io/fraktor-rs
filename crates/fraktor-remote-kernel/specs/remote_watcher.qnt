// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_watcher {
  // Pure RemoteWatcher node-tracking, unreachability, recovery, quarantine, and
  // callback-reentrancy model (`RemoteWatcher.scala:60-61,152-288`).
  val NODES = Set(1, 2)

  var watched1: int
  var watched2: int
  var reach1: str
  var reach2: str
  var everQuar1: bool
  var everQuar2: bool
  var emitted1: int
  var emitted2: int
  var stopped: bool
  var publishing: bool
  var deferredOps: int
  var lastOp: str
  var lastNode: int
  var lastHasUid: bool
  var lastHeartbeatSent: bool
  var lastUnreachableDec: str
  var lastRecoveryDec: str
  var lastReentrancyDec: str
  var lastRemovedLast: bool
  var lastTriggeredQuarantine: bool

  pure def watchedOf(n: int, w1: int, w2: int): int = if (n == 1) w1 else w2
  pure def reachOf(n: int, r1: str, r2: str): str = if (n == 1) r1 else r2
  pure def emittedOf(n: int, e1: int, e2: int): int = if (n == 1) e1 else e2

  pure def evalReentrancyWith(isStopped: bool, isPub: bool, allowReentrant: bool, allowStopped: bool): str =
    if (isStopped and not(allowStopped)) "reject_stopped"
    else if (isPub and not(allowReentrant)) "defer"
    else "apply"

  pure def evalReentrancy(isStopped: bool, isPub: bool, allowReentrant: bool): str =
    evalReentrancyWith(isStopped, isPub, allowReentrant, false)

  action init: bool = all {
    watched1' = 0, watched2' = 0, reach1' = "reachable", reach2' = "reachable",
    everQuar1' = false, everQuar2' = false, emitted1' = 0, emitted2' = 0,
    stopped' = false, publishing' = false, deferredOps' = 0,
    lastOp' = "init", lastNode' = 0, lastHasUid' = false, lastHeartbeatSent' = false,
    lastUnreachableDec' = "none", lastRecoveryDec' = "none", lastReentrancyDec' = "none",
    lastRemovedLast' = false, lastTriggeredQuarantine' = false,
  }

  action watchGuarded(node: int, allowReentrant: bool, allowStopped: bool): bool = {
    val dec = evalReentrancyWith(stopped, publishing, allowReentrant, allowStopped)
    val nextW = if (dec == "apply") watchedOf(node, watched1, watched2) + 1 else watchedOf(node, watched1, watched2)
    all {
      node.in(NODES),
      watched1' = if (node == 1) nextW else watched1, watched2' = if (node == 2) nextW else watched2,
      reach1' = reach1, reach2' = reach2, everQuar1' = everQuar1, everQuar2' = everQuar2,
      emitted1' = emitted1, emitted2' = emitted2, stopped' = stopped, publishing' = publishing,
      deferredOps' = if (dec == "defer") deferredOps + 1 else deferredOps,
      lastOp' = "watch", lastNode' = node, lastHasUid' = false, lastHeartbeatSent' = false,
      lastUnreachableDec' = "none", lastRecoveryDec' = "none", lastReentrancyDec' = dec,
      lastRemovedLast' = false, lastTriggeredQuarantine' = false,
    }
  }

  action watchWith(node: int, allowReentrant: bool): bool = watchGuarded(node, allowReentrant, false)

  action watch(node: int): bool = watchWith(node, false)

  action unwatchWith(node: int, allowReentrant: bool): bool = {
    val dec = evalReentrancy(stopped, publishing, allowReentrant)
    val applied = dec == "apply"
    val w = watchedOf(node, watched1, watched2)
    val r = reachOf(node, reach1, reach2)
    val e = emittedOf(node, emitted1, emitted2)
    val removedLast = applied and w == 1
    val nextW = if (applied and w > 0) w - 1 else w
    val nextR = if (removedLast and r != "quarantined") "reachable" else r
    val nextE = if (removedLast and r != "quarantined") 0 else e
    all {
      node.in(NODES),
      watched1' = if (node == 1) nextW else watched1, watched2' = if (node == 2) nextW else watched2,
      reach1' = if (node == 1) nextR else reach1, reach2' = if (node == 2) nextR else reach2,
      everQuar1' = everQuar1, everQuar2' = everQuar2,
      emitted1' = if (node == 1) nextE else emitted1, emitted2' = if (node == 2) nextE else emitted2,
      stopped' = stopped, publishing' = publishing,
      deferredOps' = if (dec == "defer") deferredOps + 1 else deferredOps,
      lastOp' = "unwatch", lastNode' = node, lastHasUid' = false, lastHeartbeatSent' = false,
      lastUnreachableDec' = "none", lastRecoveryDec' = "none", lastReentrancyDec' = dec,
      lastRemovedLast' = removedLast, lastTriggeredQuarantine' = false,
    }
  }

  action unwatch(node: int): bool = unwatchWith(node, false)

  action heartbeatTickWith(node: int, allowUnwatched: bool): bool = {
    val w = watchedOf(node, watched1, watched2)
    val r = reachOf(node, reach1, reach2)
    val sent = not(stopped) and not(publishing) and (w > 0 or allowUnwatched) and r == "reachable"
    all {
      node.in(NODES), watched1' = watched1, watched2' = watched2, reach1' = reach1, reach2' = reach2,
      everQuar1' = everQuar1, everQuar2' = everQuar2, emitted1' = emitted1, emitted2' = emitted2,
      stopped' = stopped, publishing' = publishing, deferredOps' = deferredOps,
      lastOp' = "heartbeat_tick", lastNode' = node, lastHasUid' = false, lastHeartbeatSent' = sent,
      lastUnreachableDec' = "none", lastRecoveryDec' = "none", lastReentrancyDec' = "none",
      lastRemovedLast' = false, lastTriggeredQuarantine' = false,
    }
  }

  action heartbeatTick(node: int): bool = heartbeatTickWith(node, false)

  action reapUnreachableWith(node: int, hasUid: bool, allowDuplicate: bool): bool = {
    val w = watchedOf(node, watched1, watched2)
    val r = reachOf(node, reach1, reach2)
    val e = emittedOf(node, emitted1, emitted2)
    val dec =
      if (w == 0) "ignored_unwatched"
      else if (r == "reachable") "emit_address_terminated"
      else if (r == "unreachable") (if (allowDuplicate) "emit_address_terminated" else "already_unreachable")
      else "already_quarantined"
    val emits = dec == "emit_address_terminated"
    val nextR = if (emits) "unreachable" else r
    val nextE = if (emits) e + 1 else e
    all {
      node.in(NODES), not(stopped), not(publishing), watched1' = watched1, watched2' = watched2,
      reach1' = if (node == 1) nextR else reach1, reach2' = if (node == 2) nextR else reach2,
      everQuar1' = everQuar1, everQuar2' = everQuar2,
      emitted1' = if (node == 1) nextE else emitted1, emitted2' = if (node == 2) nextE else emitted2,
      stopped' = stopped, publishing' = if (emits) true else publishing, deferredOps' = deferredOps,
      lastOp' = "reap_unreachable", lastNode' = node, lastHasUid' = hasUid, lastHeartbeatSent' = false,
      lastUnreachableDec' = dec, lastRecoveryDec' = "none", lastReentrancyDec' = "none",
      lastRemovedLast' = false, lastTriggeredQuarantine' = (emits and hasUid),
    }
  }

  action reapUnreachable(node: int, hasUid: bool): bool = reapUnreachableWith(node, hasUid, false)

  action finishPublication: bool = all {
    publishing, watched1' = watched1, watched2' = watched2, reach1' = reach1, reach2' = reach2,
    everQuar1' = everQuar1, everQuar2' = everQuar2, emitted1' = emitted1, emitted2' = emitted2,
    stopped' = stopped, publishing' = false, deferredOps' = 0,
    lastOp' = "finish_publication", lastNode' = 0, lastHasUid' = false, lastHeartbeatSent' = false,
    lastUnreachableDec' = "none", lastRecoveryDec' = "none", lastReentrancyDec' = "none",
    lastRemovedLast' = false, lastTriggeredQuarantine' = false,
  }

  action quarantineNode(node: int): bool = all {
    node.in(NODES), not(stopped), watched1' = watched1, watched2' = watched2,
    reach1' = if (node == 1) "quarantined" else reach1, reach2' = if (node == 2) "quarantined" else reach2,
    everQuar1' = if (node == 1) true else everQuar1, everQuar2' = if (node == 2) true else everQuar2,
    emitted1' = emitted1, emitted2' = emitted2, stopped' = stopped, publishing' = publishing,
    deferredOps' = deferredOps, lastOp' = "quarantine", lastNode' = node, lastHasUid' = false,
    lastHeartbeatSent' = false, lastUnreachableDec' = "none", lastRecoveryDec' = "none",
    lastReentrancyDec' = "none", lastRemovedLast' = false, lastTriggeredQuarantine' = false,
  }

  action recoverReachableWith(node: int, allowQuarantined: bool): bool = {
    val r = reachOf(node, reach1, reach2)
    val e = emittedOf(node, emitted1, emitted2)
    val dec =
      if (r == "reachable") "already_reachable"
      else if (r == "unreachable") "recovered"
      else if (allowQuarantined) "recovered"
      else "blocked_by_quarantine"
    val nextR = if (dec == "recovered") "reachable" else r
    val nextE = if (dec == "recovered") 0 else e
    all {
      node.in(NODES), not(stopped), watched1' = watched1, watched2' = watched2,
      reach1' = if (node == 1) nextR else reach1, reach2' = if (node == 2) nextR else reach2,
      everQuar1' = everQuar1, everQuar2' = everQuar2,
      emitted1' = if (node == 1) nextE else emitted1, emitted2' = if (node == 2) nextE else emitted2,
      stopped' = stopped, publishing' = publishing, deferredOps' = deferredOps,
      lastOp' = "recover_reachable", lastNode' = node, lastHasUid' = false, lastHeartbeatSent' = false,
      lastUnreachableDec' = "none", lastRecoveryDec' = dec, lastReentrancyDec' = "none",
      lastRemovedLast' = false, lastTriggeredQuarantine' = false,
    }
  }

  action recoverReachable(node: int): bool = recoverReachableWith(node, false)

  action stopWatcher: bool = all {
    not(stopped), watched1' = watched1, watched2' = watched2, reach1' = reach1, reach2' = reach2,
    everQuar1' = everQuar1, everQuar2' = everQuar2, emitted1' = emitted1, emitted2' = emitted2,
    stopped' = true, publishing' = false, deferredOps' = 0,
    lastOp' = "stop", lastNode' = 0, lastHasUid' = false, lastHeartbeatSent' = false,
    lastUnreachableDec' = "none", lastRecoveryDec' = "none", lastReentrancyDec' = "none",
    lastRemovedLast' = false, lastTriggeredQuarantine' = false,
  }

  action step: bool = {
    nondet n = NODES.oneOf()
    nondet uid = Set(false, true).oneOf()
    any {
      all { watched1 < 2, watched2 < 2, watch(n) }, unwatch(n), heartbeatTick(n),
      reapUnreachable(n, uid), finishPublication, quarantineNode(n), recoverReachable(n), stopWatcher,
    }
  }

  val countsNonNegative: bool = watched1 >= 0 and watched2 >= 0 and deferredOps >= 0
  val zeroWatchedExcludedFromHeartbeats: bool =
    (lastOp == "heartbeat_tick" and lastHeartbeatSent) implies (
      watchedOf(lastNode, watched1, watched2) > 0 and reachOf(lastNode, reach1, reach2) == "reachable" and
      not(stopped) and not(publishing)
    )
  val singleAddressTerminated: bool = emitted1 <= 1 and emitted2 <= 1
  val quarantineBlocksRecovery: bool =
    (everQuar1 implies reach1 == "quarantined") and (everQuar2 implies reach2 == "quarantined")
  val publicationSerialized: bool =
    ((lastOp == "watch" or lastOp == "unwatch") and publishing) implies (lastReentrancyDec != "apply")
  val stoppedRejectsCommands: bool =
    ((lastOp == "watch" or lastOp == "unwatch") and stopped) implies (lastReentrancyDec == "reject_stopped")
  val invariant: bool = and {
    countsNonNegative, zeroWatchedExcludedFromHeartbeats, singleAddressTerminated,
    quarantineBlocksRecovery, publicationSerialized, stoppedRejectsCommands,
  }

  run zeroWatchedExcludedFromHeartbeatsTest =
    init.then(heartbeatTick(1)).expect(not(lastHeartbeatSent))
      .then(watch(1)).expect(watched1 == 1 and lastReentrancyDec == "apply")
      .then(heartbeatTick(1)).expect(lastHeartbeatSent)
      .then(unwatch(1)).expect(watched1 == 0 and lastRemovedLast)
      .then(heartbeatTick(1)).expect(not(lastHeartbeatSent))

  run singleAddressTerminatedAndQuarantineTriggerTest =
    init.then(reapUnreachable(1, true)).expect(lastUnreachableDec == "ignored_unwatched" and emitted1 == 0)
      .then(watch(1)).then(reapUnreachable(1, true))
      .expect(lastUnreachableDec == "emit_address_terminated" and lastTriggeredQuarantine and emitted1 == 1 and publishing)
      .then(finishPublication).expect(not(publishing))
      .then(reapUnreachable(1, true)).expect(lastUnreachableDec == "already_unreachable" and emitted1 == 1)

  run reReachableRecoveryBeforeQuarantineTest =
    init.then(watch(1)).then(reapUnreachable(1, false))
      .expect(lastUnreachableDec == "emit_address_terminated" and not(lastTriggeredQuarantine))
      .then(finishPublication).then(recoverReachable(1))
      .expect(lastRecoveryDec == "recovered" and reach1 == "reachable" and emitted1 == 0)
      .then(heartbeatTick(1)).expect(lastHeartbeatSent)

  run quarantineBlocksRecoveryTest =
    init.then(watch(1)).then(reapUnreachable(1, true)).then(finishPublication)
      .then(quarantineNode(1)).expect(reach1 == "quarantined")
      .then(recoverReachable(1)).expect(lastRecoveryDec == "blocked_by_quarantine" and reach1 == "quarantined")
      .then(heartbeatTick(1)).expect(not(lastHeartbeatSent))
      .then(reapUnreachable(1, true)).expect(lastUnreachableDec == "already_quarantined")

  run reentrantWatchDeferredDuringPublicationAndStopRejectsTest =
    init.then(watch(1)).then(reapUnreachable(1, false)).expect(publishing)
      .then(watch(2)).expect(lastReentrancyDec == "defer" and watched2 == 0 and deferredOps == 1)
      .then(unwatch(1)).expect(lastReentrancyDec == "defer" and watched1 == 1 and deferredOps == 2)
      .then(finishPublication).expect(not(publishing) and deferredOps == 0)
      .then(watch(2)).expect(lastReentrancyDec == "apply" and watched2 == 1)
      .then(stopWatcher).expect(stopped).then(watch(1)).expect(lastReentrancyDec == "reject_stopped")
      .then(heartbeatTick(2)).expect(not(lastHeartbeatSent))

  run bugHeartbeatUnwatchedTest = init.then(heartbeatTickWith(1, true)).expect(not(zeroWatchedExcludedFromHeartbeats))

  run bugDuplicateAddressTerminatedTest =
    init.then(watch(1)).then(reapUnreachable(1, true)).then(finishPublication)
      .then(reapUnreachableWith(1, true, true)).expect(not(singleAddressTerminated))

  run bugRecoverQuarantinedTest =
    init.then(watch(1)).then(reapUnreachable(1, true)).then(finishPublication).then(quarantineNode(1))
      .then(recoverReachableWith(1, true)).expect(not(quarantineBlocksRecovery))

  run bugWatchAppliedDuringPublicationTest =
    init.then(watch(1)).then(reapUnreachable(1, false)).then(watchWith(2, true)).expect(not(publicationSerialized))

  run bugWatchAppliedAfterStopTest =
    init.then(stopWatcher).then(watchGuarded(1, false, true)).expect(not(stoppedRejectsCommands))
}

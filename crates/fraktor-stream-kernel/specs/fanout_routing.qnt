// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of fan-out routing stages: Broadcast (including
// v2.0.0 nonEagerCancelOutputs), Balance (waitForAllDownstreams / eagerCancel),
// Partition (bounds check / eagerCancel), and WireTap (non-backpressuring tap)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:603-1084
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3918-4038
module fanout_routing {
  // opKind fixed at init: 0 = Broadcast, 1 = Balance, 2 = Partition, 3 = WireTap
  var opKind: int
  var eagerCancel: bool
  // For Broadcast: port 1 is non-eager cancel (models alsoTo(..., propagateCancellation = false))
  var port1NonEager: bool
  // For Balance: waitForAllDownstreams
  var waitForAll: bool

  // 2 output ports (0 and 1)
  var out0Open: bool
  var out1Open: bool
  var out0Pulled: bool
  var out1Pulled: bool
  var out0EverPulled: bool
  var out1EverPulled: bool

  var inPulled: bool
  // stageState: 0 = Running, 1 = Cancelled, 2 = Failed
  var stageState: int

  // Monitoring flags
  var bcastPulledEarly: bool
  var bcastMissedEagerCancel: bool
  var wireTapCancelledMain: bool

  action init: bool = all {
    nondet k = oneOf(Set(0, 1, 2, 3))
    nondet ec = oneOf(Set(false, true))
    nondet ne = oneOf(Set(false, true))
    nondet wfa = oneOf(Set(false, true))
    all {
      opKind' = k,
      eagerCancel' = ec,
      port1NonEager' = if (k == 0 and ec) ne else false,
      waitForAll' = if (k == 1) wfa else false,
      out0Open' = true,
      out1Open' = true,
      out0Pulled' = false,
      out1Pulled' = false,
      out0EverPulled' = false,
      out1EverPulled' = false,
      inPulled' = false,
      stageState' = 0,
      bcastPulledEarly' = false,
      bcastMissedEagerCancel' = false,
      wireTapCancelledMain' = false,
    }
  }

  // Graph.scala:731-735 — Broadcast output pulls; upstream pulled only when all open outputs pulled.
  action bcastPull0: bool = all {
    opKind == 0,
    stageState == 0,
    out0Open,
    not(out0Pulled),
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = true,
    out1Pulled' = out1Pulled,
    out0EverPulled' = true,
    out1EverPulled' = out1EverPulled,
    inPulled' = if (not(out1Open) or out1Pulled) true else inPulled,
    stageState' = stageState,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  action bcastPull1: bool = all {
    opKind == 0,
    stageState == 0,
    out1Open,
    not(out1Pulled),
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = out0Pulled,
    out1Pulled' = true,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = true,
    inPulled' = if (not(out0Open) or out0Pulled) true else inPulled,
    stageState' = stageState,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  // Graph.scala:701-715 — Broadcast pushes to all open outputs and resets pending pulls.
  action bcastPush: bool = all {
    opKind == 0,
    stageState == 0,
    inPulled,
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = false,
    out1Pulled' = false,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = out1EverPulled,
    inPulled' = false,
    stageState' = stageState,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  // Graph.scala:737-748 — Broadcast output 1 cancels; respects eagerCancel && !nonEagerCancelOutputs.
  action bcastCancel1: bool = all {
    opKind == 0,
    stageState == 0,
    out1Open,
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = false,
    out0Pulled' = out0Pulled,
    out1Pulled' = false,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = out1EverPulled,
    inPulled' = if ((eagerCancel and not(port1NonEager)) or not(out0Open)) false
                else if (out0Pulled) true else inPulled,
    stageState' = if ((eagerCancel and not(port1NonEager)) or not(out0Open)) 1 else 0,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  // Graph.scala:1050-1066 — Balance output 0 pulls; waits for all downstreams if waitForAll.
  action balPull0: bool = all {
    opKind == 1,
    stageState == 0,
    out0Open,
    not(out0Pulled),
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = true,
    out1Pulled' = out1Pulled,
    out0EverPulled' = true,
    out1EverPulled' = out1EverPulled,
    inPulled' = if (not(waitForAll) or out1EverPulled or not(out1Open)) true else inPulled,
    stageState' = stageState,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  // Graph.scala:1068-1078 — Balance output 1 cancels; releases waitForAll if unpulled.
  action balCancel1: bool = all {
    opKind == 1,
    stageState == 0,
    out1Open,
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = false,
    out0Pulled' = out0Pulled,
    out1Pulled' = false,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = out1EverPulled,
    inPulled' = if (eagerCancel or not(out0Open)) false
                else if (out0Pulled) true else inPulled,
    stageState' = if (eagerCancel or not(out0Open)) 1 else 0,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  // Graph.scala:873-969 — Partition routes in-range or fails on out-of-bounds index.
  action partPushOob: bool = all {
    opKind == 2,
    stageState == 0,
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = out1EverPulled,
    inPulled' = false,
    stageState' = 2,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  // Graph.scala:795-835 — WireTap: outTap (port 1) cancel never cancels main (port 0).
  action wireTapTapCancel: bool = all {
    opKind == 3,
    stageState == 0,
    out1Open,
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = false,
    out0Pulled' = out0Pulled,
    out1Pulled' = false,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = out1EverPulled,
    inPulled' = inPulled,
    stageState' = 0,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  action wireTapMainPull: bool = all {
    opKind == 3,
    stageState == 0,
    out0Open,
    not(out0Pulled),
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = true,
    out1Pulled' = out1Pulled,
    out0EverPulled' = true,
    out1EverPulled' = out1EverPulled,
    inPulled' = true,
    stageState' = 0,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  action idle: bool = all {
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = out1EverPulled,
    inPulled' = inPulled,
    stageState' = stageState,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  action step: bool = any {
    bcastPull0,
    bcastPull1,
    bcastPush,
    bcastCancel1,
    balPull0,
    balCancel1,
    partPushOob,
    wireTapTapCancel,
    wireTapMainPull,
    idle,
  }

  // --- Invariants ---

  val bcastNeverPullsBeforeAllRunningPulled =
    not(bcastPulledEarly) and
    ((opKind == 0 and stageState == 0 and inPulled) implies
      ((not(out0Open) or out0Pulled) and (not(out1Open) or out1Pulled)))

  val bcastEagerCancelRespectsNonEagerMask =
    not(bcastMissedEagerCancel) and
    ((opKind == 0 and eagerCancel and not(port1NonEager) and not(out1Open)) implies stageState == 1)

  val balanceWaitForAllRespected =
    (opKind == 1 and waitForAll and stageState == 0 and inPulled) implies
      ((out0EverPulled or not(out0Open)) and (out1EverPulled or not(out1Open)))

  val wireTapNeverCancelsMainOnTapClose =
    not(wireTapCancelledMain) and
    ((opKind == 3 and out0Open and not(out1Open)) implies stageState == 0)

  val invariant = and {
    bcastNeverPullsBeforeAllRunningPulled,
    bcastEagerCancelRespectsNonEagerMask,
    balanceWaitForAllRespected,
    wireTapNeverCancelsMainOnTapClose,
  }

  // --- Broken actions for negative-control verification ---

  action bugBroadcastPullsWithOneMissing: bool = all {
    opKind == 0,
    stageState == 0,
    out0Open,
    out1Open,
    not(out1Pulled),
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = true,
    out1Pulled' = false,
    out0EverPulled' = true,
    out1EverPulled' = out1EverPulled,
    inPulled' = true,
    stageState' = 0,
    bcastPulledEarly' = true,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  action bugBroadcastIgnoresEagerCancel: bool = all {
    opKind == 0,
    stageState == 0,
    eagerCancel,
    not(port1NonEager),
    out1Open,
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = false,
    out0Pulled' = out0Pulled,
    out1Pulled' = false,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = out1EverPulled,
    inPulled' = inPulled,
    stageState' = 0,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = true,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  action bugBalanceDropsWaitForAll: bool = all {
    opKind == 1,
    stageState == 0,
    waitForAll,
    out0Open,
    out1Open,
    not(out1EverPulled),
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = out1Open,
    out0Pulled' = true,
    out1Pulled' = false,
    out0EverPulled' = true,
    out1EverPulled' = false,
    inPulled' = true,
    stageState' = 0,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = wireTapCancelledMain,
  }

  action bugWireTapCancelsMain: bool = all {
    opKind == 3,
    stageState == 0,
    out0Open,
    out1Open,
    opKind' = opKind,
    eagerCancel' = eagerCancel,
    port1NonEager' = port1NonEager,
    waitForAll' = waitForAll,
    out0Open' = out0Open,
    out1Open' = false,
    out0Pulled' = out0Pulled,
    out1Pulled' = false,
    out0EverPulled' = out0EverPulled,
    out1EverPulled' = out1EverPulled,
    inPulled' = false,
    stageState' = 1,
    bcastPulledEarly' = bcastPulledEarly,
    bcastMissedEagerCancel' = bcastMissedEagerCancel,
    wireTapCancelledMain' = true,
  }

  action mutantStep: bool = any { step, bugBroadcastPullsWithOneMissing }

  // --- Helper initializers for deterministic witness runs ---

  action initBcast(ec: bool, ne: bool): bool = all {
    opKind' = 0, eagerCancel' = ec, port1NonEager' = ne, waitForAll' = false,
    out0Open' = true, out1Open' = true, out0Pulled' = false, out1Pulled' = false,
    out0EverPulled' = false, out1EverPulled' = false, inPulled' = false, stageState' = 0,
    bcastPulledEarly' = false, bcastMissedEagerCancel' = false, wireTapCancelledMain' = false,
  }

  action initBalance(wfa: bool, ec: bool): bool = all {
    opKind' = 1, eagerCancel' = ec, port1NonEager' = false, waitForAll' = wfa,
    out0Open' = true, out1Open' = true, out0Pulled' = false, out1Pulled' = false,
    out0EverPulled' = false, out1EverPulled' = false, inPulled' = false, stageState' = 0,
    bcastPulledEarly' = false, bcastMissedEagerCancel' = false, wireTapCancelledMain' = false,
  }

  action initPartition: bool = all {
    opKind' = 2, eagerCancel' = false, port1NonEager' = false, waitForAll' = false,
    out0Open' = true, out1Open' = true, out0Pulled' = false, out1Pulled' = false,
    out0EverPulled' = false, out1EverPulled' = false, inPulled' = false, stageState' = 0,
    bcastPulledEarly' = false, bcastMissedEagerCancel' = false, wireTapCancelledMain' = false,
  }

  action initWireTap: bool = all {
    opKind' = 3, eagerCancel' = false, port1NonEager' = false, waitForAll' = false,
    out0Open' = true, out1Open' = true, out0Pulled' = false, out1Pulled' = false,
    out0EverPulled' = false, out1EverPulled' = false, inPulled' = false, stageState' = 0,
    bcastPulledEarly' = false, bcastMissedEagerCancel' = false, wireTapCancelledMain' = false,
  }

  // --- Positive witness runs ---

  run broadcastSyncPullPushTest =
    initBcast(false, false)
      .then(bcastPull0)
      .then(bcastPull1)
      .then(bcastPush)
      .expect(invariant and not(inPulled))

  run broadcastNonEagerCancelContinuesTest =
    initBcast(true, true)
      .then(bcastPull0)
      .then(bcastCancel1)
      .expect(invariant and stageState == 0 and inPulled)

  run balanceWaitForAllReleasesOnCancelTest =
    initBalance(true, false)
      .then(balPull0)
      .then(balCancel1)
      .expect(invariant and stageState == 0 and inPulled)

  run partitionOobFailsStageTest =
    initPartition
      .then(partPushOob)
      .expect(invariant and stageState == 2)

  run wireTapIgnoresTapCancelTest =
    initWireTap
      .then(wireTapTapCancel)
      .then(wireTapMainPull)
      .then(idle)
      .expect(invariant and stageState == 0 and inPulled)

  // --- Negative-control runs ---

  run bugBroadcastPullsWithOneMissingTest =
    initBcast(false, false)
      .then(bugBroadcastPullsWithOneMissing)
      .expect(not(bcastNeverPullsBeforeAllRunningPulled) and not(invariant))

  run bugBroadcastIgnoresEagerCancelTest =
    initBcast(true, false)
      .then(bugBroadcastIgnoresEagerCancel)
      .expect(not(bcastEagerCancelRespectsNonEagerMask) and not(invariant))

  run bugBalanceDropsWaitForAllTest =
    initBalance(true, false)
      .then(bugBalanceDropsWaitForAll)
      .expect(not(balanceWaitForAllRespected) and not(invariant))

  run bugWireTapCancelsMainTest =
    initWireTap
      .then(bugWireTapCancelsMain)
      .expect(not(wireTapNeverCancelsMainOnTapClose) and not(invariant))
}

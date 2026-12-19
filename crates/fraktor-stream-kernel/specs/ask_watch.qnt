// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Flow.ask (watch + ordered mapAsync + reply type check +
// stage rename) and Flow.watch (pass-through until the watched actor terminates)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1482-1560
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1355-1495 (MapAsync)
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1609-1637 (Watch)
//   - actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-625,712-740
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAskSpec.scala:92-270
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWatchSpec.scala:40-88
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) in-flight: asked elements whose reply future is still PENDING in an ordered slot, and a
//       Terminated notification queued for the stage actor but not yet handled.
//   (2) Drop of queued work: cancel / failure drops the in-flight slots; replies arriving later are discarded.
//   (3) Re-entry: a reply callback must not push its own element ahead of an earlier pending slot.
module ask_watch {
  pure val PAR = 2
  pure val MAX_ELEM = 3
  pure val MAX_REQUESTED = 3
  pure val MAX_LATE = 1

  pure val MODE_ASK = 0
  pure val MODE_WATCH = 1

  pure val DECIDER_STOP = 0
  pure val DECIDER_RESUME = 1

  pure val PENDING = 0
  pure val REPLY_OK = 1
  pure val REPLY_FAILURE = 2
  pure val REPLY_TIMEOUT = 3
  pure val REPLY_WRONG_TYPE = 4

  pure val RUNNING = 0
  pure val COMPLETED = 1
  pure val FAILED = 2
  pure val CANCELLED = 3

  pure val CAUSE_NONE = 0
  pure val CAUSE_REPLY_FAILURE = 1
  pure val CAUSE_TIMEOUT = 2
  pure val CAUSE_CLASS_CAST = 3
  pure val CAUSE_WATCHED_TERMINATED = 4

  // Stage name carried by WatchedActorTerminatedException: same encoding as the mode
  pure val NAME_NONE = -1
  pure val NAME_ASK = 0
  pure val NAME_WATCH = 1

  type AskState = {
    mode: int,
    decider: int,
    n: int,
    seq0: int,
    st0: int,
    seq1: int,
    st1: int,
    nextSeq: int,
    demand: int,
    requested: int,
    emitted: List[int],
    upstreamDone: bool,
    phase: int,
    failCause: int,
    failName: int,
    emittedNonSuccess: bool,
    skipped: int,
    emittedAtStop: int,
    terminationQueued: bool,
    lateRepliesDropped: int,
    continuing: bool,
  }

  var s: AskState

  pure def isFailureReply(st: int): bool = st == REPLY_FAILURE or st == REPLY_TIMEOUT

  pure def causeOf(st: int): int =
    if (st == REPLY_FAILURE) CAUSE_REPLY_FAILURE
    else if (st == REPLY_TIMEOUT) CAUSE_TIMEOUT
    else CAUSE_CLASS_CAST

  // Ordered slots of MapAsync with parallelism 2: slot 0 is the head of the line
  pure def popHead(st: AskState): AskState =
    { ...st, n: st.n - 1, seq0: st.seq1, st0: st.st1, seq1: 0, st1: PENDING }

  pure def stopStage(st: AskState, phase: int, cause: int, name: int): AskState =
    { ...st, phase: phase, failCause: cause, failName: name, n: 0, seq0: 0, st0: PENDING, seq1: 0, st1: PENDING,
      terminationQueued: false, emittedAtStop: st.emitted.length(), continuing: false }

  pure def completeIfDone(st: AskState): AskState =
    if (st.phase == RUNNING and st.upstreamDone and st.n == 0) stopStage(st, COMPLETED, CAUSE_NONE, NAME_NONE)
    else st

  // Ops.scala:1457-1486 pushNextIfPossible, plus the reply type check of Flow.scala:1522-1528.
  // The type check runs in the `map` stage after mapAsync, so a wrong-type reply fails only when it
  // reaches the head of the line and downstream demand pulls it; an earlier success is emitted first.
  pure def pushHeadOnce(st: AskState): AskState =
    if (st.phase != RUNNING or st.demand == 0 or st.n == 0 or st.st0 == PENDING) st
    else if (st.st0 == REPLY_OK) { ...popHead(st), emitted: st.emitted.append(st.seq0), demand: st.demand - 1 }
    else if (st.decider == DECIDER_STOP) stopStage(st, FAILED, causeOf(st.st0), NAME_NONE)
    else { ...popHead(st), skipped: st.skipped + 1 }

  pure def canPushHead(st: AskState): bool =
    st.phase == RUNNING and st.demand > 0 and st.n > 0 and st.st0 != PENDING

  // One step of the pushNextIfPossible loop. The loop recurses only after a resumed failure is
  // dropped (a push consumes the single downstream demand), and the recursion stays inside the same
  // callback: `continuing` blocks every external transition until `pushReady` finishes the loop.
  pure def pushNext(st: AskState): AskState =
    val stepped = completeIfDone(pushHeadOnce(st))
    { ...stepped, continuing: canPushHead(stepped) }

  pure def initial(mode: int, decider: int): AskState = {
    mode: mode, decider: decider, n: 0, seq0: 0, st0: PENDING, seq1: 0, st1: PENDING, nextSeq: 1, demand: 0, requested: 0, emitted: List(),
    upstreamDone: false, phase: RUNNING, failCause: CAUSE_NONE, failName: NAME_NONE, emittedNonSuccess: false,
    skipped: 0, emittedAtStop: 0, terminationQueued: false, lateRepliesDropped: 0, continuing: false,
  }

  action initWith(mode: int, decider: int): bool = s' = initial(mode, decider)

  action init: bool = {
    nondet mode = Set(MODE_ASK, MODE_WATCH).oneOf()
    nondet decider = Set(DECIDER_STOP, DECIDER_RESUME).oneOf()
    initWith(mode, decider)
  }

  // Ask: MapAsync pulls while fewer than `parallelism` slots are used (Ops.scala:1488-1492).
  // Watch: onPull → pull, onPush → push (Ops.scala:1626-1630).
  action upstreamPush: bool = all {
    s.phase == RUNNING,
    not(s.continuing),
    not(s.upstreamDone),
    s.nextSeq <= MAX_ELEM,
    if (s.mode == MODE_ASK) all {
      s.n < PAR,
      s' = if (s.n == 0) { ...s, n: 1, seq0: s.nextSeq, st0: PENDING, nextSeq: s.nextSeq + 1 }
           else { ...s, n: 2, seq1: s.nextSeq, st1: PENDING, nextSeq: s.nextSeq + 1 },
    } else all {
      s.demand > 0,
      s' = { ...s, emitted: s.emitted.append(s.nextSeq), demand: s.demand - 1, nextSeq: s.nextSeq + 1 },
    },
  }

  // Ops.scala:1399-1407 — reply callback; Stop decider fails fast on a failed future
  action reply(i: int, kind: int): bool = all {
    s.phase == RUNNING,
    not(s.continuing),
    s.mode == MODE_ASK,
    i < s.n,
    (if (i == 0) s.st0 else s.st1) == PENDING,
    val updated = if (i == 0) { ...s, st0: kind } else { ...s, st1: kind }
    s' = if (isFailureReply(kind) and s.decider == DECIDER_STOP) stopStage(updated, FAILED, causeOf(kind), NAME_NONE)
         else pushNext(updated),
  }

  // Ops.scala:1475-1482 — the loop of pushNextIfPossible continues after a resumed failure
  action pushReady: bool = all {
    s.continuing,
    s' = pushNext(s),
  }

  // Downstream pulls once and waits for the push (isAvailable(out) is a single flag)
  action requestDemand: bool = all {
    s.phase == RUNNING,
    not(s.continuing),
    s.demand == 0,
    s.requested < MAX_REQUESTED,
    s' = pushNext({ ...s, demand: s.demand + 1, requested: s.requested + 1 }),
  }

  // Ops.scala:1455 — complete once every slot has been emitted or dropped. For ask, the Watch stage
  // in front of mapAsync completes on upstream finish and stops its stage actor (Flow.scala:1518-1523),
  // so a queued Terminated is dropped and no later termination fails the stream.
  action upstreamFinish: bool = all {
    s.phase == RUNNING,
    not(s.continuing),
    not(s.upstreamDone),
    s' = completeIfDone({ ...s, upstreamDone: true, terminationQueued: false }),
  }

  // DeathWatch delivers Terminated through the stage actor queue (deferred)
  action targetTerminates: bool = all {
    s.phase == RUNNING,
    not(s.upstreamDone),
    not(s.terminationQueued),
    s' = { ...s, terminationQueued: true },
  }

  // Ops.scala:1619-1620 and Flow.scala:1530-1534 — the ask operator renames the stage to "ask()"
  action handleTermination: bool = all {
    s.phase == RUNNING,
    not(s.continuing),
    s.terminationQueued,
    s' = stopStage(s, FAILED, CAUSE_WATCHED_TERMINATED, s.mode),
  }

  action cancelDownstream: bool = all {
    s.phase == RUNNING,
    not(s.continuing),
    s' = stopStage(s, CANCELLED, CAUSE_NONE, NAME_NONE),
  }

  // (2) a reply for a dropped slot arrives after the stage stopped
  action lateReply: bool = all {
    s.phase != RUNNING,
    s.lateRepliesDropped < MAX_LATE,
    s' = { ...s, lateRepliesDropped: s.lateRepliesDropped + 1 },
  }

  action idle: bool = s' = s

  action step: bool = any {
    upstreamPush,
    { nondet i = 0.to(PAR - 1).oneOf()
      nondet kind = Set(REPLY_OK, REPLY_FAILURE, REPLY_TIMEOUT, REPLY_WRONG_TYPE).oneOf()
      reply(i, kind) },
    requestDemand,
    pushReady,
    upstreamFinish,
    targetTerminates,
    handleTermination,
    cancelDownstream,
    lateReply,
    idle,
  }

  // --- Invariants ---
  val inFlightWithinParallelism = s.n <= PAR
  val emittedInUpstreamOrder = s.emitted.indices().forall(i => i == 0 or s.emitted[i - 1] < s.emitted[i])
  val noEmissionOvertakesPendingSlot =
    s.emitted.length() == 0 or
      ((s.n < 1 or s.seq0 > s.emitted[s.emitted.length() - 1]) and (s.n < 2 or s.seq1 > s.emitted[s.emitted.length() - 1]))
  // set when an element leaves the stage from a slot whose reply was not a success
  val emittedOnlySuccessfulReplies = not(s.emittedNonSuccess)
  val stopDeciderNeverSkips = s.decider == DECIDER_STOP implies s.skipped == 0
  val terminationFailureNamesOperator = s.failCause == CAUSE_WATCHED_TERMINATED implies s.failName == s.mode
  val emittedWithinDemand = s.emitted.length() <= s.requested
  val noEmissionAfterStop = s.phase != RUNNING implies s.emitted.length() == s.emittedAtStop
  val watchTerminationOnlyBeforeUpstreamFinish =
    (s.terminationQueued or s.failCause == CAUSE_WATCHED_TERMINATED) implies not(s.upstreamDone)
  val stopDropsInFlightSlots = s.phase != RUNNING implies (s.n == 0 and not(s.terminationQueued))

  val invariant = and {
    inFlightWithinParallelism,
    emittedInUpstreamOrder,
    noEmissionOvertakesPendingSlot,
    emittedOnlySuccessfulReplies,
    stopDeciderNeverSkips,
    terminationFailureNamesOperator,
    emittedWithinDemand,
    noEmissionAfterStop,
    stopDropsInFlightSlots,
    watchTerminationOnlyBeforeUpstreamFinish,
  }

  // --- Negative-control bug actions ---
  // (3) a reply callback pushes its own element while an earlier slot is still pending
  action bugEmitCompletedReplyOutOfOrder: bool = all {
    s.phase == RUNNING,
    s.n == 2,
    s.st0 == PENDING,
    s' = { ...s, emitted: s.emitted.append(s.seq1), n: 1, seq1: 0, st1: PENDING, requested: s.requested + 1 },
  }

  action bugKeepWatchNameInAsk: bool = all {
    s.phase == RUNNING,
    s.mode == MODE_ASK,
    s.terminationQueued,
    s' = stopStage(s, FAILED, CAUSE_WATCHED_TERMINATED, NAME_WATCH),
  }

  action bugResumeUnderStopDecider: bool = all {
    s.phase == RUNNING,
    s.decider == DECIDER_STOP,
    s.n > 0,
    s' = { ...popHead(s), skipped: s.skipped + 1 },
  }

  action bugExceedParallelism: bool = all {
    s.phase == RUNNING,
    s.mode == MODE_ASK,
    s.n == PAR,
    s' = { ...s, n: PAR + 1, nextSeq: s.nextSeq + 1 },
  }

  // (2) a late reply for a dropped slot is still emitted
  action bugEmitLateReplyAfterCancel: bool = all {
    s.phase == CANCELLED,
    s' = { ...s, emitted: s.emitted.append(s.nextSeq), requested: s.requested + 1, nextSeq: s.nextSeq + 1 },
  }

  action bugEmitFailedReply: bool = all {
    s.phase == RUNNING,
    s.n > 0,
    s' = { ...popHead(s), emitted: s.emitted.append(s.seq0), emittedNonSuccess: s.st0 != REPLY_OK,
           requested: s.requested + 1 },
  }

  // Watch pushes an element without downstream demand
  action bugWatchPushesWithoutDemand: bool = all {
    s.phase == RUNNING,
    s.mode == MODE_WATCH,
    s.demand == 0,
    s.nextSeq <= MAX_ELEM,
    s' = { ...s, emitted: s.emitted.append(s.nextSeq), nextSeq: s.nextSeq + 1 },
  }

  // Watch keeps watching after upstream finish and fails the stream with pending replies
  action bugTerminationAfterUpstreamFinish: bool = all {
    s.phase == RUNNING,
    s.upstreamDone,
    s' = stopStage(s, FAILED, CAUSE_WATCHED_TERMINATED, s.mode),
  }

  action mutantStep: bool = any { step, bugExceedParallelism }

  // --- Positive witness runs ---
  run askEmitsRepliesInOrderWithinDemandTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(reply(1, REPLY_OK))
      .then(requestDemand)
      .expect(and { invariant, s.emitted == [] })
      .then(reply(0, REPLY_OK))
      .expect(and { invariant, s.emitted == [1] })
      .then(requestDemand)
      .expect(and { invariant, s.emitted == [1, 2] })
      .then(upstreamPush)
      .then(upstreamFinish)
      .then(reply(0, REPLY_OK))
      .then(requestDemand)
      .expect(and { invariant, s.emitted == [1, 2, 3], s.phase == COMPLETED })

  run askFailureFailsFastUnderStopTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(reply(1, REPLY_FAILURE))
      .expect(and { invariant, s.phase == FAILED, s.failCause == CAUSE_REPLY_FAILURE, s.n == 0 })

  run askTimeoutFailsStageTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(reply(0, REPLY_TIMEOUT))
      .expect(and { invariant, s.phase == FAILED, s.failCause == CAUSE_TIMEOUT })

  run wrongReplyTypeFailsUnderStopTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(requestDemand)
      .then(reply(0, REPLY_WRONG_TYPE))
      .expect(and { invariant, s.phase == FAILED, s.failCause == CAUSE_CLASS_CAST })

  run resumeSkipsFailedReplyKeepsOrderTest =
    initWith(MODE_ASK, DECIDER_RESUME)
      .then(requestDemand)
      .then(upstreamPush).then(upstreamPush)
      .then(reply(1, REPLY_OK))
      .then(reply(0, REPLY_FAILURE))
      .expect(and { invariant, s.continuing, s.skipped == 1, s.emitted == [] })
      .then(pushReady)
      .expect(and { invariant, not(s.continuing), s.emitted == [2], s.skipped == 1 })
      .then(upstreamPush)
      .then(upstreamFinish)
      .then(reply(0, REPLY_OK))
      .then(requestDemand)
      .expect(and { invariant, s.emitted == [2, 3], s.phase == COMPLETED })

  run wrongReplyTypeFailsOnlyAtHeadWithDemandTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(reply(1, REPLY_WRONG_TYPE))
      .then(requestDemand)
      .expect(and { invariant, s.phase == RUNNING, s.emitted == [] })
      .then(reply(0, REPLY_OK))
      .expect(and { invariant, s.phase == RUNNING, s.emitted == [1] })
      .then(requestDemand)
      .expect(and { invariant, s.phase == FAILED, s.failCause == CAUSE_CLASS_CAST, s.emitted == [1] })

  run askUpstreamFinishStopsWatchTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(targetTerminates)
      .then(upstreamFinish)
      .expect(and { invariant, s.phase == RUNNING, not(s.terminationQueued) })
      .then(reply(0, REPLY_OK))
      .then(requestDemand)
      .expect(and { invariant, s.phase == COMPLETED, s.emitted == [1] })

  run askTargetTerminationNamesAskStageTest =
    initWith(MODE_ASK, DECIDER_RESUME)
      .then(upstreamPush)
      .then(targetTerminates)
      .then(handleTermination)
      .then(lateReply)
      .expect(and { invariant, s.phase == FAILED, s.failCause == CAUSE_WATCHED_TERMINATED, s.failName == NAME_ASK,
                    s.lateRepliesDropped == 1 })

  run askCancelDropsInFlightTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(cancelDownstream)
      .then(lateReply)
      .expect(and { invariant, s.phase == CANCELLED, s.n == 0, s.emitted == [] })

  run watchPassesThroughUntilTerminationTest =
    initWith(MODE_WATCH, DECIDER_STOP)
      .then(requestDemand).then(upstreamPush)
      .then(requestDemand).then(upstreamPush)
      .expect(and { invariant, s.emitted == [1, 2] })
      .then(targetTerminates)
      .then(requestDemand)
      .then(upstreamPush)
      .then(handleTermination)
      .expect(and { invariant, s.emitted == [1, 2, 3], s.failCause == CAUSE_WATCHED_TERMINATED, s.failName == NAME_WATCH })

  run watchCompletesAndCancelsTest =
    initWith(MODE_WATCH, DECIDER_STOP)
      .then(requestDemand)
      .then(upstreamPush)
      .then(upstreamFinish)
      .expect(and { invariant, s.phase == COMPLETED, s.emitted == [1] })
      .then(initWith(MODE_WATCH, DECIDER_STOP))
      .then(cancelDownstream)
      .expect(and { invariant, s.phase == CANCELLED })

  // --- Negative-control runs ---
  run bugEmitCompletedReplyOutOfOrderTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(bugEmitCompletedReplyOutOfOrder)
      .expect(not(noEmissionOvertakesPendingSlot) and not(invariant))

  run bugKeepWatchNameInAskTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(targetTerminates)
      .then(bugKeepWatchNameInAsk)
      .expect(not(terminationFailureNamesOperator) and not(invariant))

  run bugResumeUnderStopDeciderTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(bugResumeUnderStopDecider)
      .expect(not(stopDeciderNeverSkips) and not(invariant))

  run bugExceedParallelismTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(bugExceedParallelism)
      .expect(not(inFlightWithinParallelism) and not(invariant))

  run bugEmitLateReplyAfterCancelTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(cancelDownstream)
      .then(bugEmitLateReplyAfterCancel)
      .expect(not(noEmissionAfterStop) and not(invariant))

  run bugWatchPushesWithoutDemandTest =
    initWith(MODE_WATCH, DECIDER_STOP)
      .then(bugWatchPushesWithoutDemand)
      .expect(not(emittedWithinDemand) and not(invariant))

  run bugTerminationAfterUpstreamFinishTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(upstreamFinish)
      .then(bugTerminationAfterUpstreamFinish)
      .expect(not(watchTerminationOnlyBeforeUpstreamFinish) and not(invariant))

  run bugEmitFailedReplyTest =
    initWith(MODE_ASK, DECIDER_RESUME)
      .then(upstreamPush)
      .then(bugEmitFailedReply)
      .expect(not(emittedOnlySuccessfulReplies) and not(invariant))
}

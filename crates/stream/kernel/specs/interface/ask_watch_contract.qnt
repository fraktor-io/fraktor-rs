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

  var mode: int
  var decider: int
  var n: int
  var seq0: int
  var st0: int
  var seq1: int
  var st1: int
  var nextSeq: int
  var demand: int
  var requested: int
  var emitLen: int
  var emit0: int
  var emit1: int
  var emit2: int
  var upstreamDone: bool
  var phase: int
  var failCause: int
  var failName: int
  var emittedNonSuccess: bool
  var skipped: int
  var emittedAtStop: int
  var terminationQueued: bool
  var lateRepliesDropped: int
  var continuing: bool

  pure def isFailureReply(st: int): bool = st == REPLY_FAILURE or st == REPLY_TIMEOUT

  pure def causeOf(st: int): int =
    if (st == REPLY_FAILURE) CAUSE_REPLY_FAILURE
    else if (st == REPLY_TIMEOUT) CAUSE_TIMEOUT
    else CAUSE_CLASS_CAST

  // Ops.scala:1457-1486 + Flow.scala:1522-1528: Stop decider fails on head reply failure or wrong type.
  pure def stopsOnHeadFailure(d: int, headSt: int): bool = d == DECIDER_STOP

  action stopTo(nextPhase: int, cause: int, name: int): bool = all {
    mode' = mode, decider' = decider,
    n' = 0, seq0' = 0, st0' = PENDING, seq1' = 0, st1' = PENDING,
    nextSeq' = nextSeq, demand' = demand, requested' = requested,
    emitLen' = emitLen, emit0' = emit0, emit1' = emit1, emit2' = emit2,
    upstreamDone' = upstreamDone,
    phase' = nextPhase, failCause' = cause, failName' = name,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped,
    emittedAtStop' = emitLen, terminationQueued' = false,
    lateRepliesDropped' = lateRepliesDropped, continuing' = false,
  }

  // One step of pushNextIfPossible (Ops.scala:1457-1486) plus the reply type check of
  // Flow.scala:1522-1528 and completion check when upstreamDone and n == 0.
  action pushNextFrom(
    curN: int, curSeq0: int, curSt0: int, curSeq1: int, curSt1: int,
    curDemand: int, curRequested: int
  ): bool = {
    val canPush = curDemand > 0 and curN > 0 and curSt0 != PENDING
    val emitOk = canPush and curSt0 == REPLY_OK
    val failStop = canPush and curSt0 != REPLY_OK and stopsOnHeadFailure(decider, curSt0)
    val skipHead = canPush and curSt0 != REPLY_OK and not(stopsOnHeadFailure(decider, curSt0))
    val popped = emitOk or skipHead
    val nextN = if (failStop) 0 else if (popped) curN - 1 else curN
    val nextSeq0 = if (failStop) 0 else if (popped) curSeq1 else curSeq0
    val nextSt0 = if (failStop) PENDING else if (popped) curSt1 else curSt0
    val nextSeq1 = if (failStop or popped) 0 else curSeq1
    val nextSt1 = if (failStop or popped) PENDING else curSt1
    val nextDemand = if (emitOk) curDemand - 1 else curDemand
    val nextEmitLen = if (emitOk) emitLen + 1 else emitLen
    val completed = not(failStop) and upstreamDone and nextN == 0
    all {
      mode' = mode, decider' = decider,
      n' = nextN, seq0' = nextSeq0, st0' = nextSt0, seq1' = nextSeq1, st1' = nextSt1,
      nextSeq' = nextSeq, demand' = nextDemand, requested' = curRequested,
      emitLen' = nextEmitLen,
      emit0' = if (emitOk and emitLen == 0) curSeq0 else emit0,
      emit1' = if (emitOk and emitLen == 1) curSeq0 else emit1,
      emit2' = if (emitOk and emitLen == 2) curSeq0 else emit2,
      upstreamDone' = upstreamDone,
      phase' = if (failStop) FAILED else if (completed) COMPLETED else RUNNING,
      failCause' = if (failStop) causeOf(curSt0) else failCause,
      failName' = if (failStop or completed) NAME_NONE else failName,
      emittedNonSuccess' = emittedNonSuccess,
      skipped' = if (skipHead) skipped + 1 else skipped,
      emittedAtStop' = if (failStop or completed) nextEmitLen else emittedAtStop,
      terminationQueued' = if (failStop or completed) false else terminationQueued,
      lateRepliesDropped' = lateRepliesDropped,
      continuing' = (not(failStop) and not(completed) and nextDemand > 0 and nextN > 0 and nextSt0 != PENDING),
    }
  }

  action initWith(initMode: int, initDecider: int): bool = all {
    mode' = initMode, decider' = initDecider,
    n' = 0, seq0' = 0, st0' = PENDING, seq1' = 0, st1' = PENDING,
    nextSeq' = 1, demand' = 0, requested' = 0,
    emitLen' = 0, emit0' = 0, emit1' = 0, emit2' = 0,
    upstreamDone' = false, phase' = RUNNING, failCause' = CAUSE_NONE, failName' = NAME_NONE,
    emittedNonSuccess' = false, skipped' = 0, emittedAtStop' = 0,
    terminationQueued' = false, lateRepliesDropped' = 0, continuing' = false,
  }

  action init: bool = {
    nondet initMode = Set(MODE_ASK, MODE_WATCH).oneOf()
    nondet initDecider = Set(DECIDER_STOP, DECIDER_RESUME).oneOf()
    initWith(initMode, initDecider)
  }

  // Ask: MapAsync pulls while fewer than `parallelism` slots are used (Ops.scala:1488-1492).
  // Watch: onPull -> pull, onPush -> push (Ops.scala:1626-1630).
  action upstreamPush: bool = all {
    phase == RUNNING,
    not(continuing),
    not(upstreamDone),
    nextSeq <= MAX_ELEM,
    if (mode == MODE_ASK) all {
      n < PAR,
      mode' = mode, decider' = decider,
      n' = n + 1,
      seq0' = if (n == 0) nextSeq else seq0,
      st0' = if (n == 0) PENDING else st0,
      seq1' = if (n == 0) seq1 else nextSeq,
      st1' = if (n == 0) st1 else PENDING,
      nextSeq' = nextSeq + 1, demand' = demand, requested' = requested,
      emitLen' = emitLen, emit0' = emit0, emit1' = emit1, emit2' = emit2,
      upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
      emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
      terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
      continuing' = continuing,
    } else all {
      demand > 0,
      mode' = mode, decider' = decider,
      n' = n, seq0' = seq0, st0' = st0, seq1' = seq1, st1' = st1,
      nextSeq' = nextSeq + 1, demand' = demand - 1, requested' = requested,
      emitLen' = emitLen + 1,
      emit0' = if (emitLen == 0) nextSeq else emit0,
      emit1' = if (emitLen == 1) nextSeq else emit1,
      emit2' = if (emitLen == 2) nextSeq else emit2,
      upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
      emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
      terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
      continuing' = continuing,
    },
  }

  // Ops.scala:1399-1407 — reply callback; Stop decider fails fast on a failed future
  action reply(i: int, kind: int): bool = all {
    phase == RUNNING,
    not(continuing),
    mode == MODE_ASK,
    i < n,
    (if (i == 0) st0 else st1) == PENDING,
    if (isFailureReply(kind) and decider == DECIDER_STOP)
      stopTo(FAILED, causeOf(kind), NAME_NONE)
    else
      pushNextFrom(n, seq0, if (i == 0) kind else st0, seq1, if (i == 0) st1 else kind, demand, requested),
  }

  // Ops.scala:1475-1482 — the loop of pushNextIfPossible continues after a resumed failure
  action pushReady: bool = all {
    continuing,
    pushNextFrom(n, seq0, st0, seq1, st1, demand, requested),
  }

  // Downstream pulls once and waits for the push (isAvailable(out) is a single flag)
  action requestDemand: bool = all {
    phase == RUNNING,
    not(continuing),
    demand == 0,
    requested < MAX_REQUESTED,
    pushNextFrom(n, seq0, st0, seq1, st1, demand + 1, requested + 1),
  }

  // Ops.scala:1455 — complete once every slot has been emitted or dropped. For ask, the Watch stage
  // in front of mapAsync completes on upstream finish and stops its stage actor (Flow.scala:1518-1523),
  // so a queued Terminated is dropped and no later termination fails the stream.
  action upstreamFinish: bool = all {
    phase == RUNNING,
    not(continuing),
    not(upstreamDone),
    val completed = n == 0
    all {
      mode' = mode, decider' = decider,
      n' = if (completed) 0 else n,
      seq0' = if (completed) 0 else seq0, st0' = if (completed) PENDING else st0,
      seq1' = if (completed) 0 else seq1, st1' = if (completed) PENDING else st1,
      nextSeq' = nextSeq, demand' = demand, requested' = requested,
      emitLen' = emitLen, emit0' = emit0, emit1' = emit1, emit2' = emit2,
      upstreamDone' = true,
      phase' = if (completed) COMPLETED else RUNNING,
      failCause' = if (completed) CAUSE_NONE else failCause,
      failName' = if (completed) NAME_NONE else failName,
      emittedNonSuccess' = emittedNonSuccess, skipped' = skipped,
      emittedAtStop' = if (completed) emitLen else emittedAtStop,
      terminationQueued' = false,
      lateRepliesDropped' = lateRepliesDropped,
      continuing' = if (completed) false else continuing,
    },
  }

  // DeathWatch delivers Terminated through the stage actor queue (deferred)
  action targetTerminates: bool = all {
    phase == RUNNING,
    not(upstreamDone),
    not(terminationQueued),
    mode' = mode, decider' = decider,
    n' = n, seq0' = seq0, st0' = st0, seq1' = seq1, st1' = st1,
    nextSeq' = nextSeq, demand' = demand, requested' = requested,
    emitLen' = emitLen, emit0' = emit0, emit1' = emit1, emit2' = emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
    terminationQueued' = true, lateRepliesDropped' = lateRepliesDropped, continuing' = continuing,
  }

  // Ops.scala:1619-1620 and Flow.scala:1530-1534 — the ask operator renames the stage to "ask()"
  action handleTermination: bool = all {
    phase == RUNNING,
    not(continuing),
    terminationQueued,
    stopTo(FAILED, CAUSE_WATCHED_TERMINATED, mode),
  }

  action cancelDownstream: bool = all {
    phase == RUNNING,
    not(continuing),
    stopTo(CANCELLED, CAUSE_NONE, NAME_NONE),
  }

  // (2) a reply for a dropped slot arrives after the stage stopped
  action lateReply: bool = all {
    phase != RUNNING,
    lateRepliesDropped < MAX_LATE,
    mode' = mode, decider' = decider,
    n' = n, seq0' = seq0, st0' = st0, seq1' = seq1, st1' = st1,
    nextSeq' = nextSeq, demand' = demand, requested' = requested,
    emitLen' = emitLen, emit0' = emit0, emit1' = emit1, emit2' = emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
    terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped + 1,
    continuing' = continuing,
  }

  action idle: bool = all {
    mode' = mode, decider' = decider,
    n' = n, seq0' = seq0, st0' = st0, seq1' = seq1, st1' = st1,
    nextSeq' = nextSeq, demand' = demand, requested' = requested,
    emitLen' = emitLen, emit0' = emit0, emit1' = emit1, emit2' = emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
    terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
    continuing' = continuing,
  }

  action step: bool = any {
    upstreamPush,
    { nondet i = Set(0, 1).oneOf()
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
  val lastEmitted = if (emitLen == 1) emit0 else if (emitLen == 2) emit1 else emit2
  val inFlightWithinParallelism = n <= PAR
  val emittedInUpstreamOrder = (emitLen < 2 or emit0 < emit1) and (emitLen < 3 or emit1 < emit2)
  val noEmissionOvertakesPendingSlot =
    emitLen == 0 or ((n < 1 or seq0 > lastEmitted) and (n < 2 or seq1 > lastEmitted))
  // set when an element leaves the stage from a slot whose reply was not a success
  val emittedOnlySuccessfulReplies = not(emittedNonSuccess)
  val stopDeciderNeverSkips = decider == DECIDER_STOP implies skipped == 0
  val terminationFailureNamesOperator = failCause == CAUSE_WATCHED_TERMINATED implies failName == mode
  val emittedWithinDemand = emitLen <= requested
  val noEmissionAfterStop = phase != RUNNING implies emitLen == emittedAtStop
  val watchTerminationOnlyBeforeUpstreamFinish =
    (terminationQueued or failCause == CAUSE_WATCHED_TERMINATED) implies not(upstreamDone)
  val stopDropsInFlightSlots = phase != RUNNING implies (n == 0 and not(terminationQueued))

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
    phase == RUNNING,
    n == 2,
    st0 == PENDING,
    mode' = mode, decider' = decider,
    n' = 1, seq0' = seq0, st0' = st0, seq1' = 0, st1' = PENDING,
    nextSeq' = nextSeq, demand' = demand, requested' = requested + 1,
    emitLen' = emitLen + 1,
    emit0' = if (emitLen == 0) seq1 else emit0,
    emit1' = if (emitLen == 1) seq1 else emit1,
    emit2' = if (emitLen == 2) seq1 else emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
    terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
    continuing' = continuing,
  }

  action bugKeepWatchNameInAsk: bool = all {
    phase == RUNNING,
    mode == MODE_ASK,
    terminationQueued,
    stopTo(FAILED, CAUSE_WATCHED_TERMINATED, NAME_WATCH),
  }

  action bugResumeUnderStopDecider: bool = all {
    phase == RUNNING,
    decider == DECIDER_STOP,
    n > 0,
    mode' = mode, decider' = decider,
    n' = n - 1, seq0' = seq1, st0' = st1, seq1' = 0, st1' = PENDING,
    nextSeq' = nextSeq, demand' = demand, requested' = requested,
    emitLen' = emitLen, emit0' = emit0, emit1' = emit1, emit2' = emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped + 1, emittedAtStop' = emittedAtStop,
    terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
    continuing' = continuing,
  }

  action bugExceedParallelism: bool = all {
    phase == RUNNING,
    mode == MODE_ASK,
    n == PAR,
    mode' = mode, decider' = decider,
    n' = PAR + 1, seq0' = seq0, st0' = st0, seq1' = seq1, st1' = st1,
    nextSeq' = nextSeq + 1, demand' = demand, requested' = requested,
    emitLen' = emitLen, emit0' = emit0, emit1' = emit1, emit2' = emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
    terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
    continuing' = continuing,
  }

  // (2) a late reply for a dropped slot is still emitted
  action bugEmitLateReplyAfterCancel: bool = all {
    phase == CANCELLED,
    mode' = mode, decider' = decider,
    n' = n, seq0' = seq0, st0' = st0, seq1' = seq1, st1' = st1,
    nextSeq' = nextSeq + 1, demand' = demand, requested' = requested + 1,
    emitLen' = emitLen + 1,
    emit0' = if (emitLen == 0) nextSeq else emit0,
    emit1' = if (emitLen == 1) nextSeq else emit1,
    emit2' = if (emitLen == 2) nextSeq else emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
    terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
    continuing' = continuing,
  }

  action bugEmitFailedReply: bool = all {
    phase == RUNNING,
    n > 0,
    mode' = mode, decider' = decider,
    n' = n - 1, seq0' = seq1, st0' = st1, seq1' = 0, st1' = PENDING,
    nextSeq' = nextSeq, demand' = demand, requested' = requested + 1,
    emitLen' = emitLen + 1,
    emit0' = if (emitLen == 0) seq0 else emit0,
    emit1' = if (emitLen == 1) seq0 else emit1,
    emit2' = if (emitLen == 2) seq0 else emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = (st0 != REPLY_OK), skipped' = skipped, emittedAtStop' = emittedAtStop,
    terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
    continuing' = continuing,
  }

  // Watch pushes an element without downstream demand
  action bugWatchPushesWithoutDemand: bool = all {
    phase == RUNNING,
    mode == MODE_WATCH,
    demand == 0,
    nextSeq <= MAX_ELEM,
    mode' = mode, decider' = decider,
    n' = n, seq0' = seq0, st0' = st0, seq1' = seq1, st1' = st1,
    nextSeq' = nextSeq + 1, demand' = demand, requested' = requested,
    emitLen' = emitLen + 1,
    emit0' = if (emitLen == 0) nextSeq else emit0,
    emit1' = if (emitLen == 1) nextSeq else emit1,
    emit2' = if (emitLen == 2) nextSeq else emit2,
    upstreamDone' = upstreamDone, phase' = phase, failCause' = failCause, failName' = failName,
    emittedNonSuccess' = emittedNonSuccess, skipped' = skipped, emittedAtStop' = emittedAtStop,
    terminationQueued' = terminationQueued, lateRepliesDropped' = lateRepliesDropped,
    continuing' = continuing,
  }

  // Watch keeps watching after upstream finish and fails the stream with pending replies
  action bugTerminationAfterUpstreamFinish: bool = all {
    phase == RUNNING,
    upstreamDone,
    stopTo(FAILED, CAUSE_WATCHED_TERMINATED, mode),
  }

  action mutantStep: bool = any { step, bugExceedParallelism }

  // --- Positive witness runs ---
  run askEmitsRepliesInOrderWithinDemandTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(reply(1, REPLY_OK))
      .then(requestDemand)
      .expect(and { invariant, emitLen == 0 })
      .then(reply(0, REPLY_OK))
      .expect(and { invariant, emitLen == 1, emit0 == 1 })
      .then(requestDemand)
      .expect(and { invariant, emitLen == 2, emit0 == 1, emit1 == 2 })
      .then(upstreamPush)
      .then(upstreamFinish)
      .then(reply(0, REPLY_OK))
      .then(requestDemand)
      .expect(and { invariant, emitLen == 3, emit0 == 1, emit1 == 2, emit2 == 3, phase == COMPLETED })

  run askFailureFailsFastUnderStopTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(reply(1, REPLY_FAILURE))
      .expect(and { invariant, phase == FAILED, failCause == CAUSE_REPLY_FAILURE, n == 0 })

  run askTimeoutFailsStageTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(reply(0, REPLY_TIMEOUT))
      .expect(and { invariant, phase == FAILED, failCause == CAUSE_TIMEOUT })

  run wrongReplyTypeFailsUnderStopTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(requestDemand)
      .then(reply(0, REPLY_WRONG_TYPE))
      .expect(and { invariant, phase == FAILED, failCause == CAUSE_CLASS_CAST })

  run resumeSkipsFailedReplyKeepsOrderTest =
    initWith(MODE_ASK, DECIDER_RESUME)
      .then(requestDemand)
      .then(upstreamPush).then(upstreamPush)
      .then(reply(1, REPLY_OK))
      .then(reply(0, REPLY_FAILURE))
      .expect(and { invariant, continuing, skipped == 1, emitLen == 0 })
      .then(pushReady)
      .expect(and { invariant, not(continuing), emitLen == 1, emit0 == 2, skipped == 1 })
      .then(upstreamPush)
      .then(upstreamFinish)
      .then(reply(0, REPLY_OK))
      .then(requestDemand)
      .expect(and { invariant, emitLen == 2, emit0 == 2, emit1 == 3, phase == COMPLETED })

  run wrongReplyTypeFailsOnlyAtHeadWithDemandTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(reply(1, REPLY_WRONG_TYPE))
      .then(requestDemand)
      .expect(and { invariant, phase == RUNNING, emitLen == 0 })
      .then(reply(0, REPLY_OK))
      .expect(and { invariant, phase == RUNNING, emitLen == 1, emit0 == 1 })
      .then(requestDemand)
      .expect(and { invariant, phase == FAILED, failCause == CAUSE_CLASS_CAST, emitLen == 1, emit0 == 1 })

  run askUpstreamFinishStopsWatchTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush)
      .then(targetTerminates)
      .then(upstreamFinish)
      .expect(and { invariant, phase == RUNNING, not(terminationQueued) })
      .then(reply(0, REPLY_OK))
      .then(requestDemand)
      .expect(and { invariant, phase == COMPLETED, emitLen == 1, emit0 == 1 })

  run askTargetTerminationNamesAskStageTest =
    initWith(MODE_ASK, DECIDER_RESUME)
      .then(upstreamPush)
      .then(targetTerminates)
      .then(handleTermination)
      .then(lateReply)
      .expect(and { invariant, phase == FAILED, failCause == CAUSE_WATCHED_TERMINATED, failName == NAME_ASK,
                    lateRepliesDropped == 1 })

  run askCancelDropsInFlightTest =
    initWith(MODE_ASK, DECIDER_STOP)
      .then(upstreamPush).then(upstreamPush)
      .then(cancelDownstream)
      .then(lateReply)
      .expect(and { invariant, phase == CANCELLED, n == 0, emitLen == 0 })

  run watchPassesThroughUntilTerminationTest =
    initWith(MODE_WATCH, DECIDER_STOP)
      .then(requestDemand).then(upstreamPush)
      .then(requestDemand).then(upstreamPush)
      .expect(and { invariant, emitLen == 2, emit0 == 1, emit1 == 2 })
      .then(targetTerminates)
      .then(requestDemand)
      .then(upstreamPush)
      .then(handleTermination)
      .expect(and { invariant, emitLen == 3, emit0 == 1, emit1 == 2, emit2 == 3,
                    failCause == CAUSE_WATCHED_TERMINATED, failName == NAME_WATCH })

  run watchCompletesAndCancelsTest =
    initWith(MODE_WATCH, DECIDER_STOP)
      .then(requestDemand)
      .then(upstreamPush)
      .then(upstreamFinish)
      .expect(and { invariant, phase == COMPLETED, emitLen == 1, emit0 == 1 })
      .then(initWith(MODE_WATCH, DECIDER_STOP))
      .then(cancelDownstream)
      .expect(and { invariant, phase == CANCELLED })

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

// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Sink.queue (QueueSink, SinkQueueWithCancel)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:288-383
//
// maxBuffer = 1 element (plus the terminal marker) and maxConcurrentPulls = 1.
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) deferred: a pull() call waits in the callback inbox before the stage
//       processes it; a processed pull with an empty buffer waits in
//       currentRequests.
//   (2) Drop: when the stage stops, every waiting pull and every pull still in
//       the inbox is resolved (AbruptStageTermination / StreamDetached).
//   (3) re-entry: a pull() made inside a pull-result callback goes to the inbox;
//       the stage never processes two pulls nested.
module sink_queue {
  pure val MAX_BUFFER = 1
  pure val MAX_PULLS = 1
  pure val BOUND = 3

  // term:    0 = none, 1 = Success(None) queued, 2 = Failure queued
  // stopped: 0 = running, 1 = completed, 2 = failed, 3 = cancelled or abrupt
  type State = {
    buf: int, term: int, reqs: int, inbox: int, upstreamPulled: bool,
    stopped: int, depth: int,
    delivered: int, nones: int, failures: int, rejected: int, aborted: int,
  }

  var st: State

  // Sinks.scala:310-313 — preStart pulls upstream once.
  pure val initial: State = {
    buf: 0, term: 0, reqs: 0, inbox: 0, upstreamPulled: true,
    stopped: 0, depth: 0,
    delivered: 0, nones: 0, failures: 0, rejected: 0, aborted: 0,
  }

  // Sinks.scala:291, :303-304 — construction checks.
  pure def validMaxConcurrentPulls(maxConcurrentPulls: int): bool = maxConcurrentPulls > 0
  pure def validInputBufferMax(maxBuffer: int): bool = maxBuffer > 0

  action init: bool = st' = initial

  // Sinks.scala:365-375 — pull() goes through invokeWithFeedback.
  action pullCall: bool = all {
    st.stopped == 0, st.inbox < 2,
    st' = { ...st, inbox: st.inbox + 1 },
  }

  // Sinks.scala:367-373 — a pull on a stopped stage fails at once.
  action pullAfterStop: bool = all {
    st.stopped != 0, st.aborted < BOUND,
    st' = { ...st, aborted: st.aborted + 1 },
  }

  // Sinks.scala:329-337 — hand the head of the buffer to a pull promise; the
  // terminal marker stops the stage and pulls still queued fail as detached.
  pure def sendDownstream(s: State): State =
    if (s.buf > 0)
      { ...s, buf: s.buf - 1, delivered: s.delivered + 1,
        upstreamPulled: s.upstreamPulled or s.buf == MAX_BUFFER }
    else if (s.term == 1) { ...s, term: 0, nones: s.nones + 1, stopped: 1, aborted: s.aborted + s.inbox, inbox: 0 }
    else { ...s, term: 0, failures: s.failures + 1, stopped: 2, aborted: s.aborted + s.inbox, inbox: 0 }

  // Sinks.scala:316-325 — too many pulls fail; an empty buffer parks the pull.
  pure def processPull(s: State): State =
    if (s.reqs == MAX_PULLS) { ...s, rejected: s.rejected + 1 }
    else if (s.buf == 0 and s.term == 0) { ...s, reqs: s.reqs + 1 }
    else sendDownstream(s)

  action processPullAction: bool = all {
    st.stopped == 0, st.inbox > 0, st.depth == 0, st.delivered < BOUND,
    st' = processPull({ ...st, inbox: st.inbox - 1, depth: 1 }),
  }

  action endProcess: bool = all {
    st.depth == 1,
    st' = { ...st, depth: 0 },
  }

  // Sinks.scala:367-373 — a pull made inside a result callback is a new async
  // invocation queued after the current one.
  action reentrantPull: bool = all {
    st.depth == 1, st.stopped == 0, st.inbox < 2,
    st' = { ...st, inbox: st.inbox + 1 },
  }

  // Sinks.scala:339-343 — onPush completes a waiting pull or buffers, and pulls
  // again while the buffer has room.
  action upstreamPush: bool = all {
    st.stopped == 0, st.depth == 0, st.upstreamPulled, st.term == 0, st.delivered < BOUND,
    st' = if (st.reqs > 0) { ...st, reqs: st.reqs - 1, delivered: st.delivered + 1, upstreamPulled: true }
          else { ...st, buf: st.buf + 1, upstreamPulled: st.buf + 1 < MAX_BUFFER },
  }

  // Sinks.scala:345-357 — upstream finish/failure answers waiting pulls with
  // None/Failure; otherwise the marker waits in the buffer.
  action upstreamTerminate(kind: int): bool =
    st' = if (st.reqs > 0)
            (if (kind == 1) { ...st, reqs: 0, nones: st.nones + st.reqs, stopped: 1, aborted: st.aborted + st.inbox, inbox: 0 }
             else { ...st, reqs: 0, failures: st.failures + st.reqs, stopped: 2, aborted: st.aborted + st.inbox, inbox: 0 })
          else { ...st, term: kind }

  action upstreamFinish: bool = all {
    st.stopped == 0, st.depth == 0, st.term == 0,
    upstreamTerminate(1),
  }

  action upstreamFail: bool = all {
    st.stopped == 0, st.depth == 0, st.term == 0,
    upstreamTerminate(2),
  }

  // Sinks.scala:326, :359-360, :376-378 — cancel() or an abrupt stop runs
  // postStop, which fails every waiting pull; queued pulls fail as detached.
  action cancelOrAbruptStop: bool = all {
    st.stopped == 0, st.depth == 0,
    st' = { ...st, stopped: 3, aborted: st.aborted + st.reqs + st.inbox, reqs: 0, inbox: 0 },
  }

  action idle: bool = st' = st

  action step: bool = any {
    pullCall,
    pullAfterStop,
    processPullAction,
    endProcess,
    reentrantPull,
    upstreamPush,
    upstreamFinish,
    upstreamFail,
    cancelOrAbruptStop,
    idle,
  }

  // --- Invariants ---
  val pullsBounded = st.reqs <= MAX_PULLS
  val bufferBounded = st.buf <= MAX_BUFFER
  val waitingPullOnlyWhenEmpty = st.reqs > 0 implies (st.buf == 0 and st.term == 0)
  val stopResolvesPulls = st.stopped != 0 implies (st.reqs == 0 and st.inbox == 0)
  val upstreamDemandWhileRoom = (st.stopped == 0 and st.term == 0 and st.buf < MAX_BUFFER) implies st.upstreamPulled
  val noNestedProcessing = st.depth <= 1

  val invariant = and {
    pullsBounded,
    bufferBounded,
    waitingPullOnlyWhenEmpty,
    stopResolvesPulls,
    upstreamDemandWhileRoom,
    noNestedProcessing,
  }

  // --- Negative-control bug actions ---
  action bugSecondPullAccepted: bool = all {
    st.stopped == 0, st.inbox > 0, st.reqs == MAX_PULLS,
    st' = { ...st, inbox: st.inbox - 1, reqs: st.reqs + 1 },
  }

  // onPush buffers the element although a pull is waiting.
  action bugPushIgnoresWaitingPull: bool = all {
    st.stopped == 0, st.reqs > 0, st.upstreamPulled,
    st' = { ...st, buf: st.buf + 1, upstreamPulled: false },
  }

  // postStop leaves waiting pulls unresolved.
  action bugStopLeavesPulls: bool = all {
    st.stopped == 0, st.reqs > 0,
    st' = { ...st, stopped: 3 },
  }

  // A pull made inside a result callback is processed nested.
  action bugReentrantPullInline: bool = all {
    st.depth == 1, st.stopped == 0,
    st' = { ...st, depth: 2 },
  }

  // Draining a full buffer forgets to pull upstream again.
  action bugNoPullAfterDrain: bool = all {
    st.stopped == 0, st.inbox > 0, st.depth == 0, st.buf == MAX_BUFFER,
    st' = { ...st, inbox: st.inbox - 1, buf: st.buf - 1, delivered: st.delivered + 1 },
  }

  // Upstream finish queues the marker but leaves the waiting pull unanswered.
  action bugFinishLeavesWaitingPull: bool = all {
    st.stopped == 0, st.reqs > 0, st.term == 0,
    st' = { ...st, term: 1 },
  }

  action mutantStep: bool = any { step, bugPushIgnoresWaitingPull }

  // --- Positive witness runs ---
  run pullReceivesElementsTest =
    init
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .then(upstreamPush)
      .then(upstreamPush)
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .expect(and { invariant, st.delivered == 2, st.buf == 0, st.upstreamPulled })

  run tooManyPullsRejectedTest =
    init
      .then(pullCall)
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .then(processPullAction)
      .then(endProcess)
      .expect(and { invariant, st.reqs == 1, st.rejected == 1,
                    validMaxConcurrentPulls(2), not(validMaxConcurrentPulls(0)),
                    validInputBufferMax(1), not(validInputBufferMax(0)) })

  run upstreamFinishAnswersNoneTest =
    init
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .then(upstreamFinish)
      .then(pullAfterStop)
      .expect(and { invariant, st.stopped == 1, st.nones == 1, st.aborted == 1 })

  run upstreamFailAfterBufferedTest =
    init
      .then(upstreamPush)
      .then(upstreamFail)
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .expect(and { invariant, st.stopped == 2, st.delivered == 1, st.failures == 1 })

  run cancelFailsWaitingPullsTest =
    init
      .then(pullCall)
      .then(processPullAction)
      .then(reentrantPull)
      .then(endProcess)
      .then(cancelOrAbruptStop)
      .expect(and { invariant, st.stopped == 3, st.aborted == 2, st.reqs == 0, st.inbox == 0 })

  run reentrantPullQueuedTest =
    init
      .then(upstreamPush)
      .then(pullCall)
      .then(processPullAction)
      .then(reentrantPull)
      .then(endProcess)
      .then(processPullAction)
      .then(endProcess)
      .then(upstreamPush)
      .expect(and { invariant, st.delivered == 2, st.reqs == 0, st.depth == 0 })

  // --- Negative-control runs ---
  run bugSecondPullAcceptedTest =
    init
      .then(pullCall)
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .then(bugSecondPullAccepted)
      .expect(not(pullsBounded) and not(invariant))

  run bugPushIgnoresWaitingPullTest =
    init
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .then(bugPushIgnoresWaitingPull)
      .expect(not(waitingPullOnlyWhenEmpty) and not(invariant))

  run bugStopLeavesPullsTest =
    init
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .then(bugStopLeavesPulls)
      .expect(not(stopResolvesPulls) and not(invariant))

  run bugFinishLeavesWaitingPullTest =
    init
      .then(pullCall)
      .then(processPullAction)
      .then(endProcess)
      .then(bugFinishLeavesWaitingPull)
      .expect(not(waitingPullOnlyWhenEmpty) and not(invariant))

  run bugReentrantPullInlineTest =
    init
      .then(pullCall)
      .then(processPullAction)
      .then(bugReentrantPullInline)
      .expect(not(noNestedProcessing) and not(invariant))

  run bugNoPullAfterDrainTest =
    init
      .then(upstreamPush)
      .then(pullCall)
      .then(bugNoPullAfterDrain)
      .expect(not(upstreamDemandWhileRoom) and not(invariant))
}

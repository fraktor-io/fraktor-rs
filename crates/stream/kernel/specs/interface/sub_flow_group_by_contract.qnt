// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Observable contract of `groupBy` composed through `SubFlow` (`mergeSubstreams`,
// `mergeSubstreamsWithParallelism`, `concatSubstreams`, and `to(sink)`), including zero
// `maxSubstreams`, null-key rejection (`IllegalArgumentException`), key-function failures under
// stopping and resuming supervision, closed-substream dropping vs recreation, early cancellation,
// and which supervision strategy an operator inside a substream sees: `mergeSubstreams` hands the
// attributes of the enclosing graph to each substream, and `to(sink)` does not. What `to(sink)` does
// with a substream whose sink cannot be materialized is up to the strategy of the enclosing graph.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2722-2751, stream/src/main/scala/org/apache/pekko/stream/scaladsl/SubFlow.scala:23-73, stream/src/main/scala/org/apache/pekko/stream/impl/SubFlowImpl.scala:21-57, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:214-231, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-575, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-83, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:343-344, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:154-155, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:475-568
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:102-715
// Differences: none.
module sub_flow_group_by_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/SubFlow.scala:40-72
  type Mode = MergeAll | ConcatOne | SinkEach

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:398-401
  // `Refused` is a substream whose sink could not be materialized. The stage counts it as open until
  // its subscription timeout, which this contract leaves out.
  type SubState = NotOpened | Active | Closed | Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:470-496
  // In `RunnerFailed` the sink that runs the substreams has failed, and nothing asks the upstream.
  type Phase =
    | Open
    | Completed
    | FailedNullKey
    | FailedKeyError
    | FailedTooMany
    | FailedUpstream
    | FailedInSubstream
    | RunnerFailed
    | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubFlowImpl.scala:43-47
  // The supervision strategy that the attributes of the sub-flow itself name, if they name one.
  type Nested = Unset | Stops | Resumes

  // fraktor-added: one flat record of observable SubFlow groupBy state.
  type State = {
    maxSubstreams: int,
    recreate: bool,
    subTake: int,
    resuming: bool,
    mode: Mode,
    nested: Nested,
    failedSubstreams: int,
    phase: Phase,
    sub0: SubState,
    sub1: SubState,
    count0: int,
    count1: int,
    emitted: int,
    dropped: int,
    upstreamCancelled: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ maxSubstreams: int, recreate: bool, subTake: int, resuming: bool, mode: Mode, nested: Nested })
    | SendKey0
    | SendKey1
    | SendNullKey
    | SendKeyError
    | SendFailing0
    | SendRefused0
    | UpstreamComplete
    | UpstreamFail
    | DownstreamCancel

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: counts substreams currently active or permanently closed against `maxSubstreams`.
  pure def usedBudget(s: State): int = {
    val u0 = if (s.sub0 == Active or s.sub0 == Refused or (s.sub0 == Closed and not(s.recreate))) 1 else 0
    val u1 = if (s.sub1 == Active or (s.sub1 == Closed and not(s.recreate))) 1 else 0
    u0 + u1
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2726-2734
  // Whether an operator inside a substream resumes. The attributes of the sub-flow win. Without them,
  // `mergeSubstreams` materializes the substream with the attributes of the enclosing graph as its
  // defaults (`StreamOfStreams.scala:229-230`), and `to(sink)` runs it with `runWith` on the plain
  // materializer (`Source.scala:154-155`), whose own defaults stop
  // (`PhasedFusingActorMaterializer.scala:475-495`).
  pure def substreamResumes(s: State): bool =
    match s.nested {
      | Resumes => true
      | Stops => false
      | Unset => s.mode != SinkEach and s.resuming
    }

  // fraktor-added: initial state for a configured `groupBy` SubFlow run.
  pure def initial(maxSubstreams: int, recreate: bool, subTake: int, resuming: bool, mode: Mode, nested: Nested): State = {
    maxSubstreams: maxSubstreams,
    recreate: recreate,
    subTake: subTake,
    resuming: resuming,
    mode: mode,
    nested: nested,
    failedSubstreams: 0,
    phase: Open,
    sub0: NotOpened,
    sub1: NotOpened,
    count0: 0,
    count1: 0,
    emitted: 0,
    dropped: 0,
    upstreamCancelled: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2722-2751
  action begin(maxSubstreams: int, recreate: bool, subTake: int, resuming: bool, mode: Mode, nested: Nested): bool = all {
    state' = initial(maxSubstreams, recreate, subTake, resuming, mode, nested),
    lastAction' = Begin({
      maxSubstreams: maxSubstreams,
      recreate: recreate,
      subTake: subTake,
      resuming: resuming,
      mode: mode,
      nested: nested,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2722-2751
  action init: bool = {
    nondet maxSubstreams = Set(0, 1, 2).oneOf()
    nondet recreate = Set(false, true).oneOf()
    nondet subTake = Set(0, 1).oneOf()
    nondet resuming = Set(false, true).oneOf()
    nondet mode = Set(MergeAll, ConcatOne, SinkEach).oneOf()
    nondet nested = Set(Unset, Stops, Resumes).oneOf()
    begin(maxSubstreams, recreate, subTake, resuming, mode, nested)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:475-489
  // The stage would hold an element for a refused substream until the subscription timeout.
  action sendKey0: bool = all {
    state.phase == Open,
    state.sub0 != Refused,
    state.count0 < 3,
    not(state.mode == ConcatOne and state.sub1 == Active),
    if (state.sub0 == Active) {
      val nextSub0 = if (state.subTake == 1) Closed else Active
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: Open,
        sub0: nextSub0,
        sub1: state.sub1,
        count0: state.count0 + 1,
        count1: state.count1,
        emitted: state.emitted + 1,
        dropped: state.dropped,
        upstreamCancelled: false,
      }
    } else if (state.sub0 == Closed and not(state.recreate)) {
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: Open,
        sub0: Closed,
        sub1: state.sub1,
        count0: state.count0,
        count1: state.count1,
        emitted: state.emitted,
        dropped: state.dropped + 1,
        upstreamCancelled: false,
      }
    } else if (usedBudget(state) >= state.maxSubstreams) {
      if (state.resuming) {
        state' = {
          maxSubstreams: state.maxSubstreams,
          recreate: state.recreate,
          subTake: state.subTake,
          resuming: state.resuming,
          mode: state.mode,
          nested: state.nested,
          failedSubstreams: state.failedSubstreams,
          phase: Open,
          sub0: state.sub0,
          sub1: state.sub1,
          count0: state.count0,
          count1: state.count1,
          emitted: state.emitted,
          dropped: state.dropped + 1,
          upstreamCancelled: false,
        }
      } else {
        state' = {
          maxSubstreams: state.maxSubstreams,
          recreate: state.recreate,
          subTake: state.subTake,
          resuming: state.resuming,
          mode: state.mode,
          nested: state.nested,
          failedSubstreams: state.failedSubstreams,
          phase: FailedTooMany,
          sub0: state.sub0,
          sub1: state.sub1,
          count0: state.count0,
          count1: state.count1,
          emitted: state.emitted,
          dropped: state.dropped,
          upstreamCancelled: true,
        }
      }
    } else {
      val nextSub0 = if (state.subTake == 1) Closed else Active
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: Open,
        sub0: nextSub0,
        sub1: state.sub1,
        count0: state.count0 + 1,
        count1: state.count1,
        emitted: state.emitted + 1,
        dropped: state.dropped,
        upstreamCancelled: false,
      }
    },
    lastAction' = SendKey0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:475-489
  // Under `concatSubstreams` (breadth = 1), opening a second substream while the first stays active
  // deadlocks as documented in `SubFlow.scala:64-70`; a second key may proceed once `sub0` is not active.
  action sendKey1: bool = all {
    state.phase == Open,
    state.count1 < 3,
    not(state.mode == ConcatOne and state.sub0 == Active),
    if (state.sub1 == Active) {
      val nextSub1 = if (state.subTake == 1) Closed else Active
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: Open,
        sub0: state.sub0,
        sub1: nextSub1,
        count0: state.count0,
        count1: state.count1 + 1,
        emitted: state.emitted + 1,
        dropped: state.dropped,
        upstreamCancelled: false,
      }
    } else if (state.sub1 == Closed and not(state.recreate)) {
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: Open,
        sub0: state.sub0,
        sub1: Closed,
        count0: state.count0,
        count1: state.count1,
        emitted: state.emitted,
        dropped: state.dropped + 1,
        upstreamCancelled: false,
      }
    } else if (usedBudget(state) >= state.maxSubstreams) {
      if (state.resuming) {
        state' = {
          maxSubstreams: state.maxSubstreams,
          recreate: state.recreate,
          subTake: state.subTake,
          resuming: state.resuming,
          mode: state.mode,
          nested: state.nested,
          failedSubstreams: state.failedSubstreams,
          phase: Open,
          sub0: state.sub0,
          sub1: state.sub1,
          count0: state.count0,
          count1: state.count1,
          emitted: state.emitted,
          dropped: state.dropped + 1,
          upstreamCancelled: false,
        }
      } else {
        state' = {
          maxSubstreams: state.maxSubstreams,
          recreate: state.recreate,
          subTake: state.subTake,
          resuming: state.resuming,
          mode: state.mode,
          nested: state.nested,
          failedSubstreams: state.failedSubstreams,
          phase: FailedTooMany,
          sub0: state.sub0,
          sub1: state.sub1,
          count0: state.count0,
          count1: state.count1,
          emitted: state.emitted,
          dropped: state.dropped,
          upstreamCancelled: true,
        }
      }
    } else {
      val nextSub1 = if (state.subTake == 1) Closed else Active
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: Open,
        sub0: state.sub0,
        sub1: nextSub1,
        count0: state.count0,
        count1: state.count1 + 1,
        emitted: state.emitted + 1,
        dropped: state.dropped,
        upstreamCancelled: false,
      }
    },
    lastAction' = SendKey1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:472-493
  action sendNullKey: bool = all {
    state.phase == Open,
    if (state.resuming) {
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: Open,
        sub0: state.sub0,
        sub1: state.sub1,
        count0: state.count0,
        count1: state.count1,
        emitted: state.emitted,
        dropped: state.dropped + 1,
        upstreamCancelled: false,
      }
    } else {
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: FailedNullKey,
        sub0: state.sub0,
        sub1: state.sub1,
        count0: state.count0,
        count1: state.count1,
        emitted: state.emitted,
        dropped: state.dropped,
        upstreamCancelled: true,
      }
    },
    lastAction' = SendNullKey,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:489-495
  action sendKeyError: bool = all {
    state.phase == Open,
    if (state.resuming) {
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: Open,
        sub0: state.sub0,
        sub1: state.sub1,
        count0: state.count0,
        count1: state.count1,
        emitted: state.emitted,
        dropped: state.dropped + 1,
        upstreamCancelled: false,
      }
    } else {
      state' = {
        maxSubstreams: state.maxSubstreams,
        recreate: state.recreate,
        subTake: state.subTake,
        resuming: state.resuming,
        mode: state.mode,
        nested: state.nested,
        failedSubstreams: state.failedSubstreams,
        phase: FailedKeyError,
        sub0: state.sub0,
        sub1: state.sub1,
        count0: state.count0,
        count1: state.count1,
        emitted: state.emitted,
        dropped: state.dropped,
        upstreamCancelled: true,
      }
    },
    lastAction' = SendKeyError,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-83
  // An element of key 0 on which an operator of the open substream fails. A stopped substream fails
  // the merged stream (`StreamOfStreams.scala:214-231`), but with `to(sink)` it ends alone.
  action sendFailing0: bool = all {
    state.phase == Open,
    state.sub0 == Active,
    if (substreamResumes(state)) {
      state' = { ...state, dropped: state.dropped + 1 }
    } else if (state.mode == SinkEach) {
      state' = { ...state, sub0: Closed, failedSubstreams: state.failedSubstreams + 1 }
    } else {
      state' = { ...state, phase: FailedInSubstream, upstreamCancelled: true }
    },
    lastAction' = SendFailing0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2732-2734
  // An element that opens the substream of key 0 with a sink that cannot be materialized. `runWith` is
  // the function of a `Sink.foreach`, which is a `map` (`Sink.scala:343-344`), so the strategy of the
  // enclosing graph decides (`Ops.scala:68-80`). That of the sub-flow has no say. The upstream is not
  // cancelled, because the stage still counts the substream as open (`StreamOfStreams.scala:430-435`).
  action sendRefused0: bool = all {
    state.phase == Open,
    state.mode == SinkEach,
    state.sub0 == NotOpened,
    usedBudget(state) < state.maxSubstreams,
    if (state.resuming) {
      state' = { ...state, sub0: Refused }
    } else {
      state' = { ...state, sub0: Refused, phase: RunnerFailed }
    },
    lastAction' = SendRefused0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  // With a refused substream the stage does not complete the others at once.
  action upstreamComplete: bool = all {
    state.phase == Open,
    state.sub0 != Refused,
    state' = {
      maxSubstreams: state.maxSubstreams,
      recreate: state.recreate,
      subTake: state.subTake,
      resuming: state.resuming,
      mode: state.mode,
      nested: state.nested,
      failedSubstreams: state.failedSubstreams,
      phase: Completed,
      sub0: if (state.sub0 == Active) Closed else state.sub0,
      sub1: if (state.sub1 == Active) Closed else state.sub1,
      count0: state.count0,
      count1: state.count1,
      emitted: state.emitted,
      dropped: state.dropped,
      upstreamCancelled: false,
    },
    lastAction' = UpstreamComplete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:464
  action upstreamFail: bool = all {
    state.phase == Open,
    state' = {
      maxSubstreams: state.maxSubstreams,
      recreate: state.recreate,
      subTake: state.subTake,
      resuming: state.resuming,
      mode: state.mode,
      nested: state.nested,
      failedSubstreams: state.failedSubstreams,
      phase: FailedUpstream,
      sub0: state.sub0,
      sub1: state.sub1,
      count0: state.count0,
      count1: state.count1,
      emitted: state.emitted,
      dropped: state.dropped,
      upstreamCancelled: false,
    },
    lastAction' = UpstreamFail,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:468
  action downstreamCancel: bool = all {
    state.phase == Open,
    state.mode != SinkEach,
    state' = {
      maxSubstreams: state.maxSubstreams,
      recreate: state.recreate,
      subTake: state.subTake,
      resuming: state.resuming,
      mode: state.mode,
      nested: state.nested,
      failedSubstreams: state.failedSubstreams,
      phase: Cancelled,
      sub0: state.sub0,
      sub1: state.sub1,
      count0: state.count0,
      count1: state.count1,
      emitted: state.emitted,
      dropped: state.dropped,
      upstreamCancelled: true,
    },
    lastAction' = DownstreamCancel,
  }

  // fraktor-added: next-state relation of the contract.
  action step: bool = any {
    sendKey0,
    sendKey1,
    sendNullKey,
    sendKeyError,
    sendFailing0,
    sendRefused0,
    upstreamComplete,
    upstreamFail,
    downstreamCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:486-488
  val budgetRespected: bool =
    usedBudget(state) <= state.maxSubstreams

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:470-496
  val emittedAccounting: bool =
    state.emitted == state.count0 + state.count1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:474
  val failureCancelsUpstream: bool =
    (state.phase == FailedNullKey or state.phase == FailedKeyError or state.phase == FailedTooMany or state.phase == FailedInSubstream or state.phase == Cancelled)
      implies state.upstreamCancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:474
  val openNeverCancelsUpstream: bool =
    state.phase == Open implies not(state.upstreamCancelled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:148-157
  val zeroMaxNeverEmits: bool =
    state.maxSubstreams == 0 implies state.emitted == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:687-715
  val closedSubstreamCappedWithoutRecreation: bool =
    (not(state.recreate) and state.subTake == 1) implies (state.count0 <= 1 and state.count1 <= 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:472-493
  val nullKeyFailsWhenStopping: bool =
    (lastAction == SendNullKey and not(state.resuming))
      implies (state.phase == FailedNullKey and state.upstreamCancelled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2732-2734
  val sinkEachHidesEnclosingSupervision: bool =
    (lastAction == SendFailing0 and state.mode == SinkEach and state.nested == Unset)
      implies (state.phase == Open and state.sub0 == Closed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:229-230
  val mergeCarriesEnclosingSupervision: bool =
    (lastAction == SendFailing0 and state.mode != SinkEach and state.nested == Unset)
      implies ((state.phase == Open) iff state.resuming)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:567-568
  val nestedSupervisionWins: bool =
    (lastAction == SendFailing0 and state.nested != Unset)
      implies ((state.phase == Open and state.sub0 == Active) iff state.nested == Resumes)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:68-80
  val runnerFollowsEnclosingSupervision: bool =
    lastAction == SendRefused0
      implies (state.phase == (if (state.resuming) Open else RunnerFailed) and not(state.upstreamCancelled))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:102-715
  val invariant: bool = and {
    budgetRespected,
    emittedAccounting,
    failureCancelsUpstream,
    openNeverCancelsUpstream,
    zeroMaxNeverEmits,
    closedSubstreamCappedWithoutRecreation,
    nullKeyFailsWhenStopping,
    sinkEachHidesEnclosingSupervision,
    mergeCarriesEnclosingSupervision,
    nestedSupervisionWins,
    runnerFollowsEnclosingSupervision,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:138-146
  run mergeTwoGroupsTest = begin(2, false, 0, false, MergeAll, Unset)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(sendKey0).expect(state.emitted == 3 and state.count0 == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:148-157
  run nullKeyFailsWithIllegalArgumentTest = begin(2, false, 0, false, MergeAll, Unset)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendNullKey).expect(state.phase == FailedNullKey and state.upstreamCancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:242-317
  run keyErrorStopsAndResumesTest = begin(2, false, 0, true, MergeAll, Unset)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKeyError).expect(state.phase == Open and state.dropped == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:332-364
  run maxSubstreamsZeroResumesTest = begin(0, false, 0, true, MergeAll, Unset)
    .then(sendKey0).expect(state.phase == Open and state.emitted == 0 and state.dropped == 1 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and state.emitted == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:332-350
  run exceedingMaxSubstreamsFailsTest = begin(1, false, 0, false, MergeAll, Unset)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.phase == FailedTooMany and state.upstreamCancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:489-515
  run closedSubstreamRecreationTest = begin(2, true, 1, false, MergeAll, Unset)
    .then(sendKey0).expect(state.sub0 == Closed and state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.sub1 == Closed and state.emitted == 2 and invariant)
    .then(sendKey0).expect(state.count0 == 2 and state.emitted == 3 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:687-715
  run closedSubstreamDropsWithoutRecreationTest = begin(2, false, 1, false, MergeAll, Unset)
    .then(sendKey0).expect(state.sub0 == Closed and state.emitted == 1 and invariant)
    .then(sendKey0).expect(state.sub0 == Closed and state.dropped == 1 and state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.sub1 == Closed and state.emitted == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:102-136
  run concatSubstreamsSequentialGroupsTest = begin(2, false, 1, false, ConcatOne, Unset)
    .then(sendKey0).expect(state.sub0 == Closed and state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.sub1 == Closed and state.emitted == 2 and state.count1 == 1 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and state.emitted == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:554-685
  run sinkEachMaterializesPerSubstreamTest = begin(2, false, 0, false, SinkEach, Unset)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:222-248
  run sinkEachFailsEachSubstreamTest = begin(2, false, 0, false, SinkEach, Unset)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(upstreamFail).expect(state.phase == FailedUpstream and not(state.upstreamCancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:177-187
  run downstreamCancelCancelsUpstreamTest = begin(2, false, 0, false, MergeAll, Unset)
    .then(downstreamCancel).expect(state.phase == Cancelled and state.upstreamCancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2732-2734
  run sinkEachHidesEnclosingSupervisionTest = begin(2, false, 0, true, SinkEach, Unset)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(sendFailing0).expect(state.sub0 == Closed and state.failedSubstreams == 1 and state.phase == Open and invariant)
    .then(sendKey0).expect(state.count0 == 1 and state.dropped == 1 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:567-568
  run sinkEachKeepsNestedSupervisionTest = begin(2, false, 0, false, SinkEach, Resumes)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendFailing0).expect(state.sub0 == Active and state.failedSubstreams == 0 and invariant)
    .then(sendKey0).expect(state.count0 == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:229-230
  run mergeCarriesEnclosingSupervisionTest = begin(2, false, 0, true, MergeAll, Unset)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendFailing0).expect(state.phase == Open and state.sub0 == Active and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:567-568
  run nestedSupervisionWinsInMergeTest = begin(2, false, 0, true, MergeAll, Stops)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendFailing0).expect(state.phase == FailedInSubstream and state.upstreamCancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:68-80
  run refusedSinkKeepsRunnerWhenResumingTest = begin(2, false, 0, true, SinkEach, Stops)
    .then(sendRefused0).expect(state.phase == Open and state.sub0 == Refused and invariant)
    .then(sendKey1).expect(state.count1 == 1 and state.sub1 == Active and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:68-80
  run refusedSinkFailsRunnerWhenStoppingTest = begin(2, false, 0, false, SinkEach, Resumes)
    .then(sendKey1).expect(state.count1 == 1 and invariant)
    .then(sendRefused0).expect(state.phase == RunnerFailed and state.sub1 == Active and invariant)
}

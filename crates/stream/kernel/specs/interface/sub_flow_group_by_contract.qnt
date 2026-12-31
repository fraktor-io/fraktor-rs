// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Observable contract of `groupBy` composed through `SubFlow` (`mergeSubstreams`,
// `mergeSubstreamsWithParallelism`, `concatSubstreams`, and `to(sink)`), including zero
// `maxSubstreams`, null-key rejection (`IllegalArgumentException`), key-function failures under
// stopping and resuming supervision, closed-substream dropping vs recreation, and early
// cancellation.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2722-2751, stream/src/main/scala/org/apache/pekko/stream/scaladsl/SubFlow.scala:23-73, stream/src/main/scala/org/apache/pekko/stream/impl/SubFlowImpl.scala:21-57, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-575
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:102-715
// Differences: none.
module sub_flow_group_by_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/SubFlow.scala:40-72
  type Mode = MergeAll | ConcatOne | SinkEach

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:398-401
  type SubState = NotOpened | Active | Closed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:470-496
  type Phase = Open | Completed | FailedNullKey | FailedKeyError | FailedTooMany | FailedUpstream | Cancelled

  // fraktor-added: one flat record of observable SubFlow groupBy state.
  type State = {
    maxSubstreams: int,
    recreate: bool,
    subTake: int,
    resuming: bool,
    mode: Mode,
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
    | Begin({ maxSubstreams: int, recreate: bool, subTake: int, resuming: bool, mode: Mode })
    | SendKey0
    | SendKey1
    | SendNullKey
    | SendKeyError
    | UpstreamComplete
    | UpstreamFail
    | DownstreamCancel

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: counts substreams currently active or permanently closed against `maxSubstreams`.
  pure def usedBudget(s: State): int = {
    val u0 = if (s.sub0 == Active or (s.sub0 == Closed and not(s.recreate))) 1 else 0
    val u1 = if (s.sub1 == Active or (s.sub1 == Closed and not(s.recreate))) 1 else 0
    u0 + u1
  }

  // fraktor-added: initial state for a configured `groupBy` SubFlow run.
  pure def initial(maxSubstreams: int, recreate: bool, subTake: int, resuming: bool, mode: Mode): State = {
    maxSubstreams: maxSubstreams,
    recreate: recreate,
    subTake: subTake,
    resuming: resuming,
    mode: mode,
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
  action begin(maxSubstreams: int, recreate: bool, subTake: int, resuming: bool, mode: Mode): bool = all {
    state' = initial(maxSubstreams, recreate, subTake, resuming, mode),
    lastAction' = Begin({
      maxSubstreams: maxSubstreams,
      recreate: recreate,
      subTake: subTake,
      resuming: resuming,
      mode: mode,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2722-2751
  action init: bool = {
    nondet maxSubstreams = Set(0, 1, 2).oneOf()
    nondet recreate = Set(false, true).oneOf()
    nondet subTake = Set(0, 1).oneOf()
    nondet resuming = Set(false, true).oneOf()
    nondet mode = Set(MergeAll, ConcatOne, SinkEach).oneOf()
    begin(maxSubstreams, recreate, subTake, resuming, mode)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:475-489
  action sendKey0: bool = all {
    state.phase == Open,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:426-431
  action upstreamComplete: bool = all {
    state.phase == Open,
    state' = {
      maxSubstreams: state.maxSubstreams,
      recreate: state.recreate,
      subTake: state.subTake,
      resuming: state.resuming,
      mode: state.mode,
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
    (state.phase == FailedNullKey or state.phase == FailedKeyError or state.phase == FailedTooMany or state.phase == Cancelled)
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:102-715
  val invariant: bool = and {
    budgetRespected,
    emittedAccounting,
    failureCancelsUpstream,
    openNeverCancelsUpstream,
    zeroMaxNeverEmits,
    closedSubstreamCappedWithoutRecreation,
    nullKeyFailsWhenStopping,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:138-146
  run mergeTwoGroupsTest = begin(2, false, 0, false, MergeAll)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(sendKey0).expect(state.emitted == 3 and state.count0 == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:148-157
  run nullKeyFailsWithIllegalArgumentTest = begin(2, false, 0, false, MergeAll)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendNullKey).expect(state.phase == FailedNullKey and state.upstreamCancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:242-317
  run keyErrorStopsAndResumesTest = begin(2, false, 0, true, MergeAll)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKeyError).expect(state.phase == Open and state.dropped == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:332-364
  run maxSubstreamsZeroResumesTest = begin(0, false, 0, true, MergeAll)
    .then(sendKey0).expect(state.phase == Open and state.emitted == 0 and state.dropped == 1 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and state.emitted == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:332-350
  run exceedingMaxSubstreamsFailsTest = begin(1, false, 0, false, MergeAll)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.phase == FailedTooMany and state.upstreamCancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:489-515
  run closedSubstreamRecreationTest = begin(2, true, 1, false, MergeAll)
    .then(sendKey0).expect(state.sub0 == Closed and state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.sub1 == Closed and state.emitted == 2 and invariant)
    .then(sendKey0).expect(state.count0 == 2 and state.emitted == 3 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:687-715
  run closedSubstreamDropsWithoutRecreationTest = begin(2, false, 1, false, MergeAll)
    .then(sendKey0).expect(state.sub0 == Closed and state.emitted == 1 and invariant)
    .then(sendKey0).expect(state.sub0 == Closed and state.dropped == 1 and state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.sub1 == Closed and state.emitted == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:102-136
  run concatSubstreamsSequentialGroupsTest = begin(2, false, 1, false, ConcatOne)
    .then(sendKey0).expect(state.sub0 == Closed and state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.sub1 == Closed and state.emitted == 2 and state.count1 == 1 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and state.emitted == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:554-685
  run sinkEachMaterializesPerSubstreamTest = begin(2, false, 0, false, SinkEach)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(upstreamComplete).expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:222-248
  run sinkEachFailsEachSubstreamTest = begin(2, false, 0, false, SinkEach)
    .then(sendKey0).expect(state.emitted == 1 and invariant)
    .then(sendKey1).expect(state.emitted == 2 and invariant)
    .then(upstreamFail).expect(state.phase == FailedUpstream and not(state.upstreamCancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:177-187
  run downstreamCancelCancelsUpstreamTest = begin(2, false, 0, false, MergeAll)
    .then(downstreamCancel).expect(state.phase == Cancelled and state.upstreamCancelled and invariant)
}

// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of BidiFlow independent channels and
// CoupledTerminationBidi bidirectional termination propagation
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:23-325
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/CoupledTerminationFlow.scala:21-51
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:932-955
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:247-330,650-715
module bidi_coupled_flow {
  // Whether termination is coupled (CoupledTerminationBidi) or independent (standard BidiFlow)
  var coupled: bool

  // Channel states: 0 = Open, 1 = Completed, 2 = Failed, 3 = Cancelled
  // Note: On normal downstream cancel in CoupledTerminationBidi (cancelStage(NoMoreElementsNeeded)),
  // the cancelled channel's input is cancelled (3) while the opposite channel's output is completed (1)
  // and its input is cancelled (GraphStage.scala:932-955, CoupledTerminationFlowSpec).
  var ch1State: int
  var ch2State: int

  // Overall stage state: 0 = Running, 1 = Completed, 2 = Failed
  var stageState: int

  // Structural independence tracking (records last acted channel and prior opposite state)
  // lastActor: 0 = none, 1 = ch1, 2 = ch2
  var lastActor: int
  var prevOtherState: int

  action init: bool = all {
    nondet c = oneOf(Set(false, true))
    all {
      coupled' = c,
      ch1State' = 0,
      ch2State' = 0,
      stageState' = 0,
      lastActor' = 0,
      prevOtherState' = 0,
    }
  }

  // CoupledTerminationFlow.scala:35, BidiFlow.scala:23 — ch1 upstream finishes.
  action ch1Complete: bool = all {
    stageState == 0,
    ch1State == 0,
    coupled' = coupled,
    ch1State' = 1,
    ch2State' = if (coupled) 1 else ch2State,
    stageState' = if (coupled or ch2State != 0) 1 else 0,
    lastActor' = 1,
    prevOtherState' = ch2State,
  }

  // CoupledTerminationFlow.scala:36 — ch1 upstream fails.
  action ch1Fail: bool = all {
    stageState == 0,
    ch1State == 0,
    coupled' = coupled,
    ch1State' = 2,
    ch2State' = if (coupled) 2 else ch2State,
    stageState' = if (coupled or ch2State != 0) 2 else 0,
    lastActor' = 1,
    prevOtherState' = ch2State,
  }

  // CoupledTerminationFlow.scala:34, GraphStage.scala:932-955 — ch1 downstream cancels normally:
  // cancels ch1 (3) and when coupled completes remaining output on ch2 (1) and terminates stage (1).
  action ch1Cancel: bool = all {
    stageState == 0,
    ch1State == 0,
    coupled' = coupled,
    ch1State' = 3,
    ch2State' = if (coupled) 1 else ch2State,
    stageState' = if (coupled or ch2State != 0) 1 else 0,
    lastActor' = 1,
    prevOtherState' = ch2State,
  }

  // CoupledTerminationFlow.scala:44 — ch2 upstream finishes.
  action ch2Complete: bool = all {
    stageState == 0,
    ch2State == 0,
    coupled' = coupled,
    ch1State' = if (coupled) 1 else ch1State,
    ch2State' = 1,
    stageState' = if (coupled or ch1State != 0) 1 else 0,
    lastActor' = 2,
    prevOtherState' = ch1State,
  }

  // CoupledTerminationFlow.scala:45 — ch2 upstream fails.
  action ch2Fail: bool = all {
    stageState == 0,
    ch2State == 0,
    coupled' = coupled,
    ch1State' = if (coupled) 2 else ch1State,
    ch2State' = 2,
    stageState' = if (coupled or ch1State != 0) 2 else 0,
    lastActor' = 2,
    prevOtherState' = ch1State,
  }

  // CoupledTerminationFlow.scala:43, GraphStage.scala:932-955 — ch2 downstream cancels normally:
  // cancels ch2 (3) and when coupled completes remaining output on ch1 (1) and terminates stage (1).
  action ch2Cancel: bool = all {
    stageState == 0,
    ch2State == 0,
    coupled' = coupled,
    ch1State' = if (coupled) 1 else ch1State,
    ch2State' = 3,
    stageState' = if (coupled or ch1State != 0) 1 else 0,
    lastActor' = 2,
    prevOtherState' = ch1State,
  }

  action idle: bool = all {
    coupled' = coupled,
    ch1State' = ch1State,
    ch2State' = ch2State,
    stageState' = stageState,
    lastActor' = 0,
    prevOtherState' = 0,
  }

  action step: bool = any {
    ch1Complete,
    ch1Fail,
    ch1Cancel,
    ch2Complete,
    ch2Fail,
    ch2Cancel,
    idle,
  }

  // --- Invariants ---

  // Structural check: an uncoupled action on one channel must leave the opposite channel state unchanged.
  val uncoupledChannelsStayIndependent =
    ((not(coupled) and lastActor == 1) implies (ch2State == prevOtherState)) and
    ((not(coupled) and lastActor == 2) implies (ch1State == prevOtherState))

  val coupledAnyCompleteCompletesBoth =
    (coupled and ((ch1State == 1 and ch2State != 3) or (ch2State == 1 and ch1State != 3))) implies
      (stageState == 1 and ch1State == 1 and ch2State == 1)

  // Fail propagates failure (2) to both channels; normal downstream cancel (3) completes opposite output (1).
  val coupledAnyFailOrCancelPropagates =
    ((coupled and (ch1State == 2 or ch2State == 2)) implies (stageState == 2 and ch1State == 2 and ch2State == 2)) and
    ((coupled and ch1State == 3) implies (stageState == 1 and ch2State == 1)) and
    ((coupled and ch2State == 3) implies (stageState == 1 and ch1State == 1))

  val invariant = and {
    uncoupledChannelsStayIndependent,
    coupledAnyCompleteCompletesBoth,
    coupledAnyFailOrCancelPropagates,
  }

  // --- Broken actions for negative-control verification ---

  // Corrupts ch2State during an uncoupled ch1 operation (no flag manipulation).
  action bugUncoupledKillsOtherChannel: bool = all {
    not(coupled),
    stageState == 0,
    ch1State == 0,
    ch2State == 0,
    coupled' = false,
    ch1State' = 1,
    ch2State' = 1,
    stageState' = 1,
    lastActor' = 1,
    prevOtherState' = ch2State,
  }

  action bugCoupledLeavesOtherChannelOpenOnComplete: bool = all {
    coupled,
    stageState == 0,
    ch1State == 0,
    ch2State == 0,
    coupled' = true,
    ch1State' = 1,
    ch2State' = 0,
    stageState' = 0,
    lastActor' = 1,
    prevOtherState' = ch2State,
  }

  action bugCoupledSwallowsCancel: bool = all {
    coupled,
    stageState == 0,
    ch2State == 0,
    coupled' = true,
    ch1State' = ch1State,
    ch2State' = 3,
    stageState' = 0,
    lastActor' = 2,
    prevOtherState' = ch1State,
  }

  action mutantStep: bool = any { step, bugCoupledLeavesOtherChannelOpenOnComplete }

  action initMode(c: bool): bool = all {
    coupled' = c, ch1State' = 0, ch2State' = 0, stageState' = 0, lastActor' = 0, prevOtherState' = 0,
  }

  // --- Positive witness runs ---

  run uncoupledBidiIndependentChannelsTest =
    initMode(false)
      .then(ch1Complete)
      .then(ch2Complete)
      .expect(invariant and stageState == 1)

  run coupledCompletePropagatesTest =
    initMode(true)
      .then(ch1Complete)
      .expect(invariant and ch2State == 1 and stageState == 1)

  run coupledFailPropagatesTest =
    initMode(true)
      .then(ch1Fail)
      .expect(invariant and ch2State == 2 and stageState == 2)

  run coupledCancelCompletesOppositeOutputTest =
    initMode(true)
      .then(ch2Cancel)
      .then(idle)
      .expect(invariant and ch1State == 1 and ch2State == 3 and stageState == 1)

  run uncoupledFailAndCancelIndependentTest =
    initMode(false)
      .then(ch1Cancel)
      .then(ch2Fail)
      .expect(invariant and ch1State == 3 and ch2State == 2 and stageState == 2)

  // --- Negative-control runs ---

  run bugUncoupledKillsOtherChannelTest =
    initMode(false)
      .then(bugUncoupledKillsOtherChannel)
      .expect(not(uncoupledChannelsStayIndependent) and not(invariant))

  run bugCoupledLeavesOtherChannelOpenOnCompleteTest =
    initMode(true)
      .then(bugCoupledLeavesOtherChannelOpenOnComplete)
      .expect(not(coupledAnyCompleteCompletesBoth) and not(invariant))

  run bugCoupledSwallowsCancelTest =
    initMode(true)
      .then(bugCoupledSwallowsCancel)
      .expect(not(coupledAnyFailOrCancelPropagates) and not(invariant))
}

// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the four neighbours of `KillSwitches.singleBidi` see: each way ends for itself, and the switch
// ends the ways that are still open.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:62-81, stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:104-142
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowKillSwitchSpec.scala:31-56
// Differences: none.
//
// The receivers always ask for more. The spec of Pekko has only the flow of the switch, so the runs of the
// two ways come from the stage.
module kill_switch_bidi_contract {
  // fraktor-added: bound of the elements of each way in one run of the model.
  pure val MAX_ELEMENTS = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-137
  type Sender = Sending | Ended | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-137
  type Receiver = Receiving | Left | Completed | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-137
  type Way = { asked: bool, sender: Sender, got: int, receiver: Receiver }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:77-80
  type Signal = Unset | ShutDown | Aborted

  // fraktor-added: the two ways, compared after every step of a replay.
  type Seen = { down: Way, up: Way }

  // fraktor-added: the ways, the signal, and whether it is on its way to the stage or was heard there.
  type State = { seen: Seen, signal: Signal, pending: bool, heard: bool }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | DownGives | DownCompletes | DownFails | DownLeaves
    | UpGives | UpCompletes | UpFails | UpLeaves
    | SwitchShutsDown
    | SwitchAborts
    | StageHears
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-137
  pure val initial: State = {
    seen: {
      down: { asked: true, sender: Sending, got: 0, receiver: Receiving },
      up: { asked: true, sender: Sending, got: 0, receiver: Receiving },
    },
    signal: Unset, pending: false, heard: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:123-126
  pure def given(w: Way): Way = { ...w, got: w.got + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:124
  pure def completed(w: Way): Way = { ...w, asked: false, sender: Ended, receiver: Completed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:125
  pure def failed(w: Way): Way = { ...w, asked: false, sender: Ended, receiver: Failed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:127
  pure def left(w: Way): Way = { ...w, asked: false, sender: Cancelled, receiver: Left }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:77-80
  pure def cut(w: Way, signal: Signal): Way =
    if (w.sender == Sending)
      { ...w, asked: false, sender: Cancelled, receiver: if (signal == Aborted) Failed else Completed }
    else w

  // fraktor-added: a stage without an open port is gone, and nothing is on its way to it.
  pure def settled(s: State): State =
    { ...s, pending: s.pending and (s.seen.down.sender == Sending or s.seen.up.sender == Sending) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-128
  pure def withDown(s: State, w: Way): State = settled({ ...s, seen: { ...s.seen, down: w } })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:130-137
  pure def withUp(s: State, w: Way): State = settled({ ...s, seen: { ...s.seen, up: w } })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:67-74
  pure def signalled(s: State, signal: Signal): State = settled({ ...s, signal: signal, pending: true })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:77-80
  pure def heardBy(s: State): State = { ...s, pending: false, heard: true,
    seen: { down: cut(s.seen.down, s.signal), up: cut(s.seen.up, s.signal) } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-137
  pure def cutFromInside(w: Way): bool = w.sender == Cancelled and w.receiver != Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:119
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:123
  action downGives: bool = all {
    state.seen.down.sender == Sending, state.seen.down.got < MAX_ELEMENTS,
    state' = withDown(state, given(state.seen.down)), lastAction' = DownGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:124
  action downCompletes: bool = all {
    state.seen.down.sender == Sending,
    state' = withDown(state, completed(state.seen.down)), lastAction' = DownCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:125
  action downFails: bool = all {
    state.seen.down.sender == Sending,
    state' = withDown(state, failed(state.seen.down)), lastAction' = DownFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:127
  action downLeaves: bool = all {
    state.seen.down.sender == Sending,
    state' = withDown(state, left(state.seen.down)), lastAction' = DownLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:132
  action upGives: bool = all {
    state.seen.up.sender == Sending, state.seen.up.got < MAX_ELEMENTS,
    state' = withUp(state, given(state.seen.up)), lastAction' = UpGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:133
  action upCompletes: bool = all {
    state.seen.up.sender == Sending,
    state' = withUp(state, completed(state.seen.up)), lastAction' = UpCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:134
  action upFails: bool = all {
    state.seen.up.sender == Sending,
    state' = withUp(state, failed(state.seen.up)), lastAction' = UpFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:136
  action upLeaves: bool = all {
    state.seen.up.sender == Sending,
    state' = withUp(state, left(state.seen.up)), lastAction' = UpLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:78
  action switchShutsDown: bool = all {
    state.signal == Unset,
    state' = signalled(state, ShutDown), lastAction' = SwitchShutsDown,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:79
  action switchAborts: bool = all {
    state.signal == Unset,
    state' = signalled(state, Aborted), lastAction' = SwitchAborts,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:72
  action stageHears: bool = all {
    state.pending,
    state' = heardBy(state), lastAction' = StageHears,
  }

  // fraktor-added: terminal stutter once both ways have ended and the switch has been used, so that Apalache
  // reports no deadlock there.
  action idle: bool = all {
    state.seen.down.sender != Sending, state.seen.up.sender != Sending,
    state.signal != Unset, not(state.pending),
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    downGives, downCompletes, downFails, downLeaves, upGives, upCompletes, upFails, upLeaves,
    switchShutsDown, switchAborts, stageHears, idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-137
  val aWayEndsForItself: bool = (cutFromInside(state.seen.down) or cutFromInside(state.seen.up)) implies state.heard

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:77-80
  val theSwitchEndsBothWays: bool =
    state.heard implies (state.seen.down.sender != Sending and state.seen.up.sender != Sending)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:77-80
  val theSignalNamesTheEnd: bool = Set(state.seen.down, state.seen.up).forall(w =>
    cutFromInside(w) implies (if (state.signal == Aborted) w.receiver == Failed else w.receiver == Completed))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:67-74
  val anOpenStageIsTold: bool =
    (state.signal != Unset and not(state.heard)) implies
      (state.pending or (state.seen.down.sender != Sending and state.seen.up.sender != Sending))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-137
  val invariant: bool = and {
    aWayEndsForItself,
    theSwitchEndsBothWays,
    theSignalNamesTheEnd,
    anOpenStageIsTold,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:121-137
  run bothWaysPassElementsTest = init
    .then(downGives).then(upGives).then(downGives)
    .expect(state.seen.down.got == 2 and state.seen.up.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:78
  run shutdownEndsBothWaysTest = init
    .then(downGives).then(switchShutsDown).then(upGives).then(stageHears)
    .expect(state.seen.down.receiver == Completed and state.seen.up.receiver == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:79
  run abortFailsBothWaysTest = init
    .then(upGives).then(switchAborts).then(stageHears)
    .expect(state.seen.down.receiver == Failed and state.seen.up.receiver == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:124
  run completionLeavesTheOtherWayTest = init
    .then(downCompletes).then(upGives)
    .expect(state.seen.down.receiver == Completed and state.seen.up.got == 1 and invariant)
    .then(switchAborts).then(stageHears)
    .expect(state.seen.down.receiver == Completed and state.seen.up.receiver == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:134
  run failureLeavesTheOtherWayTest = init
    .then(upFails).then(downGives)
    .expect(state.seen.up.receiver == Failed and state.seen.down.got == 1 and invariant)
    .then(switchShutsDown).then(stageHears)
    .expect(state.seen.up.receiver == Failed and state.seen.down.receiver == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:127
  run cancellationLeavesTheOtherWayTest = init
    .then(downLeaves).then(upGives)
    .expect(state.seen.down.sender == Cancelled and state.seen.up.got == 1 and invariant)
    .then(upLeaves).expect(state.seen.up.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:133
  run signalAfterBothWaysEndedTest = init
    .then(downFails).then(upCompletes).then(switchAborts)
    .expect(not(state.pending) and state.seen.up.receiver == Completed and invariant)

  // fraktor-added: both ways end while the signal is on its way, and the stage does not hear it.
  run waysEndBeforeTheSignalIsHeardTest = init
    .then(switchAborts).then(upLeaves).then(downCompletes)
    .expect(not(state.pending) and state.seen.down.receiver == Completed and invariant)

  // fraktor-added: the stage has heard the signal and is gone, and nothing changes any more.
  run restsAfterTheSignalIsHeardTest = init
    .then(downGives).then(switchShutsDown).then(stageHears).then(idle)
    .expect(state.seen.down.receiver == Completed and state.seen.up.receiver == Completed and invariant)

  // fraktor-added: both ways ended for themselves, and a later signal changes nothing any more.
  run restsAfterALateSignalTest = init
    .then(downFails).then(upCompletes).then(switchAborts).then(idle)
    .expect(state.seen.down.receiver == Failed and state.seen.up.receiver == Completed and invariant)
}

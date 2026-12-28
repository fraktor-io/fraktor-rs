// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the effects of a command handler do to an aggregate that keeps one durable state.
//
// The handler counts: an empty aggregate is 0. A numbered command goes to the user stash while the
// aggregate is empty and the gate is closed. Behind the open gate it stores 1 in an empty aggregate,
// and otherwise only notes its number. The model settles after each step: what one input starts has
// ended, except a store call, which waits for the next step. A row of digits holds the numbers of
// commands, oldest first.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/Effect.scala:36-113, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehavior.scala:58-117, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:131-263, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:277-407, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:51-105, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-179
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorReplySpec.scala:104-226, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateRevisionSpec.scala:97-234
// Differences: none.
module durable_state_behavior_contract {
  // fraktor-added: bound of the numbered commands in one run.
  pure val MAX_COMMANDS = 2

  // fraktor-added: bound of the revisions in one run.
  pure val MAX_REVISION = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:46-49
  type Phase = Loading | Handling | Persisting | Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/Effect.scala:137-180
  type FollowUp = Nothing | Reply | StopThenRun

  // fraktor-added: one record. `visible` is what handlers get, `stored` and `revision` are what the
  // store holds, `written` and `proposed` belong to the open write, and `writer` is the number of the
  // command that asked for it. `reply` and `replied` are the state and the revision that the last
  // follow-up saw, `ranAfterStop` is the state that a callback behind a stop saw, and `seen` is the
  // state that the last signal saw.
  type State = {
    phase: Phase,
    visible: int,
    stored: int,
    revision: int,
    written: int,
    proposed: int,
    followUp: FollowUp,
    writer: int,
    gateOpen: bool,
    sent: int,
    waiting: int,
    held: int,
    handled: int,
    lost: int,
    dead: int,
    reply: int,
    replied: int,
    ranAfterStop: int,
    seen: int,
    stopping: bool,
  }

  // fraktor-added: the input that a replay gives to the actor or to its store.
  type Action = Init | Load | Arrive | OpenGate | Write | Delete | Quit | Signal | Commit | FailWrite | Poison | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehavior.scala:58-64
  pure val initial: State = {
    phase: Loading, visible: 0, stored: 0, revision: 0, written: 0, proposed: 0, followUp: Nothing, writer: 0,
    gateOpen: false, sent: 0, waiting: 0, held: 0, handled: 0, lost: 0, dead: 0, reply: 0, replied: 0,
    ranAfterStop: 0, seen: 0, stopping: false,
  }

  // fraktor-added: joins two rows of command numbers, of which the second has at most two.
  pure def joined(row: int, later: int): int =
    if (later == 0) row else if (later < 10) row * 10 + later else row * 100 + later

  // fraktor-added: the oldest command of a row of at most two.
  pure def oldest(row: int): int = if (row < 10) row else row / 10

  // fraktor-added: a row of at most two without its oldest command.
  pure def younger(row: int): int = if (row < 10) 0 else row % 10

  // fraktor-added: the commands of a row of at most two.
  pure def commandsOf(row: int): Set[int] = Set(oldest(row), younger(row)).exclude(Set(0))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:200-223
  pure def beginWrite(s: State, value: int, after: FollowUp, number: int): State = {
    ...s, phase: Persisting, written: value, proposed: s.revision + 1, followUp: after, writer: number,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:374-389
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:164-168
  pure def rested(s: State): State =
    if (s.stopping) { ...s, phase: Stopped, held: 0 } else { ...s, phase: Handling }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:77-105
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:147-172
  pure def settle(s: State): State = {
    val released = if (s.gateOpen) s.held else 0
    val queue = joined(released, s.waiting)
    if (s.visible > 0) rested({ ...s, handled: joined(s.handled, queue), held: s.held - released, waiting: 0 })
    else if (not(s.gateOpen)) rested({ ...s, held: joined(s.held, s.waiting), waiting: 0 })
    else if (queue == 0) rested(s)
    else if (released != 0) beginWrite({ ...s, held: younger(s.held) }, 1, Reply, oldest(s.held))
    else beginWrite({ ...s, waiting: younger(s.waiting) }, 1, Reply, oldest(s.waiting))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-350
  pure def committed(s: State): State = {
    ...s, visible: s.written, stored: s.written, revision: s.proposed, written: 0, proposed: 0,
    followUp: Nothing, writer: 0, handled: joined(s.handled, s.writer),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:374-407
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:77-90
  pure def stopped(s: State): State = {
    ...s, phase: Stopped, ranAfterStop: s.visible, dead: oldest(s.waiting), waiting: 0, held: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:374-407
  pure def confirmed(s: State): State = {
    val changed = { ...committed(s), reply: s.written, replied: s.proposed }
    if (s.followUp == StopThenRun) stopped(changed) else settle(changed)
  }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehavior.scala:58-64
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:162-202
  action load: bool = all { state.phase == Loading, take(Load, settle({ ...state, visible: state.stored })) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/Effect.scala:76-77
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:257-259
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:311-319
  action arrive: bool = all {
    state.phase != Stopped,
    not(state.stopping),
    state.sent < MAX_COMMANDS,
    val changed = { ...state, sent: state.sent + 1, waiting: joined(state.waiting, state.sent + 1) }
    take(Arrive, if (state.phase == Handling) settle(changed) else changed),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/Effect.scala:88-89
  action openGate: bool = all {
    state.phase == Handling,
    not(state.gateOpen),
    take(OpenGate, settle({ ...state, gateOpen: true })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/Effect.scala:36
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/Effect.scala:170-171
  action write: bool = all {
    state.phase == Handling,
    state.revision < MAX_REVISION,
    take(Write, beginWrite(state, state.visible + 1, Reply, 0)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/Effect.scala:43
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:215-223
  action delete: bool = all {
    state.phase == Handling,
    state.visible > 0,
    state.revision < MAX_REVISION,
    take(Delete, beginWrite(state, 0, Reply, 0)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/scaladsl/Effect.scala:147
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:391-407
  action quit: bool = all {
    state.phase == Handling,
    state.revision < MAX_REVISION,
    take(Quit, beginWrite(state, state.visible + 1, StopThenRun, 0)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:122-129
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-365
  action signal: bool = all {
    state.phase.in(Set(Handling, Persisting)),
    take(Signal, { ...state, seen: state.visible }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-350
  action commit: bool = all { state.phase == Persisting, take(Commit, confirmed(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:334-355
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-106
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:127-179
  action failWrite: bool = all {
    state.phase == Persisting,
    state.writer != 0,
    state.lost == 0,
    take(FailWrite, {
      ...state, phase: Loading, written: 0, proposed: 0, followUp: Nothing, writer: 0, lost: state.writer,
      stopping: false, held: state.held,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:122-125
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-361
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:112-115
  action poison: bool = all {
    state.phase != Stopped,
    not(state.stopping),
    take(Poison, if (state.phase == Handling) rested({ ...state, stopping: true }) else { ...state, stopping: true }),
  }

  // fraktor-added: a stopped actor stays as it is.
  action rest: bool = all { state.phase == Stopped, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    load, arrive, openGate, write, delete, quit, signal, commit, failWrite, poison, rest,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-350
  val sideEffectsRunOnceTheStoreHasTheState: bool = state.replied == state.revision

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:277-280
  val signalsSeeTheConfirmedState: bool =
    state.phase.in(Set(Handling, Persisting)) implies state.visible == state.stored

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-106
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:92-105
  val stashedCommandsSurviveAFailedWrite: bool = state.phase != Stopped implies
    Set(state.handled, state.writer, state.held, state.waiting).map(row => commandsOf(row)).flatten()
      == 1.to(MAX_COMMANDS).filter(number => number <= state.sent and number != state.lost)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:374-407
  val aStopOutlivesLaterSideEffects: bool = state.ranAfterStop != 0 implies state.phase == Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:385-388
  val stopsAfterTheReleasedCommands: bool = state.phase == Stopped implies (state.held == 0 and state.waiting == 0)

  // fraktor-added: joint safety property.
  val invariant: bool = and {
    sideEffectsRunOnceTheStoreHasTheState,
    signalsSeeTheConfirmedState,
    stashedCommandsSurviveAFailedWrite,
    aStopOutlivesLaterSideEffects,
    stopsAfterTheReleasedCommands,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorReplySpec.scala:189-202
  run replyTest = init.then(load).then(write).then(signal).then(arrive).then(commit).then(delete).then(signal)
    .then(commit).then(signal).then(poison)
    .expect(state.phase == Stopped and state.handled == 1 and state.revision == 2 and state.seen == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateRevisionSpec.scala:124-142
  run releaseTest = init.then(arrive).then(load).then(arrive).then(openGate).then(commit).then(write).then(commit)
    .expect(state.handled == 12 and state.reply == 2 and state.revision == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-106
  run restartTest = init.then(load).then(arrive).then(arrive).then(openGate).then(failWrite).then(load).then(commit)
    .expect(state.lost == 1 and state.handled == 2 and state.revision == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-365
  run restartSignalTest = init.then(load).then(arrive).then(arrive).then(openGate).then(failWrite).then(load)
    .then(signal).expect(state.writer == 2 and state.seen == 0 and state.revision == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:190-191
  run poisonTest = init.then(load).then(arrive).then(arrive).then(openGate).then(failWrite).then(poison).then(load)
    .then(commit).expect(state.phase == Stopped and state.handled == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorReplySpec.scala:106-112
  run quitTest = init.then(load).then(write).then(commit).then(quit).then(arrive).then(commit)
    .expect(state.phase == Stopped and state.ranAfterStop == 2 and state.dead == 1 and invariant)
}

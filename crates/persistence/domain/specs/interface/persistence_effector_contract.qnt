// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The phase of a persistence effector, `EffectorPhase`: which event moves it, and
// what happens to a command that arrives in it. A stop that is requested during a
// recovery or a write takes effect when that work completes.
//
// Commands that already wait in the stash are not part of the phase. The caller of
// `on_command` counts them.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:226-235, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-331, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:287-294, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-766, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:882-890, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:43-72
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:480-509, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:743-790
// Differences: none.
module persistence_effector_contract {
  // fraktor-added: a third command finds the stash full.
  pure val STASH_CAPACITY = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:86-89
  type Phase = Recovering | Ready | Persisting | Stopping | Stopped

  // fraktor-added: names what moves the phase.
  type Event = RecoveryCompleted | PersistStarted | PersistCompleted | StopRequested | Terminated

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:43-72
  type Decision = NoCommand | Handle | Stash | Overflow | Discard

  // fraktor-added: the phase, the phase before the latest step, the answer to that step, and what was ever seen.
  type State = {
    phase: Phase,
    before: Phase,
    stopRequested: bool,
    stashed: int,
    decision: Decision,
    accepted: bool,
    stopAsked: bool,
    everStopped: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Init | TakeEvent({ event: Event }) | TakeCommand

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step and its event for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RequestingRecoveryPermit.scala:78
  pure val initial: State = {
    phase: Recovering,
    before: Recovering,
    stopRequested: false,
    stashed: 0,
    decision: NoCommand,
    accepted: true,
    stopAsked: false,
    everStopped: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:884
  pure def inFlight(phase: Phase): bool = phase == Recovering or phase == Persisting

  // fraktor-added: the state after a legal event.
  pure def moved(s: State, phase: Phase, stopRequested: bool): State = {
    ...s,
    phase: phase,
    before: s.phase,
    stopRequested: stopRequested,
    decision: NoCommand,
    accepted: true,
    everStopped: s.everStopped or phase == Stopped,
  }

  // fraktor-added: an illegal event changes nothing but the answer.
  pure def refused(s: State): State = { ...s, before: s.phase, decision: NoCommand, accepted: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:307-331
  pure def completed(s: State): State = moved(s, if (s.stopRequested) Stopping else Ready, false)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:882-890
  pure def stopAfterWork(s: State): State = {
    val asked = { ...s, stopAsked: true }
    if (inFlight(s.phase)) moved(asked, s.phase, true)
    else if (s.phase == Stopped) refused(s)
    else moved(asked, Stopping, false)
  }

  // fraktor-added: the transition table of the phase.
  pure def afterEvent(s: State, event: Event): State =
    match event {
      | RecoveryCompleted => if (s.phase == Recovering) completed(s) else refused(s)
      | PersistStarted => if (s.phase == Ready) moved(s, Persisting, false) else refused(s)
      | PersistCompleted => if (s.phase == Persisting) completed(s) else refused(s)
      | StopRequested => stopAfterWork(s)
      | Terminated => if (s.phase == Stopping) moved(s, Stopped, false) else refused(s)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:758-766
  pure def decide(s: State): Decision =
    if (s.phase == Ready) Handle
    else if (inFlight(s.phase) and not(s.stopRequested)) {
      if (s.stashed < STASH_CAPACITY) Stash else Overflow
    }
    else Discard

  // fraktor-added: the state after a command that was answered with `decision`.
  pure def answered(s: State, decision: Decision): State = {
    ...s,
    before: s.phase,
    stashed: if (decision == Stash) s.stashed + 1 else s.stashed,
    decision: decision,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RequestingRecoveryPermit.scala:78
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: one event reaches the effector.
  action takeEvent(event: Event): bool = all {
    state' = afterEvent(state, event),
    lastAction' = TakeEvent({ event: event }),
  }

  // fraktor-added: nondeterministic wrapper for takeEvent in step.
  action stepEvent: bool = {
    nondet event = Set(RecoveryCompleted, PersistStarted, PersistCompleted, StopRequested, Terminated).oneOf()
    takeEvent(event)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:226-235
  action takeCommand: bool = all {
    state' = answered(state, decide(state)),
    lastAction' = TakeCommand,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { stepEvent, takeCommand }

  // fraktor-added: negative control, a completed write forgets the requested stop.
  action mutantCompletionDropsStop: bool = all {
    state.phase == Persisting,
    state' = moved(state, Ready, false),
    lastAction' = TakeEvent({ event: PersistCompleted }),
  }

  // fraktor-added: negative control, a command is stashed after a stop was requested.
  action mutantStashWhileStopping: bool = all {
    state' = answered(state, Stash),
    lastAction' = TakeCommand,
  }

  // fraktor-added: negative control, a terminated effector takes an event.
  action mutantStoppedTakesEvent: bool = all {
    state.phase == Stopped,
    state' = moved(state, Ready, false),
    lastAction' = TakeEvent({ event: RecoveryCompleted }),
  }

  // fraktor-added: negative control, a command is stashed beyond the capacity.
  action mutantOverflowStashes: bool = all {
    state.stashed == STASH_CAPACITY,
    state' = answered(state, Stash),
    lastAction' = TakeCommand,
  }

  // fraktor-added: negative control, a write starts during a recovery, during another write, or in an effector that stops.
  action mutantPersistOutsideReady: bool = all {
    state.phase != Ready,
    state' = moved(state, Persisting, false),
    lastAction' = TakeEvent({ event: PersistStarted }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:717-765
  val writeStartsOnlyWhenReady: bool =
    (lastAction == TakeEvent({ event: PersistStarted }) and state.accepted) implies state.before == Ready

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:737-740
  val stoppedIsTerminal: bool = state.everStopped implies state.phase == Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:743-790
  val stopIsNeverLost: bool = state.stopAsked implies state.phase != Ready

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:287-290
  val stopWaitsOnlyForInFlightWork: bool = state.stopRequested implies inFlight(state.phase)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  val stashIsBounded: bool = and {
    state.stashed <= STASH_CAPACITY,
    state.decision == Stash implies (inFlight(state.phase) and not(state.stopRequested)),
  }

  // fraktor-added: conjunction of the invariants of the phase.
  val invariant: bool = and {
    writeStartsOnlyWhenReady,
    stoppedIsTerminal,
    stopIsNeverLost,
    stopWaitsOnlyForInFlightWork,
    stashIsBounded,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:480-509
  run recoverThenPersistTest =
    init
      .then(takeCommand).expect(invariant and state.decision == Stash and state.stashed == 1)
      .then(takeEvent(RecoveryCompleted))
      .then(takeCommand).expect(invariant and state.phase == Ready and state.decision == Handle)
      .then(takeEvent(PersistStarted))
      .then(takeCommand).expect(invariant and state.phase == Persisting and state.decision == Stash and state.stashed == 2)
      .then(takeEvent(PersistCompleted)).expect(invariant and state.phase == Ready and state.accepted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  run fullStashOverflowsTest =
    init
      .then(takeCommand)
      .then(takeCommand)
      .then(takeCommand).expect(invariant and state.decision == Overflow and state.stashed == STASH_CAPACITY)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:755-769
  run stopDuringRecoveryTest =
    init
      .then(takeEvent(StopRequested))
      .then(takeCommand).expect(invariant and state.phase == Recovering and state.stopRequested and state.decision == Discard)
      .then(takeEvent(RecoveryCompleted)).expect(invariant and state.phase == Stopping)
      .then(takeEvent(Terminated)).expect(invariant and state.phase == Stopped and state.accepted)
      .then(takeEvent(RecoveryCompleted)).expect(invariant and state.phase == Stopped and not(state.accepted))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:779-789
  run stopDuringWriteTest =
    init
      .then(takeEvent(RecoveryCompleted))
      .then(takeEvent(PersistStarted))
      .then(takeEvent(StopRequested)).expect(invariant and state.phase == Persisting and state.stopRequested)
      .then(takeEvent(PersistCompleted)).expect(invariant and state.phase == Stopping and not(state.stopRequested))
      .then(takeCommand).expect(invariant and state.decision == Discard)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:771-777
  run stopWhileReadyTest =
    init
      .then(takeEvent(RecoveryCompleted))
      .then(takeEvent(StopRequested)).expect(invariant and state.phase == Stopping and not(state.stopRequested))
      .then(takeCommand).expect(invariant and state.decision == Discard)

  // fraktor-added: an event that is illegal in its phase is refused.
  run illegalEventChangesNothingTest =
    init
      .then(takeEvent(PersistCompleted)).expect(invariant and state.phase == Recovering and not(state.accepted))
      .then(takeEvent(RecoveryCompleted))
      .then(takeEvent(Terminated)).expect(invariant and state.phase == Ready and not(state.accepted))

  // fraktor-added: a write is refused during a recovery, during another write, and in an effector that stops.
  run persistOutsideReadyIsRefusedTest =
    init
      .then(takeEvent(PersistStarted)).expect(invariant and state.phase == Recovering and not(state.accepted))
      .then(takeEvent(RecoveryCompleted))
      .then(takeEvent(PersistStarted)).expect(invariant and state.phase == Persisting and state.accepted)
      .then(takeEvent(PersistStarted)).expect(invariant and state.phase == Persisting and not(state.accepted))
      .then(takeEvent(StopRequested))
      .then(takeEvent(PersistCompleted))
      .then(takeEvent(PersistStarted)).expect(invariant and state.phase == Stopping and not(state.accepted))

  // fraktor-added: negative control run violating writeStartsOnlyWhenReady during a recovery.
  run mutantPersistWhileRecoveringTest =
    init
      .then(mutantPersistOutsideReady).expect(not(writeStartsOnlyWhenReady) and not(invariant))

  // fraktor-added: negative control run violating writeStartsOnlyWhenReady during another write.
  run mutantPersistWhilePersistingTest =
    init
      .then(takeEvent(RecoveryCompleted))
      .then(takeEvent(PersistStarted)).expect(invariant)
      .then(mutantPersistOutsideReady).expect(not(writeStartsOnlyWhenReady) and not(invariant))

  // fraktor-added: negative control run violating writeStartsOnlyWhenReady in an effector that stops.
  run mutantPersistWhileStoppingTest =
    init
      .then(takeEvent(RecoveryCompleted))
      .then(takeEvent(StopRequested)).expect(invariant and state.phase == Stopping)
      .then(mutantPersistOutsideReady).expect(not(writeStartsOnlyWhenReady) and not(invariant))

  // fraktor-added: negative control run violating stopIsNeverLost.
  run mutantCompletionDropsStopTest =
    init
      .then(takeEvent(RecoveryCompleted))
      .then(takeEvent(PersistStarted))
      .then(takeEvent(StopRequested)).expect(invariant)
      .then(mutantCompletionDropsStop).expect(not(stopIsNeverLost) and not(invariant))

  // fraktor-added: negative control run violating stashIsBounded.
  run mutantStashWhileStoppingTest =
    init
      .then(takeEvent(StopRequested)).expect(invariant)
      .then(mutantStashWhileStopping).expect(not(stashIsBounded) and not(invariant))

  // fraktor-added: negative control run violating stoppedIsTerminal.
  run mutantStoppedTakesEventTest =
    init
      .then(takeEvent(RecoveryCompleted))
      .then(takeEvent(StopRequested))
      .then(takeEvent(Terminated)).expect(invariant and state.phase == Stopped)
      .then(mutantStoppedTakesEvent).expect(not(stoppedIsTerminal) and not(invariant))

  // fraktor-added: negative control run violating stashIsBounded.
  run mutantOverflowStashesTest =
    init
      .then(takeCommand)
      .then(takeCommand).expect(invariant and state.stashed == STASH_CAPACITY)
      .then(mutantOverflowStashes).expect(not(stashIsBounded) and not(invariant))
}

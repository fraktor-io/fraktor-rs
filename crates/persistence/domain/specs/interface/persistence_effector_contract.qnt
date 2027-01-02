// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The phase of a persistence effector, `EffectorPhase`: which event moves it, and
// what happens to a command that arrives in it. A stop that is requested during a
// recovery or a write takes effect when that work completes and every command that
// waits in the stash has been handled, each of them with its own write. A command that
// arrives after the stop is discarded.
//
// The commands in the stash are not part of the phase. The caller counts them.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:226-235, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-331, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:287-294, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-766, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:882-890, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:1009-1024, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:43-88
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:480-509, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:743-790
// Differences: none.
module persistence_effector_contract {
  // fraktor-added: a third command finds the stash full.
  pure val STASH_CAPACITY = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:86-89
  type Phase = Recovering | Ready | Persisting | Draining | Stopping | Stopped

  // fraktor-added: names what moves the phase.
  type Event = RecoveryCompleted | PersistStarted | PersistCompleted | CommandHandled | StopRequested | Terminated

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:43-72
  type Decision = NoCommand | Handle | Stash | Overflow | Discard

  // fraktor-added: the phase, the phase before the latest step, the answer to that step, and what was ever seen. Every command that was stashed or handled is counted in `admitted`, and in `replied` once its handler and its write are done.
  type State = {
    phase: Phase,
    before: Phase,
    stopRequested: bool,
    stashed: int,
    handling: bool,
    admitted: int,
    replied: int,
    decision: Decision,
    accepted: bool,
    stopAsked: bool,
    everStopped: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Init | TakeEvent({ event: Event }) | TakeCommand | Unstash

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
    handling: false,
    admitted: 0,
    replied: 0,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:1020-1023
  pure def atRest(s: State, stopRequested: bool): State =
    if (not(stopRequested)) moved(s, Ready, false)
    else if (s.stashed == 0) moved(s, Stopping, false)
    else moved(s, Draining, true)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:307-331
  pure def recovered(s: State): State = atRest(s, s.stopRequested)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:830-833
  pure def replied(s: State): State =
    atRest({ ...s, handling: false, replied: if (s.handling) s.replied + 1 else s.replied }, s.stopRequested)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:882-890
  pure def stopAfterWork(s: State): State = {
    val asked = { ...s, stopAsked: true }
    if (inFlight(s.phase)) moved(asked, s.phase, true)
    else if (s.phase == Stopped) refused(s)
    else if (s.phase == Stopping) moved(asked, Stopping, false)
    else atRest(asked, true)
  }

  // fraktor-added: the phases that handle a command.
  pure def handles(phase: Phase): bool = phase == Ready or phase == Draining

  // fraktor-added: the transition table of the phase.
  pure def afterEvent(s: State, event: Event): State =
    match event {
      | RecoveryCompleted => if (s.phase == Recovering) recovered(s) else refused(s)
      | PersistStarted => if (handles(s.phase)) moved(s, Persisting, s.stopRequested) else refused(s)
      | PersistCompleted => if (s.phase == Persisting) replied(s) else refused(s)
      | CommandHandled => if (handles(s.phase)) replied(s) else refused(s)
      | StopRequested => stopAfterWork(s)
      | Terminated => if (s.phase == Stopping) moved(s, Stopped, false) else refused(s)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:758-766
  pure def decide(s: State): Decision =
    if (handles(s.phase)) Handle
    else if (inFlight(s.phase) and not(s.stopRequested)) {
      if (s.stashed < STASH_CAPACITY) Stash else Overflow
    }
    else Discard

  // fraktor-added: the state after a command that was answered with `decision`.
  pure def answered(s: State, decision: Decision): State = {
    ...s,
    before: s.phase,
    stashed: if (decision == Stash) s.stashed + 1 else s.stashed,
    handling: s.handling or decision == Handle,
    admitted: if (decision == Stash or decision == Handle) s.admitted + 1 else s.admitted,
    decision: decision,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:75-88
  pure def unstashed(s: State): State =
    { ...s, before: s.phase, stashed: s.stashed - 1, handling: true, decision: decide(s) }

  // fraktor-added: whether the actor can take the next message. It handles one command at a time, and the whole stash before the next message.
  pure def takesMessages(s: State): bool = handles(s.phase) implies (not(s.handling) and s.stashed == 0)

  // fraktor-added: the events that the actor itself causes need a command that is handled, or else they are illegal.
  pure def mayHappen(s: State, event: Event): bool = match event {
    | PersistStarted => handles(s.phase) implies s.handling
    | CommandHandled => handles(s.phase) implies s.handling
    | StopRequested => not(s.handling) or s.phase == Persisting
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RequestingRecoveryPermit.scala:78
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: one event reaches the effector.
  action takeEvent(event: Event): bool = all {
    mayHappen(state, event),
    state' = afterEvent(state, event),
    lastAction' = TakeEvent({ event: event }),
  }

  // fraktor-added: nondeterministic wrapper for takeEvent in step.
  action stepEvent: bool = {
    nondet event = Set(RecoveryCompleted, PersistStarted, PersistCompleted, CommandHandled, StopRequested, Terminated).oneOf()
    takeEvent(event)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:226-235
  action takeCommand: bool = all {
    takesMessages(state),
    state' = answered(state, decide(state)),
    lastAction' = TakeCommand,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:75-88
  action unstash: bool = all {
    handles(state.phase) and not(state.handling) and state.stashed > 0,
    state' = unstashed(state),
    lastAction' = Unstash,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { stepEvent, takeCommand, unstash }

  // fraktor-added: negative control, a completed write forgets the requested stop.
  action mutantCompletionDropsStop: bool = all {
    state.phase == Persisting,
    state' = moved({ ...state, handling: false, replied: state.replied + 1 }, Ready, false),
    lastAction' = TakeEvent({ event: PersistCompleted }),
  }

  // fraktor-added: negative control, a completed write stops the effector although commands wait in the stash.
  action mutantStopSkipsTheStash: bool = all {
    state.phase == Persisting and state.stopRequested and state.stashed > 0,
    state' = moved({ ...state, handling: false, replied: state.replied + 1 }, Stopping, false),
    lastAction' = TakeEvent({ event: PersistCompleted }),
  }

  // fraktor-added: negative control, a completed write stops the effector and forgets the commands in the stash.
  action mutantStopDropsTheStash: bool = all {
    state.phase == Persisting and state.stopRequested and state.stashed > 0,
    state' = moved({ ...state, handling: false, replied: state.replied + 1, stashed: 0 }, Stopping, false),
    lastAction' = TakeEvent({ event: PersistCompleted }),
  }

  // fraktor-added: negative control, a command that wrote nothing stops the effector although commands wait in the stash.
  action mutantHandledCommandSkipsTheStash: bool = all {
    state.phase == Draining and state.handling and state.stashed > 0,
    state' = moved({ ...state, handling: false, replied: state.replied + 1 }, Stopping, false),
    lastAction' = TakeEvent({ event: CommandHandled }),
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
    not(handles(state.phase)),
    state' = moved(state, Persisting, false),
    lastAction' = TakeEvent({ event: PersistStarted }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:717-765
  val writeStartsOnlyWhenReady: bool =
    (lastAction == TakeEvent({ event: PersistStarted }) and state.accepted) implies handles(state.before)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:737-740
  val stoppedIsTerminal: bool = state.everStopped implies state.phase == Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:743-790
  val stopIsNeverLost: bool =
    state.stopAsked implies (state.stopRequested or state.phase == Stopping or state.phase == Stopped)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:287-290
  val stopWaitsOnlyForWork: bool =
    state.stopRequested implies (inFlight(state.phase) or state.handling or state.stashed > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:779-789
  val stopWaitsForTheStash: bool =
    (state.phase == Stopping or state.phase == Stopped) implies (state.stashed == 0 and not(state.handling))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:779-789
  val everyAdmittedCommandIsAccountedFor: bool =
    state.admitted == state.replied + state.stashed + (if (state.handling) 1 else 0)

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
    stopWaitsOnlyForWork,
    stopWaitsForTheStash,
    everyAdmittedCommandIsAccountedFor,
    stashIsBounded,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:480-509
  run recoverThenPersistTest =
    init
      .then(takeCommand).expect(invariant and state.decision == Stash and state.stashed == 1)
      .then(takeEvent(RecoveryCompleted)).expect(invariant and state.phase == Ready)
      .then(unstash).expect(invariant and state.decision == Handle and state.stashed == 0)
      .then(takeEvent(PersistStarted))
      .then(takeCommand).expect(invariant and state.phase == Persisting and state.decision == Stash and state.stashed == 1)
      .then(takeEvent(PersistCompleted)).expect(invariant and state.phase == Ready and state.accepted and state.replied == 1)
      .then(unstash)
      .then(takeEvent(CommandHandled)).expect(invariant and state.phase == Ready and state.replied == 2)
      .then(takeCommand).expect(invariant and state.decision == Handle and state.admitted == 3)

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
      .then(takeCommand).expect(invariant and state.decision == Handle)
      .then(takeEvent(PersistStarted))
      .then(takeCommand).expect(invariant and state.decision == Stash)
      .then(takeEvent(StopRequested)).expect(invariant and state.phase == Persisting and state.stopRequested)
      .then(takeCommand).expect(invariant and state.decision == Discard and state.admitted == 2)
      .then(takeEvent(PersistCompleted)).expect(invariant and state.phase == Draining and state.replied == 1)
      .then(unstash).expect(invariant and state.decision == Handle)
      .then(takeEvent(PersistStarted)).expect(invariant and state.phase == Persisting and state.stopRequested)
      .then(takeCommand).expect(invariant and state.decision == Discard)
      .then(takeEvent(PersistCompleted)).expect(invariant and state.phase == Stopping and state.replied == 2)
      .then(takeEvent(Terminated)).expect(invariant and state.phase == Stopped and state.accepted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:1020-1023
  run stopAfterReadOnlyCommandsTest =
    init
      .then(takeCommand)
      .then(takeCommand)
      .then(takeEvent(StopRequested))
      .then(takeEvent(RecoveryCompleted)).expect(invariant and state.phase == Draining)
      .then(unstash)
      .then(takeEvent(CommandHandled)).expect(invariant and state.phase == Draining and state.replied == 1)
      .then(unstash)
      .then(takeEvent(CommandHandled)).expect(invariant and state.phase == Stopping and state.replied == 2)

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
      .then(takeCommand)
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
      .then(takeCommand)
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
      .then(takeCommand)
      .then(takeEvent(PersistStarted))
      .then(takeEvent(StopRequested)).expect(invariant)
      .then(mutantCompletionDropsStop).expect(not(stopIsNeverLost) and not(invariant))

  // fraktor-added: negative control run violating stopWaitsForTheStash.
  run mutantStopSkipsTheStashTest =
    init
      .then(takeEvent(RecoveryCompleted))
      .then(takeCommand)
      .then(takeEvent(PersistStarted))
      .then(takeCommand)
      .then(takeEvent(StopRequested))
      .then(takeCommand).expect(invariant)
      .then(mutantStopSkipsTheStash).expect(not(stopWaitsForTheStash) and not(invariant))

  // fraktor-added: negative control run violating stopWaitsForTheStash after a command that wrote nothing.
  run mutantHandledCommandSkipsTheStashTest =
    init
      .then(takeCommand)
      .then(takeCommand)
      .then(takeEvent(StopRequested))
      .then(takeEvent(RecoveryCompleted))
      .then(unstash).expect(invariant)
      .then(mutantHandledCommandSkipsTheStash).expect(not(stopWaitsForTheStash) and not(invariant))

  // fraktor-added: negative control run violating everyAdmittedCommandIsAccountedFor.
  run mutantStopDropsTheStashTest =
    init
      .then(takeEvent(RecoveryCompleted))
      .then(takeCommand)
      .then(takeEvent(PersistStarted))
      .then(takeCommand)
      .then(takeEvent(StopRequested))
      .then(takeCommand).expect(invariant)
      .then(mutantStopDropsTheStash).expect(not(everyAdmittedCommandIsAccountedFor) and not(invariant))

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

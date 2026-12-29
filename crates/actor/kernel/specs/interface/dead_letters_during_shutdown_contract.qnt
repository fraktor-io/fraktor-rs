// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which dead letters an actor system logs while it shuts down, as a user sees them who publishes one
// while a task holds the shutdown, and whose actor publishes a last one as the system ends.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala:171-197, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1118-1148, actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:715-778
// spec: actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:106-183
// Differences: none.
//
// `log-dead-letters` is on, so that no limit hides a dead letter. The shutdown has one task, which holds
// its first phase until the test lets it end, and no phase times out. A step lets the system do all that
// it can do, in the order in which the messages were sent.
//
// Left out: the counting and the limit, which `dead_letter_listener_contract.qnt` has, and an abort,
// which `actor_system_abort_contract.qnt` has.
module dead_letters_during_shutdown_contract {
  // `terminateActorSystem` is the value outside `reason-overrides`.
  // Also actor/src/main/resources/reference.conf:63, :1303 and :1328.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:445-478
  type Settings = { logDuringShutdown: bool, terminateActorSystem: bool, runByTerminate: bool }

  // The coordinated shutdown, and whether the reason of its one run terminates the system. A run that has
  // ended keeps its reason.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala:186-197
  type Shutdown = NotStarted | Started(bool)

  // What became of a dead letter.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala:171-172
  type Letter = NotPublished | Logged | Unlogged

  // `letter` is published by the test, and only the step that publishes it shows it. `lastLetter` is
  // published by a user actor in its `postStop`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:106-183
  type Seen = { letter: Letter, lastLetter: Letter, ended: bool }

  // `held` is true while the task holds the first phase.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala:43-54
  type State = { settings: Settings, shutdown: Shutdown, held: bool, seen: Seen }

  // fraktor-added: the one state variable.
  var state: State

  // `terminate` must not run a shutdown that leaves the system alive, so the settings refuse that pair.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:473-480
  pure def allowed(settings: Settings): bool = settings.runByTerminate implies settings.terminateActorSystem

  // fraktor-added: a system that no one has shut down.
  pure def running(settings: Settings): State = {
    settings: settings,
    shutdown: NotStarted,
    held: false,
    seen: { letter: NotPublished, lastLetter: NotPublished, ended: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala:174-197
  pure def suppressedDuringShutdown(logDuringShutdown: bool, shutdown: Shutdown): bool =
    match shutdown {
      | NotStarted => false
      | Started(terminates) => terminates and not(logDuringShutdown)
    }

  // Whether the end of the system stops the listener before the user guardian.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1143-1148
  pure def stopsListenerFirst(logDuringShutdown: bool): bool = not(logDuringShutdown)

  // fraktor-added: a step that publishes nothing.
  pure def withoutLetter(s: State): State = { ...s, seen: { ...s.seen, letter: NotPublished } }

  // fraktor-added: the name of what became of a dead letter.
  pure def letterOf(logged: bool): Letter = if (logged) Logged else Unlogged

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala:107-113
  pure def publishedIn(s: State): State = {
    val logged = not(suppressedDuringShutdown(s.settings.logDuringShutdown, s.shutdown))
    { ...s, seen: { ...s.seen, letter: letterOf(logged) } }
  }

  // The user actor stops after the listener was told to stop, or while the listener still works.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1143-1148
  pure def endedIn(s: State): State = {
    val logged =
      and {
        not(stopsListenerFirst(s.settings.logDuringShutdown)),
        not(suppressedDuringShutdown(s.settings.logDuringShutdown, s.shutdown)),
      }
    { ...s, seen: { letter: NotPublished, lastLetter: letterOf(logged), ended: true } }
  }

  // A coordinated shutdown runs once, so a later run changes nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:715-716
  pure def startedIn(s: State, terminates: bool): State =
    match s.shutdown {
      | NotStarted => withoutLetter({ ...s, shutdown: Started(terminates), held: true })
      | Started(_) => withoutLetter(s)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  pure def terminatedIn(s: State): State =
    if (s.settings.runByTerminate) startedIn(s, s.settings.terminateActorSystem) else endedIn(s)

  // The last phase ends the system, unless the reason of the run leaves it alive.
  // Also CoordinatedShutdown.scala:264-269.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:253-269
  pure def releasedIn(s: State): State = {
    val released = withoutLetter({ ...s, held: false })
    if (s.shutdown == Started(true)) endedIn(released) else released
  }

  // fraktor-added: the start of a named run.
  action initWith(settings: Settings): bool = state' = running(settings)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:445-478
  action init: bool = {
    nondet logDuringShutdown = Set(true, false).oneOf()
    nondet terminateActorSystem = Set(true, false).oneOf()
    nondet runByTerminate = Set(true, false).oneOf()
    val settings = {
      logDuringShutdown: logDuringShutdown,
      terminateActorSystem: terminateActorSystem,
      runByTerminate: runByTerminate,
    }
    all { allowed(settings), initWith(settings) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:114-120
  action publish: bool = all {
    not(state.seen.ended),
    state' = publishedIn(state),
  }

  // A shutdown whose reason has no override.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:137-157
  action runShutdown: bool = all {
    not(state.seen.ended),
    state' = startedIn(state, state.settings.terminateActorSystem),
  }

  // A shutdown whose reason overrides `terminate-actor-system` to off.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:159-183
  action runShutdownThatKeepsTheSystem: bool = all {
    not(state.seen.ended),
    state' = startedIn(state, false),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  action terminate: bool = all {
    not(state.seen.ended),
    state' = terminatedIn(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:74-100
  action releaseTask: bool = all {
    state.held,
    not(state.seen.ended),
    state' = releasedIn(state),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { publish, runShutdown, runShutdownThatKeepsTheSystem, terminate, releaseTask }

  // fraktor-added: negative control, a listener that logs while a terminating shutdown is in progress.
  action mutantLogsWhileTerminating: bool = all {
    not(state.seen.ended),
    suppressedDuringShutdown(state.settings.logDuringShutdown, state.shutdown),
    state' = { ...state, seen: { ...state.seen, letter: Logged } },
  }

  // fraktor-added: next-state relation with `mutantLogsWhileTerminating`.
  action mutantLogsWhileTerminatingStep: bool = any { runShutdown, terminate, mutantLogsWhileTerminating }

  // fraktor-added: negative control, a listener that every shutdown silences.
  action mutantSilentInEveryShutdown: bool = all {
    not(state.seen.ended),
    not(state.settings.logDuringShutdown),
    state.shutdown == Started(false),
    state' = { ...state, seen: { ...state.seen, letter: Unlogged } },
  }

  // fraktor-added: next-state relation with `mutantSilentInEveryShutdown`.
  action mutantSilentInEveryShutdownStep: bool = any {
    runShutdown,
    runShutdownThatKeepsTheSystem,
    mutantSilentInEveryShutdown,
  }

  // fraktor-added: negative control, an end that stops the listener although it is to log.
  action mutantStopsTheLoggingListener: bool = all {
    not(state.seen.ended),
    state.settings.logDuringShutdown,
    not(state.settings.runByTerminate),
    state' = { ...state, seen: { letter: NotPublished, lastLetter: Unlogged, ended: true } },
  }

  // fraktor-added: next-state relation with `mutantStopsTheLoggingListener`.
  action mutantStopsTheLoggingListenerStep: bool = any { publish, mutantStopsTheLoggingListener }

  // fraktor-added: negative control, an end that leaves the listener although it is not to log.
  action mutantKeepsTheListener: bool = all {
    not(state.seen.ended),
    not(state.settings.logDuringShutdown),
    not(state.settings.runByTerminate),
    state' = { ...state, seen: { letter: NotPublished, lastLetter: Logged, ended: true } },
  }

  // fraktor-added: next-state relation with `mutantKeepsTheListener`.
  action mutantKeepsTheListenerStep: bool = any { publish, mutantKeepsTheListener }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:124-135
  val aLoggingSystemLogsEveryLetter: bool = state.settings.logDuringShutdown implies and {
    state.seen.letter != Unlogged,
    state.seen.lastLetter != Unlogged,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:106-122
  val aTerminatingRunSilences: bool =
    state.shutdown == Started(true) and state.seen.letter == Logged implies state.settings.logDuringShutdown

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:137-183
  val onlyATerminatingRunSilences: bool = state.seen.letter == Unlogged implies state.shutdown == Started(true)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1146
  val theEndIsSilentUnlessLoggingIsOn: bool = state.seen.lastLetter == Logged implies state.settings.logDuringShutdown

  // The system ends together with its user actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1143-1148
  val theLastLetterComesWithTheEnd: bool = state.seen.ended iff state.seen.lastLetter != NotPublished

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    aLoggingSystemLogsEveryLetter,
    aTerminatingRunSilences,
    onlyATerminatingRunSilences,
    theEndIsSilentUnlessLoggingIsOn,
    theLastLetterComesWithTheEnd,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:106-122
  run offIsSilentWhileTerminatingTest =
    initWith({ logDuringShutdown: false, terminateActorSystem: true, runByTerminate: true })
      .then(publish).expect(state.seen.letter == Logged and invariant)
      .then(terminate)
      .then(publish).expect(state.seen.letter == Unlogged and not(state.seen.ended) and invariant)
      .then(releaseTask).expect(state.seen.lastLetter == Unlogged and state.seen.ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:124-135
  run onLogsWhileTerminatingTest =
    initWith({ logDuringShutdown: true, terminateActorSystem: true, runByTerminate: true })
      .then(terminate)
      .then(publish).expect(state.seen.letter == Logged and not(state.seen.ended) and invariant)
      .then(releaseTask).expect(state.seen.lastLetter == Logged and state.seen.ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:137-157
  run aRunThatKeepsTheSystemLogsTest =
    initWith({ logDuringShutdown: false, terminateActorSystem: false, runByTerminate: false })
      .then(runShutdown)
      .then(publish).expect(state.seen.letter == Logged and invariant)
      .then(releaseTask).expect(not(state.seen.ended) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/DeadLetterListenerShutdownSpec.scala:159-183
  run aReasonThatKeepsTheSystemLogsTest =
    initWith({ logDuringShutdown: false, terminateActorSystem: true, runByTerminate: false })
      .then(runShutdownThatKeepsTheSystem)
      .then(publish).expect(state.seen.letter == Logged and invariant)
      .then(releaseTask).expect(not(state.seen.ended) and invariant)
      .then(publish).expect(state.seen.letter == Logged and invariant)
      .then(terminate).expect(state.seen.lastLetter == Unlogged and state.seen.ended and invariant)

  // An end without a coordinated shutdown stops the listener by the setting alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1143-1148
  run anEndWithoutShutdownAsksTheSettingTest =
    initWith({ logDuringShutdown: false, terminateActorSystem: true, runByTerminate: false })
      .then(terminate).expect(state.seen.lastLetter == Unlogged and state.seen.ended and invariant)
      .then(initWith({ logDuringShutdown: true, terminateActorSystem: true, runByTerminate: false }))
      .then(terminate).expect(state.seen.lastLetter == Logged and state.seen.ended and invariant)

  // fraktor-added: each negative control breaks the rule that it parts from.
  run mutantsPartFromTheRulesTest =
    initWith({ logDuringShutdown: false, terminateActorSystem: true, runByTerminate: true })
      .then(terminate)
      .then(mutantLogsWhileTerminating).expect(not(aTerminatingRunSilences))
      .then(initWith({ logDuringShutdown: false, terminateActorSystem: false, runByTerminate: false }))
      .then(runShutdown)
      .then(mutantSilentInEveryShutdown).expect(not(onlyATerminatingRunSilences))
      .then(initWith({ logDuringShutdown: true, terminateActorSystem: true, runByTerminate: false }))
      .then(mutantStopsTheLoggingListener).expect(not(aLoggingSystemLogsEveryLetter))
      .then(initWith({ logDuringShutdown: false, terminateActorSystem: true, runByTerminate: false }))
      .then(mutantKeepsTheListener).expect(not(theEndIsSilentUnlessLoggingIsOn))
}

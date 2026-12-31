// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a caller sees when `/system/Materializers` cannot start a `StreamSupervisor`, because the dispatcher that the
// supervisor should run on is not registered (#3864).
//
// The guardian does not answer such a question. It fails, and `/system` restarts it. The restart stops every
// supervisor, the one of the default materializer as well. The new instance starts a default materializer again, but
// the promise for it was completed long ago, and `Promise.success` throws an `IllegalStateException` then. So the
// restart fails too, and `/system` stops the guardian. The caller hears of none of this and waits for the
// creation timeout. Whoever asks after that is told at once that the guardian has terminated.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:58-86, stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:51-115, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:711-712, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:539, actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-232, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303, actor/src/main/scala/org/apache/pekko/actor/Actor.scala:627-633, actor/src/main/scala/org/apache/pekko/actor/Actor.scala:247-251, actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:371-383
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/SystemMaterializerSpec.scala:46-55
// Differences: who starts a supervisor on `no_std` and in a system driven by hand.
//
// CAUTION (2026-12-26, #3022): On `no_std` and on a manually driven `ChannelBoundary`, the caller attaches the
// `StreamSupervisor` below `/system/Materializers` itself and does not wait (`ByHand`). So the refusal reaches the
// caller, and the guardian does not take part. Recorded in
// `docs/pekko-differences/2787-materializer-guardian-nonblocking-attach.yaml`.
//
// The model leaves out a question that is under way while the guardian ends. Its caller waits like the one whose
// question the guardian failed on.
module materializer_guardian_failure_contract {
  // fraktor-added: bound of the additional materializers of one run.
  pure val MAX_ADDITIONAL = 2

  // Who runs the guardian: threads of the internal dispatcher, or nobody but the caller.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:65-71
  type Host = Threads | ByHand

  // The dispatcher that the new `StreamSupervisor` should run on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:711-712
  type Dispatcher = Registered | Unregistered

  // What the last call for a materializer does, or what it gave: `TurnedAway` fails at once, because the guardian has
  // terminated, `TimedOut` after the creation timeout, and `Refused` names the configuration error.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:77-91
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:371-383
  type Caller = NoCall | Waiting | Materializer | TimedOut | TurnedAway | Refused

  // `/system/Materializers`. A system whose start failed has terminated, and its guardian with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:65-71
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1107-1112
  type Guardian = NotStarted | Running | Stopped

  // A failure of the guardian that `/system` logs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:404-422
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:62-63
  type Failure = NotConfigured | AlreadyCompleted

  // fraktor-added: one record for what a caller can see, with the number of additional materializers that run and the
  // failures of the guardian that were logged since the start.
  type State = {
    host: Host,
    caller: Caller,
    guardian: Guardian,
    defaultRuns: bool,
    additional: int,
    logged: List[Failure],
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ host: Host })
    | StartSystem({ dispatcher: Dispatcher })
    | Create({ dispatcher: Dispatcher })
    | GiveUp
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: nobody has started the system.
  pure def before(host: Host): State =
    { host: host, caller: NoCall, guardian: NotStarted, defaultRuns: false, additional: 0, logged: [] }

  // The guardian starts the default materializer in its constructor. If that throws, `/system` stops the guardian, and
  // nobody completes the promise that the start of the system waits for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:62-63
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:106-113
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-219
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1107-1112
  pure def started(s: State, dispatcher: Dispatcher): State = match dispatcher {
    | Registered => { ...s, caller: Materializer, guardian: Running, defaultRuns: true }
    | Unregistered => { ...s, caller: if (s.host == Threads) TimedOut else Refused, guardian: Stopped }
  }

  // The guardian fails on the question, its restart stops all supervisors and fails as well, and `/system` stops it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:68-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:627-633
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:259
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:298-302
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-222
  pure def failed(s: State): State = {
    ...s,
    caller: Waiting,
    guardian: Stopped,
    defaultRuns: false,
    additional: 0,
    logged: [NotConfigured, AlreadyCompleted],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:65-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:372-374
  pure def created(s: State, dispatcher: Dispatcher): State =
    if (s.guardian == Stopped) { ...s, caller: TurnedAway }
    else if (dispatcher == Registered) { ...s, caller: Materializer, additional: s.additional + 1 }
    else if (s.host == Threads) failed(s)
    else { ...s, caller: Refused }

  // fraktor-added: whether the start of the system has succeeded.
  pure def isUp(s: State): bool = s.guardian == Running or s.logged != []

  // fraktor-added: the start of a named run.
  action initWith(host: Host): bool = all { state' = before(host), lastAction' = Init({ host: host }) }

  // fraktor-added: every host.
  action init: bool = {
    nondet host = Set(Threads, ByHand).oneOf()
    initWith(host)
  }

  // fraktor-added: the system starts, and `seen` is what the caller sees then.
  action startsAs(dispatcher: Dispatcher, seen: State): bool = all {
    state.guardian == NotStarted,
    state' = seen,
    lastAction' = StartSystem({ dispatcher: dispatcher }),
  }

  // The deployment of `/system/Materializers/*` names the dispatcher.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:51-113
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:688-712
  action startSystem(dispatcher: Dispatcher): bool = startsAs(dispatcher, started(state, dispatcher))

  // fraktor-added: somebody asks for one more materializer, and `seen` is what the caller sees then.
  action createsAs(dispatcher: Dispatcher, seen: State): bool = all {
    isUp(state),
    state.caller != Waiting,
    dispatcher == Registered implies state.additional < MAX_ADDITIONAL,
    state' = seen,
    lastAction' = Create({ dispatcher: dispatcher }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:77-91
  action create(dispatcher: Dispatcher): bool = createsAs(dispatcher, created(state, dispatcher))

  // The creation timeout passes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:80
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:90
  action giveUp: bool = all {
    state.caller == Waiting,
    state' = { ...state, caller: TimedOut },
    lastAction' = GiveUp,
  }

  // fraktor-added: nothing happens any more after the end of the guardian.
  action idle: bool = all {
    state.guardian == Stopped,
    state.caller != Waiting,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet dispatcher = Set(Registered, Unregistered).oneOf()
    any { startSystem(dispatcher), create(dispatcher), giveUp, idle }
  }

  // fraktor-added: negative control, the guardian answers with the refusal and goes on (#3864).
  action mutantAnswersTheRefusal: bool = createsAs(Unregistered, { ...state, caller: Refused })

  // fraktor-added: negative control, the restarted guardian ignores that the promise is completed, and runs on with a
  // new default materializer that nobody holds.
  action mutantSurvivesTheRestart: bool =
    createsAs(Unregistered, { ...failed(state), guardian: Running, logged: [NotConfigured] })

  // fraktor-added: negative control, `/system` stops the guardian without a restart.
  action mutantStopsWithoutARestart: bool = createsAs(Unregistered, { ...failed(state), logged: [NotConfigured] })

  // fraktor-added: negative control, the default materializer outlives the restart of its parent.
  action mutantKeepsTheDefault: bool = createsAs(Unregistered, { ...failed(state), defaultRuns: true })

  // fraktor-added: negative control, the additional materializers outlive the restart of their parent.
  action mutantKeepsTheAdditional: bool =
    createsAs(Unregistered, { ...failed(state), additional: state.additional })

  // fraktor-added: negative control, the caller hears of the failure before the creation timeout.
  action mutantTellsTheCaller: bool = createsAs(Unregistered, { ...failed(state), caller: TurnedAway })

  // fraktor-added: negative control, a guardian that has terminated keeps its caller waiting.
  action mutantWaitsForTheStopped: bool = createsAs(Registered, { ...state, caller: Waiting })

  // fraktor-added: negative control, the start of the system learns why there is no default materializer.
  action mutantAnswersTheStart: bool =
    startsAs(Unregistered, { ...started(state, Unregistered), caller: Refused })

  // fraktor-added: negative control, the refusal of a caller that attaches the supervisor itself stops the guardian.
  action mutantStopsByHand: bool = createsAs(Unregistered, { ...failed(state), caller: Refused })

  // The guardian never tells its caller why it failed, and by hand the caller finds it out itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:65-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:77-91
  val refusalReachesOnlyTheCallerByHand: bool = and {
    state.host == Threads implies state.caller != Refused,
    state.host == ByHand implies not(Set(Waiting, TimedOut, TurnedAway).contains(state.caller)),
  }

  // Whoever waits or has waited in vain asked a guardian that failed, and nobody asks it again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:539
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:298-302
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-222
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:372-374
  val failureStopsTheGuardian: bool =
    Set(Waiting, TimedOut, TurnedAway).contains(state.caller) implies state.guardian == Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:627-633
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:259
  val noMaterializerOutlivesTheGuardian: bool =
    if (state.guardian == Running) state.defaultRuns else not(state.defaultRuns) and state.additional == 0

  // The guardian of a system that has started ends by its second failure alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:404-422
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:298-302
  val theRestartFailsToo: bool = and {
    state.guardian != Stopped implies state.logged == [],
    state.logged != [] implies state.logged == [NotConfigured, AlreadyCompleted],
    state.logged != [] implies state.host == Threads,
    (state.guardian == Stopped and state.logged == []) implies Set(TimedOut, Refused).contains(state.caller),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:58-86
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:51-115
  val invariant: bool = and {
    refusalReachesOnlyTheCallerByHand,
    failureStopsTheGuardian,
    noMaterializerOutlivesTheGuardian,
    theRestartFailsToo,
    state.additional <= MAX_ADDITIONAL,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:65-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:298-302
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:86-91
  run anUnregisteredDispatcherStopsTheGuardianTest = initWith(Threads)
    .then(startSystem(Registered)).expect(state.caller == Materializer and state.defaultRuns and invariant)
    .then(create(Unregistered))
    .expect(state.caller == Waiting and state.guardian == Stopped and not(state.defaultRuns) and invariant)
    .then(giveUp).expect(state.caller == TimedOut and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:627-633
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:259
  run theRestartStopsEveryMaterializerTest = initWith(Threads)
    .then(startSystem(Registered))
    .then(create(Registered)).then(create(Registered)).expect(state.additional == 2 and invariant)
    .then(create(Unregistered)).expect(state.additional == 0 and not(state.defaultRuns) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:372-374
  run aStoppedGuardianTurnsCallersAwayTest = initWith(Threads)
    .then(startSystem(Registered))
    .then(create(Unregistered)).then(giveUp)
    .then(create(Registered)).expect(state.caller == TurnedAway and invariant)
    .then(create(Unregistered)).expect(state.caller == TurnedAway and invariant)
    .then(idle).expect(state.caller == TurnedAway and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:106-113
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:62-63
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1107-1112
  run theStartTimesOutTest = initWith(Threads)
    .then(startSystem(Unregistered)).expect(state.caller == TimedOut and state.guardian == Stopped and invariant)
    .then(idle).expect(state.caller == TimedOut and invariant)

  // fraktor-added: the approved difference of a system that is driven by hand.
  run byHandTheCallerGetsTheRefusalTest = initWith(ByHand)
    .then(startSystem(Registered)).expect(state.caller == Materializer and invariant)
    .then(create(Unregistered)).expect(state.caller == Refused and state.guardian == Running and invariant)
    .then(create(Registered)).expect(state.caller == Materializer and state.additional == 1 and invariant)

  // fraktor-added: the approved difference of a system that is driven by hand.
  run byHandTheStartIsRefusedTest = initWith(ByHand)
    .then(startSystem(Unregistered)).expect(state.caller == Refused and state.guardian == Stopped and invariant)
    .then(idle).expect(state.caller == Refused and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantAnswersTheRefusalTest = initWith(Threads)
    .then(startSystem(Registered)).then(mutantAnswersTheRefusal).expect(not(refusalReachesOnlyTheCallerByHand))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSurvivesTheRestartTest = initWith(Threads)
    .then(startSystem(Registered)).then(mutantSurvivesTheRestart).expect(not(failureStopsTheGuardian))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopsWithoutARestartTest = initWith(Threads)
    .then(startSystem(Registered)).then(mutantStopsWithoutARestart).expect(not(theRestartFailsToo))

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeepsTheDefaultTest = initWith(Threads)
    .then(startSystem(Registered)).then(mutantKeepsTheDefault).expect(not(noMaterializerOutlivesTheGuardian))

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeepsTheAdditionalTest = initWith(Threads)
    .then(startSystem(Registered)).then(create(Registered))
    .then(mutantKeepsTheAdditional).expect(not(noMaterializerOutlivesTheGuardian))

  // fraktor-added: a later call can reach this state too, so only the replay sees the negative control.
  run mutantTellsTheCallerTest = initWith(Threads)
    .then(startSystem(Registered)).then(mutantTellsTheCaller).expect(state.caller == TurnedAway and invariant)

  // fraktor-added: an earlier call can reach this state too, so only the replay sees the negative control.
  run mutantWaitsForTheStoppedTest = initWith(Threads)
    .then(startSystem(Registered)).then(create(Unregistered)).then(giveUp)
    .then(mutantWaitsForTheStopped).expect(state.caller == Waiting and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantAnswersTheStartTest = initWith(Threads)
    .then(mutantAnswersTheStart).expect(not(refusalReachesOnlyTheCallerByHand))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopsByHandTest = initWith(ByHand)
    .then(startSystem(Registered)).then(mutantStopsByHand).expect(not(theRestartFailsToo))
}

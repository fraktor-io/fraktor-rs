// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a value that no actor takes and the sender on whose thread it is dropped (#3986).
//
// Pekko leaves an event without subscribers, and a message to a reference without an actor, to the
// garbage collector, and that fails nobody. Rust drops the value on the thread of the sender, and the
// `Drop` of a user may panic. That panic must not fail the sender, which is often an actor itself. A
// message for all routees of a router is such a value too, once none of them has kept it.
//
// A running system logs the panic as one `Error`. Some ways belong to no system: the reference that
// ignores everything and the missing sender never know one, and the others outlive theirs. Nobody can
// log anything there, and the panic stays inside without a word, as for a message to a stopped actor.
//
// The panic of a subscriber or a routee is no such panic. It reaches the sender, as an exception does in Pekko,
// and the value is then dropped while it unwinds. What the reader of the log does with the `Error`
// reaches the sender no more than the drop does, because Pekko has no such line. The reader may also
// publish a value of the same kind. The panic of that one goes to the standard output, and not to the
// log again, or the two would call each other without end.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:395-400, actor/src/main/scala/org/apache/pekko/routing/Router.scala:76-139, actor/src/main/scala/org/apache/pekko/routing/Broadcast.scala:37-39, actor/src/main/scala/org/apache/pekko/routing/ScatterGatherFirstCompleted.scala:59-77, actor/src/main/scala/org/apache/pekko/routing/Listeners.scala:58-61, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:487, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:656-679, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:708-714, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:740-777, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:833-839, actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:208-271, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:93-102
// spec: actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala:102-105, actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala:212-229
// Differences: a value may panic as it is dropped, which the garbage collector never does.
module unsubscribed_or_orphan_drop_rules {
  // fraktor-added: the way of a value that no actor takes. Each one ends at a place of its own in the kernel.
  // `StreamBehindSystem` and the other three of that name are used when their system is gone.
  // `PatternWithoutMatch` is a selection that goes on behind a pattern, `TempContainer` one of `/temp`
  // itself, and `UnansweredIdentify` one without an actor that is told an `Identify`. A router gives
  // `BroadcastMessage` and `RoutedMessage` to all of its routees, and asks all of them for
  // `ScatteredMessage`. `LogicBroadcast` goes to the routees that the standard logic of a broadcast lends
  // to the router, and the one that listens is not the last of them. `EmptyGroup` is a group without
  // routees. A broadcaster gives `GossipMessage` to its subscribers. The last three go without a router:
  // to several routees, to a selection that borrows them, and to none.
  type Route =
    | PublishedEvent
    | StreamBehindSystem
    | BusEvent
    | IgnoredMessage
    | MissingSender
    | PathBehindSystem
    | SelectionBehindSystem
    | DeadLettersBehindSystem
    | StoppedFunction
    | PatternWithoutMatch
    | TempContainer
    | UnansweredIdentify
    | BroadcastMessage
    | RoutedMessage
    | LogicBroadcast
    | EmptyGroup
    | ScatteredMessage
    | GossipMessage
    | SeveralRoutees
    | SelectedRoutees
    | NoRoutee

  // fraktor-added: what the listener does. The first three are about the value, and the last two about the
  // `Error` in the log: its reader panics, or publishes a value like the first one.
  type Listener = Nobody | Hears | Panics | LogPanics | LogPublishes

  // fraktor-added: what reaches the sender. `Aborted` stands for the end of the process.
  type Raised = NoPanic | ByListener | ByDrop | Aborted

  // fraktor-added: a value that is about to be sent. Its drop may panic.
  type Case = { route: Route, listener: Listener, dropPanics: bool }

  // fraktor-added: what the end of a value shows outside.
  type Contract = {
    route: Route,
    listener: Listener,
    dropPanics: bool,
    isSent: bool,
    heard: int,
    errors: int,
    dropped: int,
    answers: int,
    raised: Raised,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:98-99
  pure def goesToMany(route: Route): bool =
    Set(
      PublishedEvent,
      BusEvent,
      BroadcastMessage,
      RoutedMessage,
      LogicBroadcast,
      ScatteredMessage,
      GossipMessage,
      SeveralRoutees,
      SelectedRoutees
    ).contains(route)

  // fraktor-added: whether a running system is there to log the drop.
  pure def hasSystem(route: Route): bool =
    Set(
      PublishedEvent,
      BusEvent,
      StoppedFunction,
      PatternWithoutMatch,
      TempContainer,
      UnansweredIdentify,
      BroadcastMessage,
      RoutedMessage,
      LogicBroadcast,
      EmptyGroup,
      ScatteredMessage,
      GossipMessage,
      SeveralRoutees,
      SelectedRoutees,
      NoRoutee
    ).contains(route)

  // fraktor-added: whether `listener` can hear of anything on `route`.
  pure def listens(route: Route, listener: Listener): bool = match listener {
    | Nobody => true
    | Hears => goesToMany(route)
    | Panics => goesToMany(route)
    | LogPanics => hasSystem(route)
    | LogPublishes => hasSystem(route)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  pure def listenerPanicGoesOn(c: Contract): bool =
    (c.raised == ByListener) == (c.isSent and c.listener == Panics)

  // fraktor-added: no panic of a drop reaches the sender, alone or with that of a listener.
  pure def dropPanicStaysInside(c: Contract): bool = c.raised != ByDrop and c.raised != Aborted

  // fraktor-added: the value is gone once.
  pure def valueGoesOnce(c: Contract): bool = c.dropped == (if (c.isSent) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  pure def subscriberHears(c: Contract): bool =
    c.heard == (if (c.isSent and (c.listener == Hears or c.listener == Panics)) 1 else 0)

  // fraktor-added: a running system logs the panic of the drop once, and nobody logs it elsewhere.
  pure def systemLogsOnce(c: Contract): bool =
    c.errors == (if (c.isSent and c.dropPanics and hasSystem(c.route)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:93-102
  pure def logComesToAnEnd(c: Contract): bool =
    c.answers == (if (c.listener == LogPublishes) c.errors else 0) and c.answers <= 1

  // fraktor-added: all six rules together.
  pure def contractHolds(c: Contract): bool = and {
    listenerPanicGoesOn(c),
    dropPanicStaysInside(c),
    valueGoesOnce(c),
    subscriberHears(c),
    systemLogsOnce(c),
    logComesToAnEnd(c),
  }
}

module unsubscribed_or_orphan_drop_boundary {
  import unsubscribed_or_orphan_drop_rules.*

  // fraktor-added: every way.
  pure val ROUTES: Set[Route] = Set(
    PublishedEvent,
    StreamBehindSystem,
    BusEvent,
    IgnoredMessage,
    MissingSender,
    PathBehindSystem,
    SelectionBehindSystem,
    DeadLettersBehindSystem,
    StoppedFunction,
    PatternWithoutMatch,
    TempContainer,
    UnansweredIdentify,
    BroadcastMessage,
    RoutedMessage,
    LogicBroadcast,
    EmptyGroup,
    ScatteredMessage,
    GossipMessage,
    SeveralRoutees,
    SelectedRoutees,
    NoRoutee
  )

  // fraktor-added: every way with each listener that hears of something there.
  pure val CASES: Set[Case] =
    tuples(ROUTES, Set(Nobody, Hears, Panics, LogPanics, LogPublishes), Set(false, true))
      .filter(((r, l, _)) => listens(r, l))
      .map(((r, l, d)) => { route: r, listener: l, dropPanics: d })

  // fraktor-added: how far the value is.
  type Progress = Unstarted | Ready | Sent

  // fraktor-added: one value, and what has come of it.
  type State = {
    progress: Progress,
    route: Route,
    listener: Listener,
    dropPanics: bool,
    heard: int,
    errors: int,
    dropped: int,
    answers: int,
    raised: Raised,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no value yet.
  pure val initial: State = {
    progress: Unstarted,
    route: PublishedEvent,
    listener: Nobody,
    dropPanics: false,
    heard: 0,
    errors: 0,
    dropped: 0,
    answers: 0,
    raised: NoPanic,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    route: s.route,
    listener: s.listener,
    dropPanics: s.dropPanics,
    isSent: s.progress == Sent,
    heard: s.heard,
    errors: s.errors,
    dropped: s.dropped,
    answers: s.answers,
    raised: s.raised,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  pure def delivered(s: State): State = match s.listener {
    | Hears => { ...s, heard: 1 }
    | Panics => { ...s, heard: 1, raised: ByListener }
    | Nobody => s
    | LogPanics => s
    | LogPublishes => s
  }

  // fraktor-added: the system gets one line about the drop. The reader that publishes a value of its own
  // at that line drops it as well, and that panic goes to the standard output.
  pure def logged(s: State): State =
    if (not(hasSystem(s.route))) s
    else { ...s, errors: s.errors + 1, answers: if (s.listener == LogPublishes) s.answers + 1 else s.answers }

  // fraktor-added: the value goes behind the listeners, also when one of them has panicked.
  pure def released(s: State): State = {
    val gone = { ...s, dropped: s.dropped + 1 }
    if (s.dropPanics) logged(gone) else gone
  }

  // fraktor-added: the sender has its thread back.
  pure def sent(s: State): State = {
    val behindListeners = delivered(s)
    { ...released(behindListeners), progress: Sent }
  }

  // fraktor-added: no value yet.
  action init: bool = state' = initial

  // fraktor-added: a value is there, and is about to go along `c.route`.
  action prepare(c: Case): bool = all {
    state.progress == Unstarted,
    state' = {
      ...initial,
      progress: Ready,
      route: c.route,
      listener: c.listener,
      dropPanics: c.dropPanics,
    },
  }

  // fraktor-added: any of the values.
  action prepareAny: bool = {
    nondet parcel = CASES.oneOf()
    prepare(parcel)
  }

  // fraktor-added: a value whose drop panics, on `route`, which `prepareAny` rarely picks.
  action prepareLoud(route: Route): bool = {
    nondet parcel = CASES.filter(c => c.route == route and c.dropPanics).oneOf()
    prepare(parcel)
  }

  // fraktor-added: a value whose drop panics, for `listener`, which `prepareAny` rarely picks.
  action prepareFor(listener: Listener): bool = {
    nondet parcel = CASES.filter(c => c.listener == listener and c.dropPanics).oneOf()
    prepare(parcel)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:656-662
  action send: bool = all {
    state.progress == Ready,
    state' = sent(state),
  }

  // fraktor-added: stutters behind the end of the value.
  action rest: bool = all {
    state.progress == Sent,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { prepareAny, send, rest }

  // fraktor-added: the kernel drops a value of `route` in the open. Its panic reaches the sender, and no
  // system hears of it.
  action escapeAt(route: Route): bool = all {
    state.progress == Ready,
    state.route == route,
    state.listener == Nobody,
    state.dropPanics,
    state' = { ...sent(state), errors: 0, raised: ByDrop },
  }

  // fraktor-added: negative control, the drop on `PublishedEvent` is in the open (#3986).
  action mutantPublishedEventEscapes: bool = escapeAt(PublishedEvent)

  // fraktor-added: negative control, the drop on `StreamBehindSystem` is in the open (#3986).
  action mutantStreamBehindSystemEscapes: bool = escapeAt(StreamBehindSystem)

  // fraktor-added: negative control, the drop on `BusEvent` is in the open (#3986).
  action mutantBusEventEscapes: bool = escapeAt(BusEvent)

  // fraktor-added: negative control, the drop on `IgnoredMessage` is in the open (#3986).
  action mutantIgnoredMessageEscapes: bool = escapeAt(IgnoredMessage)

  // fraktor-added: negative control, the drop on `MissingSender` is in the open (#3986).
  action mutantMissingSenderEscapes: bool = escapeAt(MissingSender)

  // fraktor-added: negative control, the drop on `PathBehindSystem` is in the open (#3986).
  action mutantPathBehindSystemEscapes: bool = escapeAt(PathBehindSystem)

  // fraktor-added: negative control, the drop on `SelectionBehindSystem` is in the open (#3986).
  action mutantSelectionBehindSystemEscapes: bool = escapeAt(SelectionBehindSystem)

  // fraktor-added: negative control, the drop on `DeadLettersBehindSystem` is in the open (#3986).
  action mutantDeadLettersBehindSystemEscapes: bool = escapeAt(DeadLettersBehindSystem)

  // fraktor-added: negative control, the drop on `StoppedFunction` is in the open (#3986).
  action mutantStoppedFunctionEscapes: bool = escapeAt(StoppedFunction)

  // fraktor-added: negative control, the drop on `PatternWithoutMatch` is in the open (#3986).
  action mutantPatternWithoutMatchEscapes: bool = escapeAt(PatternWithoutMatch)

  // fraktor-added: negative control, the drop on `TempContainer` is in the open (#3986).
  action mutantTempContainerEscapes: bool = escapeAt(TempContainer)

  // fraktor-added: negative control, the drop on `UnansweredIdentify` is in the open (#3986).
  action mutantUnansweredIdentifyEscapes: bool = escapeAt(UnansweredIdentify)

  // fraktor-added: negative control, the drop on `BroadcastMessage` is in the open (#3986).
  action mutantBroadcastMessageEscapes: bool = escapeAt(BroadcastMessage)

  // fraktor-added: negative control, the drop on `RoutedMessage` is in the open (#3986).
  action mutantRoutedMessageEscapes: bool = escapeAt(RoutedMessage)

  // fraktor-added: negative control, the drop on `LogicBroadcast` is in the open (#3986).
  action mutantLogicBroadcastEscapes: bool = escapeAt(LogicBroadcast)

  // fraktor-added: negative control, the drop on `EmptyGroup` is in the open (#3986).
  action mutantEmptyGroupEscapes: bool = escapeAt(EmptyGroup)

  // fraktor-added: negative control, the drop on `ScatteredMessage` is in the open (#3986).
  action mutantScatteredMessageEscapes: bool = escapeAt(ScatteredMessage)

  // fraktor-added: negative control, the drop on `GossipMessage` is in the open (#3986).
  action mutantGossipMessageEscapes: bool = escapeAt(GossipMessage)

  // fraktor-added: negative control, the drop on `SeveralRoutees` is in the open (#3986).
  action mutantSeveralRouteesEscapes: bool = escapeAt(SeveralRoutees)

  // fraktor-added: negative control, the drop on `SelectedRoutees` is in the open (#3986).
  action mutantSelectedRouteesEscapes: bool = escapeAt(SelectedRoutees)

  // fraktor-added: negative control, the drop on `NoRoutee` is in the open (#3986).
  action mutantNoRouteeEscapes: bool = escapeAt(NoRoutee)

  // fraktor-added: negative control, an event goes with its panic inside, and the system says nothing, as before #3986.
  action mutantDropIsSilent: bool = all {
    state.progress == Ready,
    state.route == PublishedEvent,
    state.listener == Nobody,
    state.dropPanics,
    state' = { ...sent(state), errors: 0 },
  }

  // fraktor-added: negative control, two places log the same drop.
  action mutantDropIsLoggedTwice: bool = all {
    state.progress == Ready,
    hasSystem(state.route),
    state.listener == Nobody,
    state.dropPanics,
    state' = { ...sent(state), errors: 2 },
  }

  // fraktor-added: negative control, the value drops in the unwind of the panic of a subscriber.
  action mutantPanicsMeet: bool = all {
    state.progress == Ready,
    state.listener == Panics,
    state.dropPanics,
    state' = { ...sent(state), raised: Aborted },
  }

  // fraktor-added: negative control, the publisher does not hear of the panic of a subscriber.
  action mutantListenerPanicIsLost: bool = all {
    state.progress == Ready,
    state.listener == Panics,
    state' = { ...sent(state), raised: NoPanic },
  }

  // fraktor-added: negative control, the panic of the reader of the log reaches the sender.
  action mutantLogPanicGoesOn: bool = all {
    state.progress == Ready,
    state.listener == LogPanics,
    state.dropPanics,
    state' = { ...sent(state), raised: ByListener },
  }

  // fraktor-added: negative control, the value that the reader of the log publishes is logged again.
  action mutantLogFeedsItself: bool = all {
    state.progress == Ready,
    state.listener == LogPublishes,
    state.dropPanics,
    state' = { ...sent(state), errors: 2, answers: 2 },
  }

  // fraktor-added: negative control, the kernel forgets the value instead of dropping it.
  action mutantValueStays: bool = all {
    state.progress == Ready,
    state' = { ...sent(state), dropped: 0 },
  }

  // fraktor-added: walks that may take `mutantPublishedEventEscapes`.
  action mutantStepPublishedEventEscapes: bool = any { prepareLoud(PublishedEvent), send, rest, mutantPublishedEventEscapes }

  // fraktor-added: walks that may take `mutantStreamBehindSystemEscapes`.
  action mutantStepStreamBehindSystemEscapes: bool = any { prepareLoud(StreamBehindSystem), send, rest, mutantStreamBehindSystemEscapes }

  // fraktor-added: walks that may take `mutantBusEventEscapes`.
  action mutantStepBusEventEscapes: bool = any { prepareLoud(BusEvent), send, rest, mutantBusEventEscapes }

  // fraktor-added: walks that may take `mutantIgnoredMessageEscapes`.
  action mutantStepIgnoredMessageEscapes: bool = any { prepareLoud(IgnoredMessage), send, rest, mutantIgnoredMessageEscapes }

  // fraktor-added: walks that may take `mutantMissingSenderEscapes`.
  action mutantStepMissingSenderEscapes: bool = any { prepareLoud(MissingSender), send, rest, mutantMissingSenderEscapes }

  // fraktor-added: walks that may take `mutantPathBehindSystemEscapes`.
  action mutantStepPathBehindSystemEscapes: bool = any { prepareLoud(PathBehindSystem), send, rest, mutantPathBehindSystemEscapes }

  // fraktor-added: walks that may take `mutantSelectionBehindSystemEscapes`.
  action mutantStepSelectionBehindSystemEscapes: bool = any { prepareLoud(SelectionBehindSystem), send, rest, mutantSelectionBehindSystemEscapes }

  // fraktor-added: walks that may take `mutantDeadLettersBehindSystemEscapes`.
  action mutantStepDeadLettersBehindSystemEscapes: bool = any { prepareLoud(DeadLettersBehindSystem), send, rest, mutantDeadLettersBehindSystemEscapes }

  // fraktor-added: walks that may take `mutantStoppedFunctionEscapes`.
  action mutantStepStoppedFunctionEscapes: bool = any { prepareLoud(StoppedFunction), send, rest, mutantStoppedFunctionEscapes }

  // fraktor-added: walks that may take `mutantPatternWithoutMatchEscapes`.
  action mutantStepPatternWithoutMatchEscapes: bool = any { prepareLoud(PatternWithoutMatch), send, rest, mutantPatternWithoutMatchEscapes }

  // fraktor-added: walks that may take `mutantTempContainerEscapes`.
  action mutantStepTempContainerEscapes: bool = any { prepareLoud(TempContainer), send, rest, mutantTempContainerEscapes }

  // fraktor-added: walks that may take `mutantUnansweredIdentifyEscapes`.
  action mutantStepUnansweredIdentifyEscapes: bool = any { prepareLoud(UnansweredIdentify), send, rest, mutantUnansweredIdentifyEscapes }

  // fraktor-added: walks that may take `mutantBroadcastMessageEscapes`.
  action mutantStepBroadcastMessageEscapes: bool = any { prepareLoud(BroadcastMessage), send, rest, mutantBroadcastMessageEscapes }

  // fraktor-added: walks that may take `mutantRoutedMessageEscapes`.
  action mutantStepRoutedMessageEscapes: bool = any { prepareLoud(RoutedMessage), send, rest, mutantRoutedMessageEscapes }

  // fraktor-added: walks that may take `mutantLogicBroadcastEscapes`.
  action mutantStepLogicBroadcastEscapes: bool = any { prepareLoud(LogicBroadcast), send, rest, mutantLogicBroadcastEscapes }

  // fraktor-added: walks that may take `mutantEmptyGroupEscapes`.
  action mutantStepEmptyGroupEscapes: bool = any { prepareLoud(EmptyGroup), send, rest, mutantEmptyGroupEscapes }

  // fraktor-added: walks that may take `mutantScatteredMessageEscapes`.
  action mutantStepScatteredMessageEscapes: bool = any { prepareLoud(ScatteredMessage), send, rest, mutantScatteredMessageEscapes }

  // fraktor-added: walks that may take `mutantGossipMessageEscapes`.
  action mutantStepGossipMessageEscapes: bool = any { prepareLoud(GossipMessage), send, rest, mutantGossipMessageEscapes }

  // fraktor-added: walks that may take `mutantSeveralRouteesEscapes`.
  action mutantStepSeveralRouteesEscapes: bool = any { prepareLoud(SeveralRoutees), send, rest, mutantSeveralRouteesEscapes }

  // fraktor-added: walks that may take `mutantSelectedRouteesEscapes`.
  action mutantStepSelectedRouteesEscapes: bool = any { prepareLoud(SelectedRoutees), send, rest, mutantSelectedRouteesEscapes }

  // fraktor-added: walks that may take `mutantNoRouteeEscapes`.
  action mutantStepNoRouteeEscapes: bool = any { prepareLoud(NoRoutee), send, rest, mutantNoRouteeEscapes }

  // fraktor-added: walks that may take `mutantDropIsSilent`.
  action mutantStepDropIsSilent: bool = any { prepareLoud(PublishedEvent), send, rest, mutantDropIsSilent }

  // fraktor-added: walks that may take `mutantDropIsLoggedTwice`.
  action mutantStepDropIsLoggedTwice: bool = any { prepareFor(Nobody), send, rest, mutantDropIsLoggedTwice }

  // fraktor-added: walks that may take `mutantPanicsMeet`.
  action mutantStepPanicsMeet: bool = any { prepareFor(Panics), send, rest, mutantPanicsMeet }

  // fraktor-added: walks that may take `mutantListenerPanicIsLost`.
  action mutantStepListenerPanicIsLost: bool = any { prepareFor(Panics), send, rest, mutantListenerPanicIsLost }

  // fraktor-added: walks that may take `mutantLogPanicGoesOn`.
  action mutantStepLogPanicGoesOn: bool = any { prepareFor(LogPanics), send, rest, mutantLogPanicGoesOn }

  // fraktor-added: walks that may take `mutantLogFeedsItself`.
  action mutantStepLogFeedsItself: bool = any { prepareFor(LogPublishes), send, rest, mutantLogFeedsItself }

  // fraktor-added: walks that may take `mutantValueStays`.
  action mutantStepValueStays: bool = any { prepareAny, send, rest, mutantValueStays }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.progress != Sent implies (state.heard == 0 and state.errors == 0 and state.answers == 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  run publishedEventFailsNobodyTest = init
    .then(prepare({ route: PublishedEvent, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  run streamBehindSystemFailsNobodyTest = init
    .then(prepare({ route: StreamBehindSystem, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 0 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:395-400
  run busEventFailsNobodyTest = init
    .then(prepare({ route: BusEvent, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:487
  run ignoredMessageFailsNobodyTest = init
    .then(prepare({ route: IgnoredMessage, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 0 and state.dropped == 1 and invariant)

  // fraktor-added: a missing sender is `null` in Pekko, and nobody can tell it anything.
  run missingSenderFailsNobodyTest = init
    .then(prepare({ route: MissingSender, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 0 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:656-662
  run pathBehindSystemFailsNobodyTest = init
    .then(prepare({ route: PathBehindSystem, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 0 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:231-235
  run selectionBehindSystemFailsNobodyTest = init
    .then(prepare({ route: SelectionBehindSystem, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 0 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:708-714
  run deadLettersBehindSystemFailsNobodyTest = init
    .then(prepare({ route: DeadLettersBehindSystem, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 0 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:833-839
  run stoppedFunctionFailsNobodyTest = init
    .then(prepare({ route: StoppedFunction, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:231-235
  run patternWithoutMatchFailsNobodyTest = init
    .then(prepare({ route: PatternWithoutMatch, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:776
  run tempContainerFailsNobodyTest = init
    .then(prepare({ route: TempContainer, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:672-679
  run unansweredIdentifyFailsNobodyTest = init
    .then(prepare({ route: UnansweredIdentify, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:130
  run broadcastMessageFailsNobodyTest = init
    .then(prepare({ route: BroadcastMessage, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:98-99
  run routedMessageFailsNobodyTest = init
    .then(prepare({ route: RoutedMessage, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Broadcast.scala:37-39
  run logicBroadcastFailsNobodyTest = init
    .then(prepare({ route: LogicBroadcast, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:98-99
  run emptyGroupFailsNobodyTest = init
    .then(prepare({ route: EmptyGroup, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ScatterGatherFirstCompleted.scala:59-77
  run scatteredMessageFailsNobodyTest = init
    .then(prepare({ route: ScatteredMessage, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Listeners.scala:58-61
  run gossipMessageFailsNobodyTest = init
    .then(prepare({ route: GossipMessage, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:98-99
  run severalRouteesFailsNobodyTest = init
    .then(prepare({ route: SeveralRoutees, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:98-99
  run selectedRouteesFailsNobodyTest = init
    .then(prepare({ route: SelectedRoutees, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Router.scala:76-78
  run noRouteeFailsNobodyTest = init
    .then(prepare({ route: NoRoutee, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala:212-229
  run publisherHearsOfSubscriberTest = init
    .then(prepare({ route: PublishedEvent, listener: Panics, dropPanics: true }))
    .then(send)
    .expect(state.raised == ByListener and state.heard == 1 and state.errors == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala:102-105
  run quietEventLeavesNothingTest = init
    .then(prepare({ route: PublishedEvent, listener: Nobody, dropPanics: false }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 0 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:93-102
  run readerOfLogPublishesOnceTest = init
    .then(prepare({ route: BusEvent, listener: LogPublishes, dropPanics: true }))
    .then(send)
    .expect(state.errors == 1 and state.answers == 1 and state.raised == NoPanic and invariant)

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantPublishedEventEscapesTest = init
    .then(prepare({ route: PublishedEvent, listener: Nobody, dropPanics: true }))
    .then(mutantPublishedEventEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantStreamBehindSystemEscapesTest = init
    .then(prepare({ route: StreamBehindSystem, listener: Nobody, dropPanics: true }))
    .then(mutantStreamBehindSystemEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and systemLogsOnce(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantBusEventEscapesTest = init
    .then(prepare({ route: BusEvent, listener: Nobody, dropPanics: true }))
    .then(mutantBusEventEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantIgnoredMessageEscapesTest = init
    .then(prepare({ route: IgnoredMessage, listener: Nobody, dropPanics: true }))
    .then(mutantIgnoredMessageEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and systemLogsOnce(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantMissingSenderEscapesTest = init
    .then(prepare({ route: MissingSender, listener: Nobody, dropPanics: true }))
    .then(mutantMissingSenderEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and systemLogsOnce(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantPathBehindSystemEscapesTest = init
    .then(prepare({ route: PathBehindSystem, listener: Nobody, dropPanics: true }))
    .then(mutantPathBehindSystemEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and systemLogsOnce(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantSelectionBehindSystemEscapesTest = init
    .then(prepare({ route: SelectionBehindSystem, listener: Nobody, dropPanics: true }))
    .then(mutantSelectionBehindSystemEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and systemLogsOnce(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantDeadLettersBehindSystemEscapesTest = init
    .then(prepare({ route: DeadLettersBehindSystem, listener: Nobody, dropPanics: true }))
    .then(mutantDeadLettersBehindSystemEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and systemLogsOnce(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantStoppedFunctionEscapesTest = init
    .then(prepare({ route: StoppedFunction, listener: Nobody, dropPanics: true }))
    .then(mutantStoppedFunctionEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantPatternWithoutMatchEscapesTest = init
    .then(prepare({ route: PatternWithoutMatch, listener: Nobody, dropPanics: true }))
    .then(mutantPatternWithoutMatchEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantTempContainerEscapesTest = init
    .then(prepare({ route: TempContainer, listener: Nobody, dropPanics: true }))
    .then(mutantTempContainerEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantUnansweredIdentifyEscapesTest = init
    .then(prepare({ route: UnansweredIdentify, listener: Nobody, dropPanics: true }))
    .then(mutantUnansweredIdentifyEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantBroadcastMessageEscapesTest = init
    .then(prepare({ route: BroadcastMessage, listener: Nobody, dropPanics: true }))
    .then(mutantBroadcastMessageEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantRoutedMessageEscapesTest = init
    .then(prepare({ route: RoutedMessage, listener: Nobody, dropPanics: true }))
    .then(mutantRoutedMessageEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantLogicBroadcastEscapesTest = init
    .then(prepare({ route: LogicBroadcast, listener: Nobody, dropPanics: true }))
    .then(mutantLogicBroadcastEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantEmptyGroupEscapesTest = init
    .then(prepare({ route: EmptyGroup, listener: Nobody, dropPanics: true }))
    .then(mutantEmptyGroupEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantScatteredMessageEscapesTest = init
    .then(prepare({ route: ScatteredMessage, listener: Nobody, dropPanics: true }))
    .then(mutantScatteredMessageEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantGossipMessageEscapesTest = init
    .then(prepare({ route: GossipMessage, listener: Nobody, dropPanics: true }))
    .then(mutantGossipMessageEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantSeveralRouteesEscapesTest = init
    .then(prepare({ route: SeveralRoutees, listener: Nobody, dropPanics: true }))
    .then(mutantSeveralRouteesEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantSelectedRouteesEscapesTest = init
    .then(prepare({ route: SelectedRoutees, listener: Nobody, dropPanics: true }))
    .then(mutantSelectedRouteesEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantNoRouteeEscapesTest = init
    .then(prepare({ route: NoRoutee, listener: Nobody, dropPanics: true }))
    .then(mutantNoRouteeEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemLogsOnce` alone.
  run mutantDropIsSilentTest = init
    .then(prepare({ route: PublishedEvent, listener: Nobody, dropPanics: true }))
    .then(mutantDropIsSilent)
    .expect(not(systemLogsOnce(view(state))) and dropPanicStaysInside(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemLogsOnce` alone.
  run mutantDropIsLoggedTwiceTest = init
    .then(prepare({ route: TempContainer, listener: Nobody, dropPanics: true }))
    .then(mutantDropIsLoggedTwice)
    .expect(not(systemLogsOnce(view(state))) and dropPanicStaysInside(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `listenerPanicGoesOn`.
  run mutantPanicsMeetTest = init
    .then(prepare({ route: BusEvent, listener: Panics, dropPanics: true }))
    .then(mutantPanicsMeet)
    .expect(not(dropPanicStaysInside(view(state))) and not(listenerPanicGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `listenerPanicGoesOn` alone.
  run mutantListenerPanicIsLostTest = init
    .then(prepare({ route: PublishedEvent, listener: Panics, dropPanics: false }))
    .then(mutantListenerPanicIsLost)
    .expect(not(listenerPanicGoesOn(view(state))) and dropPanicStaysInside(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `listenerPanicGoesOn` alone.
  run mutantLogPanicGoesOnTest = init
    .then(prepare({ route: StoppedFunction, listener: LogPanics, dropPanics: true }))
    .then(mutantLogPanicGoesOn)
    .expect(not(listenerPanicGoesOn(view(state))) and dropPanicStaysInside(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `logComesToAnEnd` and `systemLogsOnce`.
  run mutantLogFeedsItselfTest = init
    .then(prepare({ route: PublishedEvent, listener: LogPublishes, dropPanics: true }))
    .then(mutantLogFeedsItself)
    .expect(not(logComesToAnEnd(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `valueGoesOnce` alone.
  run mutantValueStaysTest = init
    .then(prepare({ route: IgnoredMessage, listener: Nobody, dropPanics: false }))
    .then(mutantValueStays)
    .expect(not(valueGoesOnce(view(state))) and dropPanicStaysInside(view(state)))
    .expect(not(invariant))
}

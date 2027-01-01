// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a value that no actor takes and the sender on whose thread it is dropped (#3986).
//
// Pekko leaves an event without subscribers, and a message to a reference without an actor, to the
// garbage collector, and that fails nobody. Rust drops the value on the thread of the sender, and the
// `Drop` of a user may panic. That panic must not fail the sender, which is often an actor itself. A
// message for all routees of a router is such a value too, once none of them has kept it, and so is a
// message that ends in the dead letters (#3953).
//
// A running system logs the panic as one `Error`. Some ways belong to no system: the reference that
// ignores everything and the missing sender never know one, and the others outlive theirs. Nobody can
// log anything there, and the panic stays inside without a word, as for a message to a stopped actor.
//
// The panic of a subscriber or a routee is no such panic. It reaches the sender, as an exception does in Pekko,
// and the value is then dropped while it unwinds. What the reader of the log does with the `Error`
// reaches the sender no more than the drop does, because Pekko has no such line. The reader may also
// publish a value of the same kind. The panic of that one goes to the standard output, and not to the
// log again, or the two would call each other without end. The reader may tell the dead letters such a value
// instead. While a dead letter is published on the thread, that one only waits, and it goes when the report
// that it answers is over. It still belongs to that report, as in Pekko, which publishes it at once.
//
// A subscriber to the dead letters may raise more of them while it handles one. They wait in the queue of
// the trampoline of the system. When the subscriber panics, the queue drops them, each by itself: two of
// them that panic in one go would end the process. The cell of a stopped actor catches what a send to it
// throws, so there the panic of a subscriber is one more line in the log.
//
// A subscriber may also run the end of an actor whose mailbox still holds values. Without a publication under
// way, the clean-up of the mailbox drops each value itself, and the first panic ends it, as
// `classic_leftover_drop_boundary` states. Here the values wait in the queue as well, and the clean-up drops
// none of them. So it reaches all of them, and the publication of each one contains and logs its panic.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:395-400, actor/src/main/scala/org/apache/pekko/routing/Router.scala:76-139, actor/src/main/scala/org/apache/pekko/routing/Broadcast.scala:37-39, actor/src/main/scala/org/apache/pekko/routing/ScatterGatherFirstCompleted.scala:59-77, actor/src/main/scala/org/apache/pekko/routing/Listeners.scala:58-61, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:487, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:656-679, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:690-698, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:708-714, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:740-777, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:833-839, actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:208-271, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:93-102, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428, actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72, actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148, actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
// spec: actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala:102-105, actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala:212-229
// Differences: a value may panic as it is dropped, which the garbage collector never does; dead letters that a subscriber or the reader of the log raises wait behind the one under way, and the panic of a subscriber drops them.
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
  // The ways behind that end in the dead letters of a running system: a message to a stopped actor, to the
  // dead letters, and the same inside a `DeadLetter`, a message to a stopped function, to a path and to a
  // selection without an actor, and one that is marked for suppression. `SenderThreadLetter` is
  // `DeadLettersMessage` in a system whose trampoline keeps its queue on the thread of the sender.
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
    | StoppedActor
    | DeadLettersMessage
    | WrappedDeadLetter
    | StoppedFunctionMessage
    | MissingPath
    | MissingSelection
    | SuppressedMessage
    | SenderThreadLetter

  // fraktor-added: what the listener does. The first three are about the value, and the next three about the
  // `Error` in the log: its reader panics, publishes a value like the first one, or tells the dead letters
  // such a value. The four behind them are subscribers that bring `LETTERS` more values to the dead letters
  // while they hear of the first one. Two tell them to a stopped actor, and two run the end of an actor that
  // has them in its mailbox. The second of each two panics behind that. With the last one, a subscriber
  // panics at the value, and the reader of the log is that of `LogTells`.
  type Listener =
    | Nobody
    | Hears
    | Panics
    | LogPanics
    | LogPublishes
    | LogTells
    | RaisesLetters
    | RaisesAndPanics
    | CleansUp
    | CleansUpAndPanics
    | PanicsAndLogTells

  // fraktor-added: how many values a subscriber raises. Two that panic in one go end the process.
  pure val LETTERS: int = 2

  // fraktor-added: what reaches the sender. `Aborted` stands for the end of the process.
  type Raised = NoPanic | ByListener | ByDrop | Aborted

  // fraktor-added: a value that is about to be sent. Its drop may panic.
  type Case = { route: Route, listener: Listener, dropPanics: bool }

  // fraktor-added: what the end of a value shows outside. `letters` counts the values of the subscriber that are gone.
  type Contract = {
    route: Route,
    listener: Listener,
    dropPanics: bool,
    isSent: bool,
    heard: int,
    errors: int,
    dropped: int,
    answers: int,
    letters: int,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:708-714
  pure def endsAsDeadLetter(route: Route): bool =
    Set(
      StoppedActor,
      DeadLettersMessage,
      WrappedDeadLetter,
      StoppedFunctionMessage,
      MissingPath,
      MissingSelection,
      SuppressedMessage,
      SenderThreadLetter
    ).contains(route)

  // fraktor-added: whether the value goes while the thread still publishes its dead letter. On the other ways
  // the sender holds it until the publication is over.
  pure def goesInPublication(route: Route): bool =
    Set(StoppedActor, DeadLettersMessage, MissingPath, MissingSelection, SenderThreadLetter).contains(route)

  // fraktor-added: the ways on which the model lets a subscriber raise more values. One is under the catcher
  // of a cell, and the others have one trampoline each.
  pure def takesMoreLetters(route: Route): bool =
    Set(StoppedActor, WrappedDeadLetter, SenderThreadLetter).contains(route)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  pure def catchesListener(route: Route): bool = route == StoppedActor

  // fraktor-added: whether `listener` panics at the value itself.
  pure def panicsAtValue(listener: Listener): bool =
    Set(Panics, RaisesAndPanics, CleansUpAndPanics, PanicsAndLogTells).contains(listener)

  // fraktor-added: whether `listener` runs the clean-up of a mailbox in the publication of the value.
  pure def cleansUp(listener: Listener): bool = listener == CleansUp or listener == CleansUpAndPanics

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  // How many of the values in a mailbox its clean-up brings to the dead letters. Behind a publication under way
  // they only wait. Otherwise the clean-up drops each one, and the first panic ends it.
  pure def handedOver(inPublication: bool, dropPanics: bool): int =
    if (inPublication or not(dropPanics)) LETTERS else 1

  // fraktor-added: whether the reader of the log raises a value like the first one at each line.
  pure def answersLog(listener: Listener): bool = Set(LogPublishes, LogTells, PanicsAndLogTells).contains(listener)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:93-102
  // How many more lines the log gets for the value that its reader raises at a line. None, when the value counts as
  // a part of the report that it answers, also where it goes only behind that report.
  pure def echoes(inReport: bool): int = if (inReport) 0 else 1

  // fraktor-added: how many values `listener` raises.
  pure def raisedBy(listener: Listener): int =
    if (listener == RaisesLetters or listener == RaisesAndPanics or cleansUp(listener)) LETTERS else 0

  // fraktor-added: whether a running system is there to log the drop.
  pure def hasSystem(route: Route): bool = endsAsDeadLetter(route) or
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
    | Hears => goesToMany(route) or endsAsDeadLetter(route)
    | Panics => goesToMany(route) or endsAsDeadLetter(route)
    | LogPanics => hasSystem(route)
    | LogPublishes => hasSystem(route)
    | LogTells => hasSystem(route)
    | RaisesLetters => takesMoreLetters(route)
    | RaisesAndPanics => takesMoreLetters(route)
    | CleansUp => takesMoreLetters(route)
    | CleansUpAndPanics => takesMoreLetters(route)
    | PanicsAndLogTells => goesInPublication(route) and not(catchesListener(route))
  }

  // fraktor-added: how often a subscriber hears of a value. What it raises comes to it as well, unless its
  // panic has dropped that.
  pure def timesHeard(listener: Listener): int = match listener {
    | Nobody => 0
    | Hears => 1
    | Panics => 1
    | LogPanics => 0
    | LogPublishes => 0
    | LogTells => 0
    | RaisesLetters => 1 + LETTERS
    | RaisesAndPanics => 1
    | CleansUp => 1 + LETTERS
    | CleansUpAndPanics => 1
    | PanicsAndLogTells => 1
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  pure def listenerPanicGoesOn(c: Contract): bool =
    (c.raised == ByListener) == (c.isSent and panicsAtValue(c.listener) and not(catchesListener(c.route)))

  // fraktor-added: no panic of a drop reaches the sender, alone or with that of a listener.
  pure def dropPanicStaysInside(c: Contract): bool = c.raised != ByDrop and c.raised != Aborted

  // fraktor-added: the value is gone once, and so is each one that the subscriber has raised.
  pure def valueGoesOnce(c: Contract): bool = and {
    c.dropped == (if (c.isSent) 1 else 0),
    c.letters == (if (c.isSent) raisedBy(c.listener) else 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  pure def subscriberHears(c: Contract): bool =
    c.heard == (if (c.isSent) timesHeard(c.listener) else 0)

  // fraktor-added: a running system logs the panic of each drop once, and nobody logs it elsewhere. The cell
  // of a stopped actor logs the panic of a subscriber as well.
  pure def systemLogsOnce(c: Contract): bool = {
    val drops = if (c.dropPanics and hasSystem(c.route)) 1 + raisedBy(c.listener) else 0
    val caught = if (panicsAtValue(c.listener) and catchesListener(c.route)) 1 else 0
    c.errors == (if (c.isSent) drops + caught else 0)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:93-102
  pure def logComesToAnEnd(c: Contract): bool =
    c.answers == (if (answersLog(c.listener)) c.errors else 0) and c.answers <= 1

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
    NoRoutee,
    StoppedActor,
    DeadLettersMessage,
    WrappedDeadLetter,
    StoppedFunctionMessage,
    MissingPath,
    MissingSelection,
    SuppressedMessage,
    SenderThreadLetter
  )

  // fraktor-added: every way with each listener that hears of something there.
  pure val CASES: Set[Case] =
    tuples(
      ROUTES,
      Set(
        Nobody,
        Hears,
        Panics,
        LogPanics,
        LogPublishes,
        LogTells,
        RaisesLetters,
        RaisesAndPanics,
        CleansUp,
        CleansUpAndPanics,
        PanicsAndLogTells
      ),
      Set(false, true)
    )
      .filter(((r, l, _)) => listens(r, l))
      .map(((r, l, d)) => { route: r, listener: l, dropPanics: d })

  // fraktor-added: the ways in parts. The walks of one part are few enough for a small trace file.
  pure val LONELY: Set[Route] = Set(
    StreamBehindSystem,
    IgnoredMessage,
    MissingSender,
    PathBehindSystem,
    SelectionBehindSystem,
    DeadLettersBehindSystem,
    StoppedFunction,
    PatternWithoutMatch,
    TempContainer,
    UnansweredIdentify,
    EmptyGroup,
    NoRoutee
  )

  // fraktor-added: the buses, and the routers that give a value to all routees.
  pure val SHARED: Set[Route] =
    Set(PublishedEvent, BusEvent, BroadcastMessage, RoutedMessage, LogicBroadcast)

  // fraktor-added: the other ways to several routees.
  pure val SPREAD: Set[Route] = Set(ScatteredMessage, GossipMessage, SeveralRoutees, SelectedRoutees)

  // fraktor-added: the ways to the dead letters on which a subscriber may raise more.
  pure val QUEUED: Set[Route] = Set(StoppedActor, WrappedDeadLetter, SenderThreadLetter)

  // fraktor-added: the other ways to the dead letters.
  pure val POSTED: Set[Route] =
    Set(DeadLettersMessage, StoppedFunctionMessage, MissingPath, MissingSelection, SuppressedMessage)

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
    letters: int,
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
    letters: 0,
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
    letters: s.letters,
    raised: s.raised,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  pure def listenerPanicked(s: State): State =
    if (catchesListener(s.route)) { ...s, errors: s.errors + 1 } else { ...s, raised: ByListener }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  pure def delivered(s: State): State = match s.listener {
    | Hears => { ...s, heard: 1 }
    | Panics => listenerPanicked({ ...s, heard: 1 })
    | Nobody => s
    | LogPanics => s
    | LogPublishes => s
    | LogTells => s
    | RaisesLetters => { ...s, heard: 1 + LETTERS, letters: LETTERS }
    | RaisesAndPanics => listenerPanicked({ ...s, heard: 1, letters: LETTERS })
    | CleansUp => { ...s, heard: 1 + handedOver(true, s.dropPanics), letters: LETTERS }
    | CleansUpAndPanics => listenerPanicked({ ...s, heard: 1, letters: LETTERS })
    | PanicsAndLogTells => listenerPanicked({ ...s, heard: 1 })
  }

  // fraktor-added: the system gets one line about each drop. The value that the reader of the log raises at
  // that line goes as well, and its panic goes to the standard output.
  pure def logged(s: State): State =
    if (not(hasSystem(s.route))) s
    else if (not(answersLog(s.listener))) { ...s, errors: s.errors + 1 + s.letters }
    else { ...s, errors: s.errors + 1 + echoes(true), answers: s.answers + 1 + echoes(true) }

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

  // fraktor-added: a value whose drop panics, for `listener`, which `prepareAny` rarely picks.
  action prepareFor(listener: Listener): bool = {
    nondet parcel = CASES.filter(c => c.listener == listener and c.dropPanics).oneOf()
    prepare(parcel)
  }

  // fraktor-added: the value whose drop panics, on `route`, for `listener`.
  action prepareOne(route: Route, listener: Listener): bool = {
    nondet parcel = CASES.filter(c => c.route == route and c.listener == listener and c.dropPanics).oneOf()
    prepare(parcel)
  }

  // fraktor-added: any of the values that go along one of `routes`.
  action prepareAlong(routes: Set[Route]): bool = {
    nondet parcel = CASES.filter(c => routes.contains(c.route)).oneOf()
    prepare(parcel)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:656-662
  action send: bool = all {
    state.progress == Ready,
    not(cleansUp(state.listener)),
    state' = sent(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  // The same, and a subscriber runs the clean-up of a mailbox while the value is published on this thread. The
  // values in the mailbox wait behind it.
  action cleanUpInPublication: bool = all {
    state.progress == Ready,
    cleansUp(state.listener),
    state' = sent(state),
  }

  // fraktor-added: stutters behind the end of the value.
  action rest: bool = all {
    state.progress == Sent,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { prepareAny, send, cleanUpInPublication, rest }

  // fraktor-added: the walks of `step` along the ways in `LONELY`.
  action stepLonely: bool = any { prepareAlong(LONELY), send, rest }

  // fraktor-added: the walks of `step` along the ways in `SHARED`.
  action stepShared: bool = any { prepareAlong(SHARED), send, rest }

  // fraktor-added: the walks of `step` along the ways in `SPREAD`.
  action stepSpread: bool = any { prepareAlong(SPREAD), send, rest }

  // fraktor-added: the walks of `step` along the ways in `QUEUED`.
  action stepQueued: bool = any { prepareAlong(QUEUED), send, cleanUpInPublication, rest }

  // fraktor-added: the walks of `step` along the ways in `POSTED`.
  action stepPosted: bool = any { prepareAlong(POSTED), send, rest }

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

  // fraktor-added: negative control, the drop on `StoppedActor` is in the open (#3953).
  action mutantStoppedActorEscapes: bool = escapeAt(StoppedActor)

  // fraktor-added: negative control, the drop on `DeadLettersMessage` is in the open (#3953).
  action mutantDeadLettersMessageEscapes: bool = escapeAt(DeadLettersMessage)

  // fraktor-added: negative control, the drop on `WrappedDeadLetter` is in the open (#3953).
  action mutantWrappedDeadLetterEscapes: bool = escapeAt(WrappedDeadLetter)

  // fraktor-added: negative control, the drop on `StoppedFunctionMessage` is in the open (#3953).
  action mutantStoppedFunctionMessageEscapes: bool = escapeAt(StoppedFunctionMessage)

  // fraktor-added: negative control, the drop on `MissingPath` is in the open (#3953).
  action mutantMissingPathEscapes: bool = escapeAt(MissingPath)

  // fraktor-added: negative control, the drop on `MissingSelection` is in the open (#3953).
  action mutantMissingSelectionEscapes: bool = escapeAt(MissingSelection)

  // fraktor-added: negative control, the drop on `SuppressedMessage` is in the open (#3953).
  action mutantSuppressedMessageEscapes: bool = escapeAt(SuppressedMessage)

  // fraktor-added: negative control, the drop on `SenderThreadLetter` is in the open (#3953).
  action mutantSenderThreadLetterEscapes: bool = escapeAt(SenderThreadLetter)

  // fraktor-added: the queue of the trampoline on `route` drops what waits in one go.
  action queueGoesAtOnce(route: Route): bool = all {
    state.progress == Ready,
    state.route == route,
    state.listener == RaisesAndPanics,
    state.dropPanics,
    state' = { ...sent(state), raised: Aborted },
  }

  // fraktor-added: negative control, the trampoline of the kernel drops its queue in one go (#3953).
  action mutantSharedQueueGoesAtOnce: bool = queueGoesAtOnce(WrappedDeadLetter)

  // fraktor-added: negative control, the trampoline on the thread of the sender drops its queue in one go (#3953).
  action mutantThreadQueueGoesAtOnce: bool = queueGoesAtOnce(SenderThreadLetter)

  // fraktor-added: negative control, the system says nothing of the letters that the queue drops.
  action mutantQueueIsSilent: bool = all {
    state.progress == Ready,
    state.route == WrappedDeadLetter,
    state.listener == RaisesAndPanics,
    state.dropPanics,
    state' = { ...sent(state), errors: 1 },
  }

  // fraktor-added: negative control, the letters stay in the queue behind the panic of a subscriber.
  action mutantQueueStays: bool = all {
    state.progress == Ready,
    state.route == SenderThreadLetter,
    state.listener == RaisesAndPanics,
    state.dropPanics,
    state' = { ...sent(state), errors: 1, letters: 0 },
  }

  // fraktor-added: negative control, the clean-up of a mailbox drops its values itself behind a publication under
  // way, so the first panic ends it, and no system hears of that (#3953).
  action mutantCleanupEndsEarly: bool = all {
    state.progress == Ready,
    state.route == WrappedDeadLetter,
    state.listener == CleansUp,
    state.dropPanics,
    state' = { ...sent(state), heard: 1 + handedOver(false, state.dropPanics), errors: 1 },
  }

  // fraktor-added: negative control, the publications of what a mailbox has left keep the panics inside without a
  // word (#3953).
  action mutantCleanupIsSilent: bool = all {
    state.progress == Ready,
    state.route == StoppedActor,
    state.listener == CleansUp,
    state.dropPanics,
    state' = { ...sent(state), errors: 1 },
  }

  // fraktor-added: negative control, the panic of a subscriber drops what a mailbox has left in one go (#3953).
  action mutantCleanupGoesAtOnce: bool = all {
    state.progress == Ready,
    state.route == SenderThreadLetter,
    state.listener == CleansUpAndPanics,
    state.dropPanics,
    state' = { ...sent(state), raised: Aborted },
  }

  // fraktor-added: negative control, the cell of a stopped actor lets the panic of a subscriber through.
  action mutantCellPassesPanicOn: bool = all {
    state.progress == Ready,
    state.route == StoppedActor,
    state.listener == Panics,
    state.dropPanics,
    state' = { ...sent(state), errors: 1, raised: ByListener },
  }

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
    not(catchesListener(state.route)),
    state.dropPanics,
    state' = { ...sent(state), raised: Aborted },
  }

  // fraktor-added: negative control, the publisher does not hear of the panic of a subscriber.
  action mutantListenerPanicIsLost: bool = all {
    state.progress == Ready,
    state.listener == Panics,
    not(catchesListener(state.route)),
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

  // fraktor-added: the letter that the reader of the log tells on `route` has left the report that it answers, so its
  // drop is one more line. The reader answers that one as well.
  action letterFeedsLog(route: Route, listener: Listener): bool = all {
    state.progress == Ready,
    state.route == route,
    state.listener == listener,
    state.dropPanics,
    state' = { ...sent(state), errors: 1 + echoes(false), answers: 1 + echoes(false) },
  }

  // fraktor-added: negative control, a letter in the trampoline of the kernel has left its report (#3953).
  action mutantSharedQueueFeedsLog: bool = letterFeedsLog(DeadLettersMessage, LogTells)

  // fraktor-added: negative control, a letter in the trampoline on the thread of the sender has left its report (#3953).
  action mutantThreadQueueFeedsLog: bool = letterFeedsLog(SenderThreadLetter, LogTells)

  // fraktor-added: negative control, a letter that a queue drops unheard has left its report (#3953).
  action mutantDroppedLetterFeedsLog: bool = letterFeedsLog(DeadLettersMessage, PanicsAndLogTells)

  // fraktor-added: negative control, the kernel forgets the value instead of dropping it.
  action mutantValueStays: bool = all {
    state.progress == Ready,
    state' = { ...sent(state), dropped: 0 },
  }

  // fraktor-added: walks that may take `mutantPublishedEventEscapes`.
  action mutantStepPublishedEventEscapes: bool = any { prepareOne(PublishedEvent, Nobody), send, rest, mutantPublishedEventEscapes }

  // fraktor-added: walks that may take `mutantStreamBehindSystemEscapes`.
  action mutantStepStreamBehindSystemEscapes: bool = any { prepareOne(StreamBehindSystem, Nobody), send, rest, mutantStreamBehindSystemEscapes }

  // fraktor-added: walks that may take `mutantBusEventEscapes`.
  action mutantStepBusEventEscapes: bool = any { prepareOne(BusEvent, Nobody), send, rest, mutantBusEventEscapes }

  // fraktor-added: walks that may take `mutantIgnoredMessageEscapes`.
  action mutantStepIgnoredMessageEscapes: bool = any { prepareOne(IgnoredMessage, Nobody), send, rest, mutantIgnoredMessageEscapes }

  // fraktor-added: walks that may take `mutantMissingSenderEscapes`.
  action mutantStepMissingSenderEscapes: bool = any { prepareOne(MissingSender, Nobody), send, rest, mutantMissingSenderEscapes }

  // fraktor-added: walks that may take `mutantPathBehindSystemEscapes`.
  action mutantStepPathBehindSystemEscapes: bool = any { prepareOne(PathBehindSystem, Nobody), send, rest, mutantPathBehindSystemEscapes }

  // fraktor-added: walks that may take `mutantSelectionBehindSystemEscapes`.
  action mutantStepSelectionBehindSystemEscapes: bool = any { prepareOne(SelectionBehindSystem, Nobody), send, rest, mutantSelectionBehindSystemEscapes }

  // fraktor-added: walks that may take `mutantDeadLettersBehindSystemEscapes`.
  action mutantStepDeadLettersBehindSystemEscapes: bool = any { prepareOne(DeadLettersBehindSystem, Nobody), send, rest, mutantDeadLettersBehindSystemEscapes }

  // fraktor-added: walks that may take `mutantStoppedFunctionEscapes`.
  action mutantStepStoppedFunctionEscapes: bool = any { prepareOne(StoppedFunction, Nobody), send, rest, mutantStoppedFunctionEscapes }

  // fraktor-added: walks that may take `mutantPatternWithoutMatchEscapes`.
  action mutantStepPatternWithoutMatchEscapes: bool = any { prepareOne(PatternWithoutMatch, Nobody), send, rest, mutantPatternWithoutMatchEscapes }

  // fraktor-added: walks that may take `mutantTempContainerEscapes`.
  action mutantStepTempContainerEscapes: bool = any { prepareOne(TempContainer, Nobody), send, rest, mutantTempContainerEscapes }

  // fraktor-added: walks that may take `mutantUnansweredIdentifyEscapes`.
  action mutantStepUnansweredIdentifyEscapes: bool = any { prepareOne(UnansweredIdentify, Nobody), send, rest, mutantUnansweredIdentifyEscapes }

  // fraktor-added: walks that may take `mutantBroadcastMessageEscapes`.
  action mutantStepBroadcastMessageEscapes: bool = any { prepareOne(BroadcastMessage, Nobody), send, rest, mutantBroadcastMessageEscapes }

  // fraktor-added: walks that may take `mutantRoutedMessageEscapes`.
  action mutantStepRoutedMessageEscapes: bool = any { prepareOne(RoutedMessage, Nobody), send, rest, mutantRoutedMessageEscapes }

  // fraktor-added: walks that may take `mutantLogicBroadcastEscapes`.
  action mutantStepLogicBroadcastEscapes: bool = any { prepareOne(LogicBroadcast, Nobody), send, rest, mutantLogicBroadcastEscapes }

  // fraktor-added: walks that may take `mutantEmptyGroupEscapes`.
  action mutantStepEmptyGroupEscapes: bool = any { prepareOne(EmptyGroup, Nobody), send, rest, mutantEmptyGroupEscapes }

  // fraktor-added: walks that may take `mutantScatteredMessageEscapes`.
  action mutantStepScatteredMessageEscapes: bool = any { prepareOne(ScatteredMessage, Nobody), send, rest, mutantScatteredMessageEscapes }

  // fraktor-added: walks that may take `mutantGossipMessageEscapes`.
  action mutantStepGossipMessageEscapes: bool = any { prepareOne(GossipMessage, Nobody), send, rest, mutantGossipMessageEscapes }

  // fraktor-added: walks that may take `mutantSeveralRouteesEscapes`.
  action mutantStepSeveralRouteesEscapes: bool = any { prepareOne(SeveralRoutees, Nobody), send, rest, mutantSeveralRouteesEscapes }

  // fraktor-added: walks that may take `mutantSelectedRouteesEscapes`.
  action mutantStepSelectedRouteesEscapes: bool = any { prepareOne(SelectedRoutees, Nobody), send, rest, mutantSelectedRouteesEscapes }

  // fraktor-added: walks that may take `mutantNoRouteeEscapes`.
  action mutantStepNoRouteeEscapes: bool = any { prepareOne(NoRoutee, Nobody), send, rest, mutantNoRouteeEscapes }

  // fraktor-added: walks that may take `mutantStoppedActorEscapes`.
  action mutantStepStoppedActorEscapes: bool = any { prepareOne(StoppedActor, Nobody), send, rest, mutantStoppedActorEscapes }

  // fraktor-added: walks that may take `mutantDeadLettersMessageEscapes`.
  action mutantStepDeadLettersMessageEscapes: bool = any { prepareOne(DeadLettersMessage, Nobody), send, rest, mutantDeadLettersMessageEscapes }

  // fraktor-added: walks that may take `mutantWrappedDeadLetterEscapes`.
  action mutantStepWrappedDeadLetterEscapes: bool = any { prepareOne(WrappedDeadLetter, Nobody), send, rest, mutantWrappedDeadLetterEscapes }

  // fraktor-added: walks that may take `mutantStoppedFunctionMessageEscapes`.
  action mutantStepStoppedFunctionMessageEscapes: bool = any { prepareOne(StoppedFunctionMessage, Nobody), send, rest, mutantStoppedFunctionMessageEscapes }

  // fraktor-added: walks that may take `mutantMissingPathEscapes`.
  action mutantStepMissingPathEscapes: bool = any { prepareOne(MissingPath, Nobody), send, rest, mutantMissingPathEscapes }

  // fraktor-added: walks that may take `mutantMissingSelectionEscapes`.
  action mutantStepMissingSelectionEscapes: bool = any { prepareOne(MissingSelection, Nobody), send, rest, mutantMissingSelectionEscapes }

  // fraktor-added: walks that may take `mutantSuppressedMessageEscapes`.
  action mutantStepSuppressedMessageEscapes: bool = any { prepareOne(SuppressedMessage, Nobody), send, rest, mutantSuppressedMessageEscapes }

  // fraktor-added: walks that may take `mutantSenderThreadLetterEscapes`.
  action mutantStepSenderThreadLetterEscapes: bool = any { prepareOne(SenderThreadLetter, Nobody), send, rest, mutantSenderThreadLetterEscapes }

  // fraktor-added: walks that may take `mutantSharedQueueGoesAtOnce`.
  action mutantStepSharedQueueGoesAtOnce: bool = any { prepareOne(WrappedDeadLetter, RaisesAndPanics), send, rest, mutantSharedQueueGoesAtOnce }

  // fraktor-added: walks that may take `mutantThreadQueueGoesAtOnce`.
  action mutantStepThreadQueueGoesAtOnce: bool = any { prepareOne(SenderThreadLetter, RaisesAndPanics), send, rest, mutantThreadQueueGoesAtOnce }

  // fraktor-added: walks that may take `mutantQueueIsSilent`.
  action mutantStepQueueIsSilent: bool = any { prepareOne(WrappedDeadLetter, RaisesAndPanics), send, rest, mutantQueueIsSilent }

  // fraktor-added: walks that may take `mutantQueueStays`.
  action mutantStepQueueStays: bool = any { prepareOne(SenderThreadLetter, RaisesAndPanics), send, rest, mutantQueueStays }

  // fraktor-added: walks that may take `mutantCleanupEndsEarly`.
  action mutantStepCleanupEndsEarly: bool = any { prepareOne(WrappedDeadLetter, CleansUp), cleanUpInPublication, rest, mutantCleanupEndsEarly }

  // fraktor-added: walks that may take `mutantCleanupIsSilent`.
  action mutantStepCleanupIsSilent: bool = any { prepareOne(StoppedActor, CleansUp), cleanUpInPublication, rest, mutantCleanupIsSilent }

  // fraktor-added: walks that may take `mutantCleanupGoesAtOnce`.
  action mutantStepCleanupGoesAtOnce: bool = any { prepareOne(SenderThreadLetter, CleansUpAndPanics), cleanUpInPublication, rest, mutantCleanupGoesAtOnce }

  // fraktor-added: walks that may take `mutantCellPassesPanicOn`.
  action mutantStepCellPassesPanicOn: bool = any { prepareOne(StoppedActor, Panics), send, rest, mutantCellPassesPanicOn }

  // fraktor-added: walks that may take `mutantDropIsSilent`.
  action mutantStepDropIsSilent: bool = any { prepareOne(PublishedEvent, Nobody), send, rest, mutantDropIsSilent }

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

  // fraktor-added: walks that may take `mutantSharedQueueFeedsLog`.
  action mutantStepSharedQueueFeedsLog: bool = any { prepareOne(DeadLettersMessage, LogTells), send, rest, mutantSharedQueueFeedsLog }

  // fraktor-added: walks that may take `mutantThreadQueueFeedsLog`.
  action mutantStepThreadQueueFeedsLog: bool = any { prepareOne(SenderThreadLetter, LogTells), send, rest, mutantThreadQueueFeedsLog }

  // fraktor-added: walks that may take `mutantDroppedLetterFeedsLog`.
  action mutantStepDroppedLetterFeedsLog: bool = any { prepareOne(DeadLettersMessage, PanicsAndLogTells), send, rest, mutantDroppedLetterFeedsLog }

  // fraktor-added: walks that may take `mutantValueStays`.
  action mutantStepValueStays: bool = any { prepareAny, send, cleanUpInPublication, rest, mutantValueStays }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.progress != Sent implies (state.heard == 0 and state.errors == 0 and state.answers == 0 and state.letters == 0),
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72
  run stoppedActorFailsNobodyTest = init
    .then(prepare({ route: StoppedActor, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:708-714
  run deadLettersMessageFailsNobodyTest = init
    .then(prepare({ route: DeadLettersMessage, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:711
  run wrappedDeadLetterFailsNobodyTest = init
    .then(prepare({ route: WrappedDeadLetter, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:833-839
  run stoppedFunctionMessageFailsNobodyTest = init
    .then(prepare({ route: StoppedFunctionMessage, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:656-662
  run missingPathFailsNobodyTest = init
    .then(prepare({ route: MissingPath, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:231-235
  run missingSelectionFailsNobodyTest = init
    .then(prepare({ route: MissingSelection, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:690-698
  run suppressedMessageFailsNobodyTest = init
    .then(prepare({ route: SuppressedMessage, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:711
  run senderThreadLetterFailsNobodyTest = init
    .then(prepare({ route: SenderThreadLetter, listener: Nobody, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 1 and state.dropped == 1 and invariant)

  // fraktor-added: the panic of a subscriber drops what waits in the queue of the kernel.
  run lettersInSharedQueueGoOneByOneTest = init
    .then(prepare({ route: WrappedDeadLetter, listener: RaisesAndPanics, dropPanics: true }))
    .then(send)
    .expect(state.raised == ByListener and state.letters == LETTERS and state.errors == 1 + LETTERS and invariant)

  // fraktor-added: the panic of a subscriber drops what waits in the queue of the thread of the sender.
  run lettersInThreadQueueGoOneByOneTest = init
    .then(prepare({ route: SenderThreadLetter, listener: RaisesAndPanics, dropPanics: true }))
    .then(send)
    .expect(state.raised == ByListener and state.letters == LETTERS and state.errors == 1 + LETTERS and invariant)

  // fraktor-added: what a subscriber raises is published behind it.
  run raisedLettersAreHeardTest = init
    .then(prepare({ route: WrappedDeadLetter, listener: RaisesLetters, dropPanics: true }))
    .then(send)
    .expect(state.heard == 1 + LETTERS and state.errors == 1 + LETTERS and state.raised == NoPanic and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:422-428
  run cleanupInPublicationReachesEveryValueTest = init
    .then(prepare({ route: WrappedDeadLetter, listener: CleansUp, dropPanics: true }))
    .then(cleanUpInPublication)
    .expect(state.heard == 1 + LETTERS and state.letters == LETTERS and state.errors == 1 + LETTERS)
    .expect(state.raised == NoPanic and handedOver(true, true) > handedOver(false, true) and invariant)

  // fraktor-added: the panic of a subscriber drops what the clean-up has brought to the queue.
  run cleanupBehindPanicGoesOneByOneTest = init
    .then(prepare({ route: SenderThreadLetter, listener: CleansUpAndPanics, dropPanics: true }))
    .then(cleanUpInPublication)
    .expect(state.raised == ByListener and state.letters == LETTERS and state.errors == 1 + LETTERS and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  run cellOfStoppedActorCatchesSubscriberTest = init
    .then(prepare({ route: StoppedActor, listener: Panics, dropPanics: true }))
    .then(send)
    .expect(state.raised == NoPanic and state.errors == 2 and state.dropped == 1 and invariant)

  // fraktor-added: the walks in parts leave no way out, and take none twice.
  run partsHoldEveryRouteOnceTest = init
    .expect(LONELY.union(SHARED).union(SPREAD).union(QUEUED).union(POSTED) == ROUTES)
    .expect(LONELY.size() + SHARED.size() + SPREAD.size() + QUEUED.size() + POSTED.size() == ROUTES.size())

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:93-102
  // The letter waits behind the one under way, and its report is over when it goes.
  run readerOfLogTellsDeadLettersOnceTest = init
    .then(prepare({ route: DeadLettersMessage, listener: LogTells, dropPanics: true }))
    .then(send)
    .expect(state.errors == 1 and state.answers == 1 and state.raised == NoPanic)
    .expect(echoes(true) < echoes(false) and invariant)

  // fraktor-added: the panic of a subscriber drops the letter that the reader of the log has told, unheard.
  run letterOfReaderBehindPanicIsNotLoggedTest = init
    .then(prepare({ route: SenderThreadLetter, listener: PanicsAndLogTells, dropPanics: true }))
    .then(send)
    .expect(state.heard == 1 and state.errors == 1 and state.answers == 1 and state.raised == ByListener and invariant)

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

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantStoppedActorEscapesTest = init
    .then(prepare({ route: StoppedActor, listener: Nobody, dropPanics: true }))
    .then(mutantStoppedActorEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantDeadLettersMessageEscapesTest = init
    .then(prepare({ route: DeadLettersMessage, listener: Nobody, dropPanics: true }))
    .then(mutantDeadLettersMessageEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantWrappedDeadLetterEscapesTest = init
    .then(prepare({ route: WrappedDeadLetter, listener: Nobody, dropPanics: true }))
    .then(mutantWrappedDeadLetterEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantStoppedFunctionMessageEscapesTest = init
    .then(prepare({ route: StoppedFunctionMessage, listener: Nobody, dropPanics: true }))
    .then(mutantStoppedFunctionMessageEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantMissingPathEscapesTest = init
    .then(prepare({ route: MissingPath, listener: Nobody, dropPanics: true }))
    .then(mutantMissingPathEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantMissingSelectionEscapesTest = init
    .then(prepare({ route: MissingSelection, listener: Nobody, dropPanics: true }))
    .then(mutantMissingSelectionEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantSuppressedMessageEscapesTest = init
    .then(prepare({ route: SuppressedMessage, listener: Nobody, dropPanics: true }))
    .then(mutantSuppressedMessageEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `systemLogsOnce`.
  run mutantSenderThreadLetterEscapesTest = init
    .then(prepare({ route: SenderThreadLetter, listener: Nobody, dropPanics: true }))
    .then(mutantSenderThreadLetterEscapes)
    .expect(not(dropPanicStaysInside(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `listenerPanicGoesOn`.
  run mutantSharedQueueGoesAtOnceTest = init
    .then(prepare({ route: WrappedDeadLetter, listener: RaisesAndPanics, dropPanics: true }))
    .then(mutantSharedQueueGoesAtOnce)
    .expect(not(dropPanicStaysInside(view(state))) and not(listenerPanicGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `listenerPanicGoesOn`.
  run mutantThreadQueueGoesAtOnceTest = init
    .then(prepare({ route: SenderThreadLetter, listener: RaisesAndPanics, dropPanics: true }))
    .then(mutantThreadQueueGoesAtOnce)
    .expect(not(dropPanicStaysInside(view(state))) and not(listenerPanicGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemLogsOnce` alone.
  run mutantQueueIsSilentTest = init
    .then(prepare({ route: WrappedDeadLetter, listener: RaisesAndPanics, dropPanics: true }))
    .then(mutantQueueIsSilent)
    .expect(not(systemLogsOnce(view(state))) and valueGoesOnce(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `valueGoesOnce` and `systemLogsOnce`.
  run mutantQueueStaysTest = init
    .then(prepare({ route: SenderThreadLetter, listener: RaisesAndPanics, dropPanics: true }))
    .then(mutantQueueStays)
    .expect(not(valueGoesOnce(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `subscriberHears` and `systemLogsOnce`.
  run mutantCleanupEndsEarlyTest = init
    .then(prepare({ route: WrappedDeadLetter, listener: CleansUp, dropPanics: true }))
    .then(mutantCleanupEndsEarly)
    .expect(not(subscriberHears(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemLogsOnce` alone.
  run mutantCleanupIsSilentTest = init
    .then(prepare({ route: StoppedActor, listener: CleansUp, dropPanics: true }))
    .then(mutantCleanupIsSilent)
    .expect(subscriberHears(view(state)) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `listenerPanicGoesOn`.
  run mutantCleanupGoesAtOnceTest = init
    .then(prepare({ route: SenderThreadLetter, listener: CleansUpAndPanics, dropPanics: true }))
    .then(mutantCleanupGoesAtOnce)
    .expect(not(dropPanicStaysInside(view(state))) and not(listenerPanicGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `listenerPanicGoesOn` and `systemLogsOnce`.
  run mutantCellPassesPanicOnTest = init
    .then(prepare({ route: StoppedActor, listener: Panics, dropPanics: true }))
    .then(mutantCellPassesPanicOn)
    .expect(not(listenerPanicGoesOn(view(state))) and not(systemLogsOnce(view(state))))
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

  // fraktor-added: negative control breaks `logComesToAnEnd` and `systemLogsOnce`.
  run mutantSharedQueueFeedsLogTest = init
    .then(prepare({ route: DeadLettersMessage, listener: LogTells, dropPanics: true }))
    .then(mutantSharedQueueFeedsLog)
    .expect(not(logComesToAnEnd(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `logComesToAnEnd` and `systemLogsOnce`.
  run mutantThreadQueueFeedsLogTest = init
    .then(prepare({ route: SenderThreadLetter, listener: LogTells, dropPanics: true }))
    .then(mutantThreadQueueFeedsLog)
    .expect(not(logComesToAnEnd(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `logComesToAnEnd` and `systemLogsOnce`.
  run mutantDroppedLetterFeedsLogTest = init
    .then(prepare({ route: DeadLettersMessage, listener: PanicsAndLogTells, dropPanics: true }))
    .then(mutantDroppedLetterFeedsLog)
    .expect(not(logComesToAnEnd(view(state))) and not(systemLogsOnce(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `valueGoesOnce` alone.
  run mutantValueStaysTest = init
    .then(prepare({ route: IgnoredMessage, listener: Nobody, dropPanics: false }))
    .then(mutantValueStays)
    .expect(not(valueGoesOnce(view(state))) and dropPanicStaysInside(view(state)))
    .expect(not(invariant))
}

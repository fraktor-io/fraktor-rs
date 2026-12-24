// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// How a parent creates a child: it reserves the name, builds the child, shows
// it and starts it. Meanwhile others send to the child, ask for its name and
// stop the parent.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
// - `makeChild` (actor/dungeon/Children.scala:313-350). A parent that is
//   terminating refuses the child (:313). `reserveChild` keeps the name for it
//   (:316, 159-162), unless somebody has the name
//   (actor/dungeon/ChildrenContainer.scala:142-145, 205-210). `actorOf` builds
//   the child (:321), and `unreserveChild` gives the name back when that throws
//   (:332, 336). The child gets a suspend for each one of its parent
//   (:339-347). `initChild` puts it in the place of the reservation (:348,
//   169-179), and `start` comes last (:349).
// - `init` (actor/dungeon/Dispatch.scala:78-115). `Create` is the first message
//   of the child, before anybody can reach it.
// - `suspend` (actor/dungeon/Dispatch.scala:151-153) and a normal message each
//   ask for a run of the child (dispatch/Dispatcher.scala:80-84, 94-98).
// - `start` (actor/dungeon/Dispatch.scala:130-134) registers the child with its
//   dispatcher, and then asks for a run of `Create`
//   (dispatch/AbstractDispatcher.scala:196-199). When `register` throws, the
//   caller of `actorOf` gets the exception, and nobody asks for that run. The
//   child waits with its `Create` for the next message.
// - `terminate` (actor/dungeon/FaultHandling.scala:181-212). A parent stops its
//   children and waits for them. A reservation is no child
//   (actor/dungeon/ChildrenContainer.scala:62-74), so the parent does not wait
//   for it.
//
// Changed on purpose, both until each parent holds its children itself
// (docs/pekko-differences/2440-actor-table-per-system.yaml):
// - A parent that has stopped since the reservation refuses the child at
//   `Show`. Pekko's `initChild` finds no reservation then and does nothing, and
//   the caller gets a child without a parent.
// - The inherited suspends ask for their run at `Show`, and in Pekko a moment
//   before it. Whoever runs an actor here needs its entry in the table of all
//   actors, which it gets there.
//
// What Rust adds: the reservation is a value, and its `Drop` gives the name
// back, however the creator leaves before `Show`. No lock is held while the code
// of the user makes the queue or registers the child, so that code can send, ask
// for the name and stop the parent, too.
//
// Left out: a child that waits until its parent starts it (unstarted_queue.qnt,
// top_level_attach.qnt), the `Supervise` for the parent
// (child_announcement.qnt), the name after the child
// (child_name_reservation.qnt), the steps of one send and of one run
// (mailbox_scheduling.qnt), and a message that the stop of the child overtakes,
// which goes to dead letters.
//
// Every action happens at most once, except a run, which the start, a message
// and the stop may each bring. So no trace is longer than 9 steps, and
// `quint verify` with that many covers them all.
module actor_creation {
  // Integers instead of tagged unions, because Apalache is slow on those.

  // How far the creator is.
  type Creator = int
  pure val Begins: Creator = 0
  // It has the name, and makes the mailbox of the child.
  pure val Builds: Creator = 1
  // The child is there, and its dispatcher registers it.
  pure val Registers: Creator = 2
  // The caller has the child.
  pure val Done: Creator = 3
  // The caller has an error, and there is no child.
  pure val Refused: Creator = 4
  // `register` has thrown to the caller, and the child stays.
  pure val Threw: Creator = 5

  // Who has the name.
  type Name = int
  pure val Free: Name = 0
  pure val Reserved: Name = 1
  pure val TheChild: Name = 2
  // The child of the other creation.
  pure val AnotherChild: Name = 3

  type Parent = int
  pure val Lives: Parent = 0
  pure val WaitsForTheChild: Parent = 1
  pure val Ended: Parent = 2

  // What the other creation got.
  type Answer = int
  pure val NotAsked: Answer = 0
  pure val TheName: Answer = 1
  pure val ARefusal: Answer = 2

  // Something for the mailbox of the child.
  type Stage = int
  pure val NotQueued: Stage = 0
  pure val Queued: Stage = 1
  pure val Handled: Stage = 2
  // Taken by a child that had not started.
  pure val Lost: Stage = 3

  type Mode = int
  pure val Normal: Mode = 0
  // Others find the child before its `Create`, its suspends or its entry in the
  // table are there. The creator puts them there when it starts the child.
  pure val ShowBeforeCreate: Mode = 1
  pure val ShowBeforeSuspends: Mode = 2
  pure val ShowBeforeTheTable: Mode = 3
  // The creator does not look whether the parent has stopped.
  pure val ShowWithoutALook: Mode = 4
  pure val SuspendsBringNoRun: Mode = 5
  pure val StartBringsNoRun: Mode = 6
  pure val ThrowBringsARun: Mode = 7
  // A creation that fails keeps the name.
  pure val KeepTheName: Mode = 8
  // Another creation takes a reserved name.
  pure val TakeAReservedName: Mode = 9
  // A parent that stops waits for a reservation as for a child.
  pure val WaitForAReservation: Mode = 10
  pure val replayMode = Normal

  type State = {
    // Whether the parent is suspended. Such a parent creates the child in its
    // own turn, so it does not stop meanwhile, and nobody else asks it for a
    // child. Any other parent is `/user`, of which everybody can ask both.
    suspended: bool,
    creator: Creator,
    name: Name,
    // Whether the table of all actors holds the child.
    inTable: bool,
    parent: Parent,
    other: Answer,
    create: Stage,
    suspends: Stage,
    message: Stage,
    stop: Stage,
    // Whether a run of the child waits for a thread.
    scheduled: bool,
  }

  type Action =
    | Init({ suspended: bool })
    | Reserve
    | Refuse
    | Show
    | Start
    | Throw
    | Ask
    | Send
    | StopParent
    | Run

  var lastAction: Action
  var s: State

  action initWith(suspended: bool): bool = all {
    lastAction' = Init({ suspended: suspended }),
    s' = {
      suspended: suspended, creator: Begins, name: Free, inTable: false, parent: Lives, other: NotAsked,
      create: NotQueued, suspends: NotQueued, message: NotQueued, stop: NotQueued, scheduled: false,
    },
  }

  action init = {
    nondet suspended = Set(false, true).oneOf()
    initWith(suspended)
  }

  action take(name: Action, following: State): bool = all { lastAction' = name, s' = following }

  // Whoever has put something into the mailbox asks for a run, if the child has
  // something to do.
  pure def withARun(t: State): State = {
    val hasSystemMessages = t.create == Queued or t.suspends == Queued or t.stop == Queued
    val takesTheMessage = t.message == Queued and t.suspends == NotQueued
    { ...t, scheduled: t.scheduled or hasSystemMessages or takesTheMessage }
  }

  // ---- the creator -----------------------------------------------------------

  action reserve = all {
    s.creator == Begins,
    take(Reserve,
      if (s.name == Free and s.parent == Lives) { ...s, creator: Builds, name: Reserved }
      else { ...s, creator: Refused }),
  }

  // The code that makes the mailbox throws.
  action refuse(mode: Mode): bool = all {
    s.creator == Builds,
    take(Refuse, { ...s, creator: Refused, name: if (mode == KeepTheName) Reserved else Free }),
  }

  action show(mode: Mode): bool = all {
    s.creator == Builds,
    take(Show,
      if (s.parent != Lives and mode != ShowWithoutALook) { ...s, creator: Refused, name: Free }
      else {
        ...s,
        creator: Registers,
        name: TheChild,
        inTable: mode != ShowBeforeTheTable,
        create: if (mode == ShowBeforeCreate) NotQueued else Queued,
        suspends: if (s.suspended and mode != ShowBeforeSuspends) Queued else NotQueued,
        scheduled: s.suspended and mode != SuspendsBringNoRun,
      }),
  }

  // What a broken version has left to do when it starts the child.
  pure def completed(t: State): State = {
    ...t,
    inTable: t.name == TheChild,
    create: if (t.create == NotQueued) Queued else t.create,
    suspends: if (t.suspended and t.suspends == NotQueued) Queued else t.suspends,
  }

  action start(mode: Mode): bool = {
    val done = { ...completed(s), creator: Done }
    all {
      s.creator == Registers,
      take(Start, if (mode == StartBringsNoRun) done else withARun(done)),
    }
  }

  action throw(mode: Mode): bool = {
    val gone = { ...s, creator: Threw }
    all {
      s.creator == Registers,
      take(Throw, if (mode == ThrowBringsARun) withARun(gone) else gone),
    }
  }

  // ---- the others ------------------------------------------------------------

  // Another creation asks for the name. Its child stays.
  action ask(mode: Mode): bool = all {
    not(s.suspended),
    s.parent == Lives,
    s.other == NotAsked,
    take(Ask,
      if (s.name == Free or (s.name == Reserved and mode == TakeAReservedName))
        { ...s, other: TheName, name: AnotherChild }
      else { ...s, other: ARefusal }),
  }

  action send = all {
    s.name == TheChild,
    s.parent == Lives,
    s.message == NotQueued,
    take(Send, withARun({ ...s, message: Queued })),
  }

  action stopParent(mode: Mode): bool = all {
    not(s.suspended),
    s.parent == Lives,
    s.name != AnotherChild,
    s.message != Queued,
    take(StopParent,
      if (s.name == TheChild) withARun({ ...s, parent: WaitsForTheChild, stop: Queued })
      else if (s.name == Reserved and mode == WaitForAReservation) { ...s, parent: WaitsForTheChild }
      else { ...s, parent: Ended }),
  }

  // A run handles every system message, and then the message, unless the child
  // is suspended. The parent ends with the child it waits for.
  action runOnce = {
    val handled = {
      ...s,
      scheduled: false,
      create: if (s.create == Queued) Handled else s.create,
      suspends: if (s.suspends == Queued) Handled else s.suspends,
      message:
        if (s.message != Queued or s.suspends != NotQueued) s.message
        else if (s.create == NotQueued) Lost
        else Handled,
    }
    all {
      s.scheduled,
      take(Run,
        if (s.stop == Queued) { ...handled, stop: Handled, name: Free, inTable: false, parent: Ended }
        else handled),
    }
  }

  action step = any {
    reserve,
    refuse(replayMode),
    show(replayMode),
    start(replayMode),
    throw(replayMode),
    ask(replayMode),
    send,
    stopParent(replayMode),
    runOnce,
  }

  // ---- invariants ------------------------------------------------------------

  // The child gets nothing before its `Create`.
  val noMessageIsLost = s.message != Lost

  // A child whose parent is suspended waits until it is resumed.
  val inheritsTheSuspends = s.suspended implies s.message != Handled

  // The system knows every actor that somebody can find.
  val theTableHoldsTheChild = s.name == TheChild implies s.inTable

  val nobodyTakesAReservedName = s.creator == Builds implies s.name == Reserved
  val noReservationIsLeft = s.name == Reserved implies s.creator == Builds

  // A parent waits only for a child, and leaves none behind.
  val theParentEndsWithTheChild = all {
    s.parent == WaitsForTheChild implies s.name == TheChild,
    s.parent == Ended implies s.name != TheChild,
  }

  // A child that its dispatcher has not registered is not started for that.
  val onlyCreateWaits = all {
    s.creator == Threw,
    s.create == Queued,
    s.suspends == NotQueued,
    s.message == NotQueued,
    s.stop == NotQueued,
  }
  val nobodyRunsCreateAlone = onlyCreateWaits implies not(s.scheduled)

  // Once the creator is gone, what the child can handle has a run.
  val nothingIsStranded = s.creator >= Done and s.name == TheChild and not(s.scheduled) implies {
    onlyCreateWaits or all {
      s.create == Handled,
      s.suspends != Queued,
      s.stop != Queued,
      s.message == Queued implies s.suspended,
    }
  }

  val invariant = all {
    noMessageIsLost,
    inheritsTheSuspends,
    theTableHoldsTheChild,
    nobodyTakesAReservedName,
    noReservationIsLeft,
    theParentEndsWithTheChild,
    nobodyRunsCreateAlone,
    nothingIsStranded,
  }

  // ---- runs --------------------------------------------------------------------

  // The child starts first, however early the message comes.
  run anEarlyMessageWaitsForTheStartTest =
    initWith(false).then(reserve).then(show(Normal)).then(send)
      .expect(s.scheduled and s.create == Queued and invariant)
      .then(runOnce).expect(s.create == Handled and s.message == Handled and invariant)
      .then(start(Normal)).expect(not(s.scheduled) and invariant)

  run aMessageAfterTheStartGetsARunTest =
    initWith(false).then(reserve).then(show(Normal)).then(start(Normal)).expect(s.scheduled and invariant)
      .then(runOnce).then(send).expect(s.scheduled and invariant)
      .then(runOnce).expect(s.message == Handled and invariant)

  run aChildOfASuspendedParentTakesNoMessageTest =
    initWith(true).then(reserve).then(show(Normal)).then(send).then(runOnce)
      .expect(s.create == Handled and s.suspends == Handled and s.message == Queued and invariant)
      .then(start(Normal)).expect(not(s.scheduled) and invariant)

  run aChildThatFailsToRegisterStartsWithTheNextMessageTest =
    initWith(false).then(reserve).then(show(Normal)).then(throw(Normal)).expect(onlyCreateWaits and invariant)
      .then(send).expect(s.scheduled and invariant)
      .then(runOnce).expect(s.create == Handled and s.message == Handled and invariant)

  run aSuspendStartsAChildThatFailsToRegisterTest =
    initWith(true).then(reserve).then(show(Normal)).then(throw(Normal)).expect(s.scheduled and invariant)
      .then(runOnce).expect(s.create == Handled and s.suspends == Handled and invariant)

  run aReservedNameIsRefusedTest =
    initWith(false).then(reserve).then(ask(Normal))
      .expect(s.other == ARefusal and s.name == Reserved and invariant)
      .then(show(Normal)).then(start(Normal)).then(runOnce).expect(s.name == TheChild and invariant)

  run aFailedCreationGivesTheNameBackTest =
    initWith(false).then(reserve).then(refuse(Normal)).expect(s.name == Free and invariant)
      .then(ask(Normal)).expect(s.other == TheName and invariant)

  run aNameThatIsTakenIsRefusedTest =
    initWith(false).then(ask(Normal)).then(reserve)
      .expect(s.creator == Refused and s.name == AnotherChild and invariant)

  run aParentThatStopsDoesNotWaitForAReservationTest =
    initWith(false).then(reserve).then(stopParent(Normal))
      .expect(s.parent == Ended and s.name == Reserved and invariant)
      .then(show(Normal)).expect(s.creator == Refused and s.name == Free and invariant)

  run aParentThatStopsTakesAChildWithItThatHasNotStartedTest =
    initWith(false).then(reserve).then(show(Normal)).then(stopParent(Normal))
      .expect(s.parent == WaitsForTheChild and s.scheduled and invariant)
      .then(runOnce).expect(s.create == Handled and s.parent == Ended and s.name == Free and invariant)
      .then(start(Normal)).expect(not(s.scheduled) and invariant)

  run showBeforeCreateTest =
    initWith(false).then(reserve).then(show(ShowBeforeCreate)).then(send).then(runOnce)
      .expect(not(noMessageIsLost) and inheritsTheSuspends and theTableHoldsTheChild)

  run showBeforeSuspendsTest =
    initWith(true).then(reserve).then(show(ShowBeforeSuspends)).then(send).then(runOnce)
      .expect(not(inheritsTheSuspends) and noMessageIsLost and theTableHoldsTheChild)

  run showBeforeTheTableTest =
    initWith(false).then(reserve).then(show(ShowBeforeTheTable))
      .expect(not(theTableHoldsTheChild) and noMessageIsLost and nothingIsStranded)

  run showWithoutALookTest =
    initWith(false).then(reserve).then(stopParent(Normal)).expect(invariant)
      .then(show(ShowWithoutALook)).expect(not(theParentEndsWithTheChild) and noReservationIsLeft)

  run suspendsBringNoRunTest =
    initWith(true).then(reserve).then(show(SuspendsBringNoRun)).expect(invariant)
      .then(throw(Normal)).expect(not(nothingIsStranded) and nobodyRunsCreateAlone)

  run startBringsNoRunTest =
    initWith(false).then(reserve).then(show(Normal)).then(start(StartBringsNoRun))
      .expect(not(nothingIsStranded) and nobodyRunsCreateAlone)

  run throwBringsARunTest =
    initWith(false).then(reserve).then(show(Normal)).then(throw(ThrowBringsARun))
      .expect(not(nobodyRunsCreateAlone) and nothingIsStranded)

  // Nobody gets the name of a creation that has failed.
  run keepTheNameTest =
    initWith(false).then(reserve).then(refuse(KeepTheName))
      .expect(not(noReservationIsLeft) and nobodyTakesAReservedName)
      .then(ask(Normal)).expect(s.other == ARefusal)

  run takeAReservedNameTest =
    initWith(false).then(reserve).then(ask(TakeAReservedName))
      .expect(not(nobodyTakesAReservedName) and noReservationIsLeft)

  // The parent waits for good once the creation is refused.
  run waitForAReservationTest =
    initWith(false).then(reserve).then(stopParent(WaitForAReservation))
      .expect(not(theParentEndsWithTheChild) and noReservationIsLeft)
      .then(show(Normal)).expect(s.creator == Refused and s.parent == WaitsForTheChild and s.name == Free)
}

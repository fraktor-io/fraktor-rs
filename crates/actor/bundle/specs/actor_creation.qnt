// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// How a child is created: its creator reserves the name, builds the child, asks
// for its first run and shows it. The creator starts it, or its parent does in
// its own turn. Meanwhile others send to the child, ask for its name and stop
// the parent.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
// - `makeChild` (actor/dungeon/Children.scala:313-350). A parent that is
//   terminating refuses the child (:313). `reserveChild` keeps the name for it
//   (:316, 159-162), unless somebody has the name
//   (actor/dungeon/ChildrenContainer.scala:142-145, 205-210). `actorOf` builds
//   the child (:321), and `unreserveChild` gives the name back when that throws
//   (:332, 336). The child gets a suspend for each one of its parent
//   (:339-347). `initChild` puts it in the place of the reservation (:348,
//   169-179), and `start` comes last (:349). `initChild` changes nothing when
//   the child has its place already, or when the reservation is gone.
// - `init` (actor/dungeon/Dispatch.scala:78-115). `Create` is the first message
//   of the child, before anybody can reach it.
// - `attachChild` (actor/dungeon/Children.scala:63-66) creates a child for
//   somebody outside of the parent. `initialize`
//   (actor/RepointableActorRef.scala:95-104) sends `Supervise` to the parent as
//   part of `actorOf`, so before the place under the name.
// - `supervise` (actor/ActorCell.scala:712-733). A parent that is terminating
//   leaves the child unstarted. Any other puts it in its place (:713), whoever
//   comes first, the creator or the parent. Then it starts it: `point`
//   (actor/RepointableActorRef.scala:112-142) makes the cell with its `Create`,
//   and `start` registers it, in the turn of the parent.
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
//   for it. Neither does it wait for a child that has not started
//   (actor/dungeon/Children.scala:132-146).
//
// Changed on purpose, both until each parent holds its children itself
// (docs/pekko-differences/2440-actor-table-per-system.yaml):
// - A parent that has ended since the reservation refuses the child, at `Show`
//   or at `Enter`. In Pekko nothing refuses a child any more by then, and the
//   caller gets a child that nobody starts or stops.
// - The child enters a table of all actors before it asks for a run (`Enter`),
//   because whoever runs an actor here needs that entry. The parent takes it out
//   again when it ends without having started the child. Pekko has no such
//   table.
//
// What Rust adds: the reservation is a value, and its `Drop` gives the name
// back, however the creator leaves before the child has its entry. No lock is
// held while the code of the user makes the queue or registers the child, so
// that code can send, ask for the name and stop the parent, too.
//
// In one step here: a child that has nothing to wait for gets its entry and its
// place (`Show`); a parent handles all that waits in its mailbox (`RunParent`);
// a child ends, and its parent hears of it and ends as well (`Run`).
//
// Left out: a start that fails in the turn of the parent, the queue that an
// unstarted child fills (unstarted_queue.qnt), a child that `/user` starts later
// (top_level_attach.qnt), the `Supervise` of a child that its creator starts
// (child_announcement.qnt), the name after the child
// (child_name_reservation.qnt), the steps of one send and of one run
// (mailbox_scheduling.qnt), and a message that the stop of the child overtakes,
// which goes to dead letters.
//
// Every action happens at most once, except the runs: the start, a message and
// the stop may each bring one of the child, and `Supervise` and the stop one of
// the parent. So no trace is longer than 11 steps, and `quint verify` with that
// many covers them all.
module actor_creation {
  // Integers instead of tagged unions, because Apalache is slow on those.

  // Who creates the child, and who starts it.
  type Kind = int
  // `/user` creates it and starts it at once. Everybody can stop `/user` and ask
  // it for a child meanwhile.
  pure val AtOnce: Kind = 0
  // A suspended parent creates it in its own turn, and starts it at once. So the
  // parent does not stop meanwhile, and nobody else asks it for a child.
  pure val BelowASuspendedParent: Kind = 1
  // Somebody outside of the parent creates it, and the parent starts it later.
  // Everybody can stop the parent and ask it for a child.
  pure val Later: Kind = 2

  // How far the creator is.
  type Creator = int
  pure val Begins: Creator = 0
  // It has the name, and makes the mailbox of the child.
  pure val Builds: Creator = 1
  // The child has asked for its first run, and its name is still reserved.
  pure val Asks: Creator = 2
  // The child is there, and its dispatcher registers it.
  pure val Registers: Creator = 3
  // The caller has the child.
  pure val Done: Creator = 4
  // The caller has an error, and there is no child.
  pure val Refused: Creator = 5
  // `register` has thrown to the caller, and the child stays.
  pure val Threw: Creator = 6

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

  // What waits in the mailbox of a parent that starts the child later.
  type Mail = int
  pure val NoMail: Mail = 0
  pure val Supervise: Mail = 1
  pure val Stop: Mail = 2
  pure val SuperviseThenStop: Mail = 3
  pure val StopThenSupervise: Mail = 4
  pure def hasSupervise(mail: Mail): bool = mail == Supervise or mail >= SuperviseThenStop
  pure def hasStop(mail: Mail): bool = mail >= Stop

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
  // The parent hears of the child only after others can find it.
  pure val ShowBeforeSupervise: Mode = 11
  // The child asks for its first run without an entry in the table.
  pure val AskBeforeTheTable: Mode = 12
  // The parent starts the child without its place under the name.
  pure val StartWithoutAPlace: Mode = 13
  // The parent ends, and leaves the entry of the child it has not started.
  pure val LeaveTheUnstarted: Mode = 14
  // The creator shows the child, whatever has become of it.
  pure val ShowWhatHasEnded: Mode = 15
  pure val replayMode = Normal

  type State = {
    kind: Kind,
    creator: Creator,
    name: Name,
    // Whether the table of all actors holds the child.
    inTable: bool,
    parent: Parent,
    mail: Mail,
    other: Answer,
    create: Stage,
    suspends: Stage,
    message: Stage,
    stop: Stage,
    // Whether a run of the child waits for a thread.
    scheduled: bool,
  }

  type Action =
    | Init({ kind: int })
    | Reserve
    | Refuse
    | Enter
    | Show
    | Start
    | Throw
    | Ask
    | Send
    | StopParent
    | RunParent
    | Run

  var lastAction: Action
  var s: State

  action initWith(kind: Kind): bool = all {
    lastAction' = Init({ kind: kind }),
    s' = {
      kind: kind, creator: Begins, name: Free, inTable: false, parent: Lives, mail: NoMail, other: NotAsked,
      create: NotQueued, suspends: NotQueued, message: NotQueued, stop: NotQueued, scheduled: false,
    },
  }

  action init = {
    nondet kind = Set(AtOnce, BelowASuspendedParent, Later).oneOf()
    initWith(kind)
  }

  action take(name: Action, following: State): bool = all { lastAction' = name, s' = following }

  // Whoever has put something into the mailbox asks for a run, if the child has
  // something to do. A child that its parent has not started keeps it.
  pure def withARun(t: State): State = {
    val waits = t.kind == Later and t.create == NotQueued
    val hasSystemMessages = t.create == Queued or t.suspends == Queued or t.stop == Queued
    val takesTheMessage = t.message == Queued and t.suspends == NotQueued
    { ...t, scheduled: t.scheduled or (not(waits) and (hasSystemMessages or takesTheMessage)) }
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

  // The child gets its entry in the table of all actors, and with it what it
  // needs for its first run. Its suspends bring that run at once, and its parent
  // is asked for it.
  pure def entered(t: State, mode: Mode): State = {
    val inherits = t.kind == BelowASuspendedParent and mode != ShowBeforeSuspends
    val waits = t.kind == Later or (t.kind == AtOnce and mode == ShowBeforeCreate)
    {
      ...t,
      inTable: mode != (if (t.kind == AtOnce) ShowBeforeTheTable else AskBeforeTheTable),
      create: if (waits) NotQueued else Queued,
      suspends: if (inherits) Queued else NotQueued,
      scheduled: inherits and mode != SuspendsBringNoRun,
      mail:
        if (t.kind != Later or mode == ShowBeforeSupervise) t.mail
        else if (t.mail == Stop) StopThenSupervise
        else Supervise,
    }
  }

  // Only a child that has something to wait for stays unseen for a moment.
  action enter(mode: Mode): bool = all {
    s.creator == Builds,
    s.kind != AtOnce,
    take(Enter,
      if (s.parent == Ended) { ...s, creator: Refused, name: Free }
      else { ...entered(s, mode), creator: Asks }),
  }

  // The child gets its place, unless its parent has given it that already, or it
  // has ended meanwhile.
  action show(mode: Mode): bool = {
    val startsIt = s.kind != Later or mode == ShowBeforeSupervise
    all {
      s.creator == Asks or (s.creator == Builds and s.kind == AtOnce),
      take(Show,
        if (s.creator == Asks) {
          ...s,
          creator: if (startsIt) Registers else Done,
          name: if (s.name == Reserved or mode == ShowWhatHasEnded) TheChild else s.name,
        } else if (s.parent != Lives and mode != ShowWithoutALook) { ...s, creator: Refused, name: Free }
        else { ...entered(s, mode), creator: Registers, name: TheChild }),
    }
  }

  // What a broken version has left to do when it starts the child.
  pure def completed(t: State): State = {
    ...t,
    inTable: t.name == TheChild,
    create: if (t.create == NotQueued and t.kind != Later) Queued else t.create,
    suspends: if (t.kind == BelowASuspendedParent and t.suspends == NotQueued) Queued else t.suspends,
    mail:
      if (t.kind != Later or t.create != NotQueued or hasSupervise(t.mail)) t.mail
      else if (t.mail == Stop) StopThenSupervise
      else Supervise,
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
    s.kind != BelowASuspendedParent,
    s.parent == Lives,
    not(hasStop(s.mail)),
    s.other == NotAsked,
    take(Ask,
      if (s.name == Free or (s.name == Reserved and mode == TakeAReservedName))
        { ...s, other: TheName, name: AnotherChild }
      else { ...s, other: ARefusal }),
  }

  action send = all {
    s.name == TheChild,
    s.parent == Lives,
    not(hasStop(s.mail)),
    s.message == NotQueued,
    take(Send, withARun({ ...s, message: Queued })),
  }

  // `/user` stops at once, and any other parent in its own turn.
  action stopParent(mode: Mode): bool = all {
    s.kind != BelowASuspendedParent,
    s.parent == Lives,
    not(hasStop(s.mail)),
    s.name != AnotherChild,
    s.message != Queued,
    take(StopParent,
      if (s.kind == Later) { ...s, mail: if (s.mail == Supervise) SuperviseThenStop else Stop }
      else if (s.name == TheChild) withARun({ ...s, parent: WaitsForTheChild, stop: Queued })
      else if (s.name == Reserved and mode == WaitForAReservation) { ...s, parent: WaitsForTheChild }
      else { ...s, parent: Ended }),
  }

  // The parent puts the child in its place and starts it. A stop that has come
  // since stops both. One that came first leaves the child unstarted, and the
  // parent takes it along.
  action runParent(mode: Mode): bool = {
    val supervised =
      if (s.mail != Supervise and s.mail != SuperviseThenStop) s
      else {
        ...s,
        name: if (s.name == Reserved and mode != StartWithoutAPlace) TheChild else s.name,
        create: Queued,
        scheduled: true,
      }
    val leaves = mode == LeaveTheUnstarted or not(s.inTable)
    all {
      s.mail != NoMail,
      take(RunParent,
        if (s.mail == Supervise) { ...supervised, mail: NoMail }
        else if (supervised.create != NotQueued)
          withARun({ ...supervised, mail: NoMail, parent: WaitsForTheChild, stop: Queued })
        else if (leaves) { ...s, mail: NoMail, parent: Ended }
        else { ...s, mail: NoMail, parent: Ended, name: Free, inTable: false }),
    }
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
    enter(replayMode),
    show(replayMode),
    start(replayMode),
    throw(replayMode),
    ask(replayMode),
    send,
    stopParent(replayMode),
    runParent(replayMode),
    runOnce,
  }

  // ---- invariants ------------------------------------------------------------

  // The child gets nothing before its `Create`.
  val noMessageIsLost = s.message != Lost

  // A child whose parent is suspended waits until it is resumed.
  val inheritsTheSuspends = s.kind == BelowASuspendedParent implies s.message != Handled

  // The system knows every actor that somebody can find or run.
  val theTableHoldsTheChild = s.name == TheChild or s.scheduled or hasSupervise(s.mail) implies s.inTable

  val nobodyTakesAReservedName = all {
    s.creator == Builds implies s.name == Reserved,
    s.creator == Asks and s.inTable implies s.name == Reserved or s.name == TheChild,
  }
  val noReservationIsLeft = s.name == Reserved implies s.creator == Builds or s.creator == Asks

  // Whoever finds a child that its parent starts later comes after its
  // `Supervise`: a stop sent to the parent from then on stops a started child.
  val theParentHearsOfItFirst =
    s.kind == Later and s.name == TheChild and s.create == NotQueued implies hasSupervise(s.mail)

  // The parent, not the creator, starts such a child, and others find it then.
  val theParentStartsIt = s.kind == Later and s.create != NotQueued and s.inTable implies all {
    not(hasSupervise(s.mail)),
    s.name == TheChild,
  }

  // A parent waits only for a child, and leaves none behind.
  val theParentEndsWithTheChild = all {
    s.parent == WaitsForTheChild implies s.name == TheChild,
    s.parent == Ended implies s.name != TheChild and not(s.inTable),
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

  // Once the creator is gone, what the child can handle has a run. A child that
  // its parent starts later has the one of its parent.
  val nothingIsStranded = s.creator >= Done and s.name == TheChild and not(s.scheduled) implies {
    onlyCreateWaits or hasSupervise(s.mail) or all {
      s.create == Handled,
      s.suspends != Queued,
      s.stop != Queued,
      s.message == Queued implies s.kind == BelowASuspendedParent,
    }
  }

  val invariant = all {
    noMessageIsLost,
    inheritsTheSuspends,
    theTableHoldsTheChild,
    nobodyTakesAReservedName,
    noReservationIsLeft,
    theParentHearsOfItFirst,
    theParentStartsIt,
    theParentEndsWithTheChild,
    nobodyRunsCreateAlone,
    nothingIsStranded,
  }

  // ---- runs --------------------------------------------------------------------

  // The child starts first, however early the message comes.
  run anEarlyMessageWaitsForTheStartTest =
    initWith(AtOnce).then(reserve).then(show(Normal)).then(send)
      .expect(s.scheduled and s.create == Queued and invariant)
      .then(runOnce).expect(s.create == Handled and s.message == Handled and invariant)
      .then(start(Normal)).expect(not(s.scheduled) and invariant)

  run aMessageAfterTheStartGetsARunTest =
    initWith(AtOnce).then(reserve).then(show(Normal)).then(start(Normal)).expect(s.scheduled and invariant)
      .then(runOnce).then(send).expect(s.scheduled and invariant)
      .then(runOnce).expect(s.message == Handled and invariant)

  run aChildOfASuspendedParentTakesNoMessageTest =
    initWith(BelowASuspendedParent).then(reserve).then(enter(Normal)).then(show(Normal)).then(send).then(runOnce)
      .expect(s.create == Handled and s.suspends == Handled and s.message == Queued and invariant)
      .then(start(Normal)).expect(not(s.scheduled) and invariant)

  // Its suspends bring it a run before anybody can find it.
  run aChildOfASuspendedParentMayRunBeforeItIsShownTest =
    initWith(BelowASuspendedParent).then(reserve).then(enter(Normal))
      .expect(s.scheduled and s.name == Reserved and invariant)
      .then(runOnce).expect(s.create == Handled and s.suspends == Handled and s.name == Reserved and invariant)
      .then(show(Normal)).then(start(Normal)).expect(s.name == TheChild and not(s.scheduled) and invariant)

  run aChildThatFailsToRegisterStartsWithTheNextMessageTest =
    initWith(AtOnce).then(reserve).then(show(Normal)).then(throw(Normal)).expect(onlyCreateWaits and invariant)
      .then(send).expect(s.scheduled and invariant)
      .then(runOnce).expect(s.create == Handled and s.message == Handled and invariant)

  run aSuspendStartsAChildThatFailsToRegisterTest =
    initWith(BelowASuspendedParent).then(reserve).then(enter(Normal)).then(show(Normal)).then(throw(Normal))
      .expect(s.scheduled and invariant)
      .then(runOnce).expect(s.create == Handled and s.suspends == Handled and invariant)

  run aReservedNameIsRefusedTest =
    initWith(AtOnce).then(reserve).then(ask(Normal))
      .expect(s.other == ARefusal and s.name == Reserved and invariant)
      .then(show(Normal)).then(start(Normal)).then(runOnce).expect(s.name == TheChild and invariant)

  run aFailedCreationGivesTheNameBackTest =
    initWith(AtOnce).then(reserve).then(refuse(Normal)).expect(s.name == Free and invariant)
      .then(ask(Normal)).expect(s.other == TheName and invariant)

  run aNameThatIsTakenIsRefusedTest =
    initWith(AtOnce).then(ask(Normal)).then(reserve)
      .expect(s.creator == Refused and s.name == AnotherChild and invariant)

  run aParentThatStopsDoesNotWaitForAReservationTest =
    initWith(AtOnce).then(reserve).then(stopParent(Normal))
      .expect(s.parent == Ended and s.name == Reserved and invariant)
      .then(show(Normal)).expect(s.creator == Refused and s.name == Free and invariant)

  run aParentThatStopsTakesAChildWithItThatHasNotStartedTest =
    initWith(AtOnce).then(reserve).then(show(Normal)).then(stopParent(Normal))
      .expect(s.parent == WaitsForTheChild and s.scheduled and invariant)
      .then(runOnce).expect(s.create == Handled and s.parent == Ended and s.name == Free and invariant)
      .then(start(Normal)).expect(not(s.scheduled) and invariant)

  run aParentStartsAChildInItsOwnTurnTest =
    initWith(Later).then(reserve).then(enter(Normal))
      .expect(s.mail == Supervise and s.name == Reserved and s.create == NotQueued and invariant)
      .then(show(Normal)).expect(s.creator == Done and s.name == TheChild and invariant)
      .then(send).expect(s.message == Queued and not(s.scheduled) and invariant)
      .then(runParent(Normal)).expect(s.create == Queued and s.scheduled and invariant)
      .then(runOnce).expect(s.create == Handled and s.message == Handled and invariant)

  // The parent is faster than the creator.
  run aParentMayShowTheChildFirstTest =
    initWith(Later).then(reserve).then(enter(Normal)).then(runParent(Normal))
      .expect(s.name == TheChild and s.create == Queued and s.creator == Asks and invariant)
      .then(send).then(runOnce).expect(s.message == Handled and invariant)
      .then(show(Normal)).expect(s.creator == Done and s.name == TheChild and invariant)

  // Whoever has found the child stops the parent, and the child starts all the
  // same before it stops.
  run aChildThatIsFoundStartsBeforeItsParentStopsTest =
    initWith(Later).then(reserve).then(enter(Normal)).then(show(Normal)).then(stopParent(Normal))
      .expect(s.mail == SuperviseThenStop and invariant)
      .then(runParent(Normal))
      .expect(s.create == Queued and s.stop == Queued and s.parent == WaitsForTheChild and invariant)
      .then(runOnce).expect(s.create == Handled and s.parent == Ended and s.name == Free and invariant)

  run aParentThatIsStoppedFirstStartsNoChildTest =
    initWith(Later).then(reserve).then(stopParent(Normal)).then(enter(Normal))
      .expect(s.mail == StopThenSupervise and s.inTable and invariant)
      .then(runParent(Normal))
      .expect(s.create == NotQueued and s.parent == Ended and s.name == Free and not(s.inTable) and invariant)
      .then(show(Normal)).expect(s.creator == Done and s.name == Free and invariant)

  run aParentThatHasEndedRefusesTheChildTest =
    initWith(Later).then(reserve).then(stopParent(Normal)).then(runParent(Normal))
      .expect(s.parent == Ended and s.name == Reserved and invariant)
      .then(enter(Normal)).expect(s.creator == Refused and s.name == Free and not(s.inTable) and invariant)

  // The child starts and ends before its creator shows it.
  run aCreatorThatComesLateShowsNothingTest =
    initWith(Later).then(reserve).then(enter(Normal)).then(runParent(Normal)).then(stopParent(Normal))
      .then(runParent(Normal)).then(runOnce).expect(s.parent == Ended and s.name == Free and invariant)
      .then(show(Normal)).expect(s.creator == Done and s.name == Free and invariant)

  run showBeforeCreateTest =
    initWith(AtOnce).then(reserve).then(show(ShowBeforeCreate)).then(send).then(runOnce)
      .expect(not(noMessageIsLost) and inheritsTheSuspends and theTableHoldsTheChild)

  run showBeforeSuspendsTest =
    initWith(BelowASuspendedParent).then(reserve).then(enter(ShowBeforeSuspends)).then(show(ShowBeforeSuspends))
      .then(send).then(runOnce).expect(not(inheritsTheSuspends) and noMessageIsLost and theTableHoldsTheChild)

  run showBeforeTheTableTest =
    initWith(AtOnce).then(reserve).then(show(ShowBeforeTheTable))
      .expect(not(theTableHoldsTheChild) and noMessageIsLost and nothingIsStranded)

  // The parent may start the child, and nobody can run it.
  run askBeforeTheTableTest =
    initWith(Later).then(reserve).then(enter(AskBeforeTheTable))
      .expect(not(theTableHoldsTheChild) and theParentHearsOfItFirst and theParentStartsIt)

  run showWithoutALookTest =
    initWith(AtOnce).then(reserve).then(stopParent(Normal)).expect(invariant)
      .then(show(ShowWithoutALook)).expect(not(theParentEndsWithTheChild) and noReservationIsLeft)

  run suspendsBringNoRunTest =
    initWith(BelowASuspendedParent).then(reserve).then(enter(SuspendsBringNoRun)).then(show(SuspendsBringNoRun))
      .expect(invariant)
      .then(throw(Normal)).expect(not(nothingIsStranded) and nobodyRunsCreateAlone)

  run startBringsNoRunTest =
    initWith(AtOnce).then(reserve).then(show(Normal)).then(start(StartBringsNoRun))
      .expect(not(nothingIsStranded) and nobodyRunsCreateAlone)

  run throwBringsARunTest =
    initWith(AtOnce).then(reserve).then(show(Normal)).then(throw(ThrowBringsARun))
      .expect(not(nobodyRunsCreateAlone) and nothingIsStranded)

  // Nobody gets the name of a creation that has failed.
  run keepTheNameTest =
    initWith(AtOnce).then(reserve).then(refuse(KeepTheName))
      .expect(not(noReservationIsLeft) and nobodyTakesAReservedName)
      .then(ask(Normal)).expect(s.other == ARefusal)

  run takeAReservedNameTest =
    initWith(AtOnce).then(reserve).then(ask(TakeAReservedName))
      .expect(not(nobodyTakesAReservedName) and noReservationIsLeft)

  // The parent waits for good once the creation is refused.
  run waitForAReservationTest =
    initWith(AtOnce).then(reserve).then(stopParent(WaitForAReservation))
      .expect(not(theParentEndsWithTheChild) and noReservationIsLeft)
      .then(show(Normal)).expect(s.creator == Refused and s.parent == WaitsForTheChild and s.name == Free)

  // Somebody finds the child and stops the parent, and the child never starts.
  run showBeforeSuperviseTest =
    initWith(Later).then(reserve).then(enter(ShowBeforeSupervise)).expect(invariant)
      .then(show(ShowBeforeSupervise)).expect(not(theParentHearsOfItFirst) and theTableHoldsTheChild)
      .then(stopParent(Normal)).then(start(ShowBeforeSupervise)).then(runParent(Normal))
      .expect(s.creator == Done and s.create == NotQueued and s.parent == Ended)

  run startWithoutAPlaceTest =
    initWith(Later).then(reserve).then(enter(Normal)).then(runParent(StartWithoutAPlace))
      .expect(not(theParentStartsIt) and theParentHearsOfItFirst and theTableHoldsTheChild)

  run leaveTheUnstartedTest =
    initWith(Later).then(reserve).then(stopParent(Normal)).then(enter(Normal)).then(runParent(LeaveTheUnstarted))
      .expect(not(theParentEndsWithTheChild) and theTableHoldsTheChild)

  run showWhatHasEndedTest =
    initWith(Later).then(reserve).then(stopParent(Normal)).then(enter(Normal)).then(runParent(Normal)).expect(invariant)
      .then(show(ShowWhatHasEnded)).expect(not(theTableHoldsTheChild) and noReservationIsLeft)
}

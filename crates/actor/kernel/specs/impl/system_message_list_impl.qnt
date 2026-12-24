// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// #2439, #2440: the system messages of one mailbox lie on a list without a lock.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/dispatch:
// - `DefaultSystemMessageQueue` (Mailbox.scala:487-527). A sender puts its
//   message in front of the list with a compare-and-set. The run takes the
//   whole list. The mark `NoMessage` in place of the front turns senders away.
// - `systemDispatch` and `registerForExecution` (Dispatcher.scala:94-98 and
//   :146-171) and the end of `run` (Mailbox.scala:262-272). A sender that has
//   put its message on the list, and a run that has cleared the scheduled bit,
//   look at whether the mailbox needs a run.
// - `processAllSystemMessages` (Mailbox.scala:303-347). The run keeps the batch
//   it took in a local variable, handles messages in FIFO order, and takes the
//   list again once nothing is left. Once the mailbox is closed, it sends the
//   rest to dead letters. If a call unwinds (fatal error), the remaining taken
//   messages in the local variable are dropped, while newer arrivals remain on
//   the list for the next run.
// - `becomeClosed` and `cleanUp` (Mailbox.scala:199-211 and :354-368). A close
//   sets the closed bit, and then puts the mark in place of the list.
// - The two orders of the lists (sysmsg/SystemMessage.scala:29-46 and :61-185).
//
// Changed on purpose: a sender that meets the mark gets its message back and
// sends it to dead letters. Pekko's `systemEnqueue` sends it there itself, on
// the same thread.
//
// Left out: normal messages and the suspend count, which
// mailbox_scheduling_impl.qnt describes, and nodes that get the address of a
// freed one, which unbounded_queue.qnt describes for the same list. So a run
// ends once it finds the list empty, and a link names the message at the front.
//
// `quint verify` checks `system_message_list_induction`, at the end of this
// file. It takes one step from every state that has the facts below, so it
// covers traces of any length.
module system_message_list {
  import system_message_list_rules as contract from "../boundary/system_message_list_boundary"

  // Where a message is.
  type Stage = int
  pure val Unsent: Stage = 0
  // Linked, and known to nobody but its sender.
  pure val Linked: Stage = 1
  pure val Listed: Stage = 2
  // Taken by the run, which has yet to handle it.
  pure val Taken: Stage = 3
  pure val Handled: Stage = 4
  // Sent to dead letters by the close or by the run.
  pure val DeadLettered: Stage = 5
  // Handed back to its sender, who sends it to dead letters.
  pure val Refused: Stage = 6
  // Dropped when an unwinding run drops the remainder of its local batch.
  pure val Dropped: Stage = 7
  // On its way to nobody, which happens only in the broken versions.
  pure val Lost: Stage = 8

  // What the front and a link hold: nothing, the name of a message, or the mark.
  pure val NoMessage = 0
  pure val Mark = 4
  pure def isMessage(front: int): bool = front != NoMessage and front != Mark

  type Message = {
    stage: Stage,
    earlier: int,
    place: int,
    arrival: int,
  }

  pure val SENDERS = 3
  pure val OUTSIDERS = 1.to(SENDERS + 1)

  // Where the run of the mailbox is. The scheduled bit is set except in NoRun.
  type Run = int
  pure val NoRun: Run = 0
  pure val Waits: Run = 1
  pure val Handles: Run = 2
  pure val Closes: Run = 3
  pure val Ends: Run = 4

  // What handling a message comes to.
  type Outcome = int
  pure val Returns: Outcome = 0
  pure val ClosesTheMailbox: Outcome = 1
  pure val Unwinds: Outcome = 2
  pure val OUTCOMES = 0.to(2)

  type Mode = int
  pure val Normal: Mode = 0
  pure val EnterAfterTheMark: Mode = 1
  pure val IgnoreAChangedFront: Mode = 2
  pure val NoLookAfterThePush: Mode = 3
  pure val LookPastTheList: Mode = 4
  pure val EraseTheMark: Mode = 5
  pure val LatestFirst: Mode = 6
  pure val LoseTheRestOnClose: Mode = 7
  pure val KeepTheRestOnUnwind: Mode = 8
  pure val NoLookAfterTheRun: Mode = 9
  pure val replayMode = Normal

  type Action =
    | Init
    | Link({ s: int })
    | Publish({ s: int })
    | Look
    | Take
    | Handle({ outcome: int })
    | RouteRest
    | SetClosedBit
    | PutMark
    | ClearBit

  var lastAction: Action
  var front: int
  var m1: Message
  var m2: Message
  var m3: Message
  var published: int
  var taken: int
  var gone: int
  var closed: bool
  var marked: bool
  var theRun: Run
  var looks: int
  var seen: contract::Contract

  def message(s: int): Message = if (s == 1) m1 else if (s == 2) m2 else m3

  def placeOf(name: int): int =
    if (isMessage(name) and message(name).stage == Listed) message(name).place else 0

  pure val unsent: Message = { stage: Unsent, earlier: NoMessage, place: 0, arrival: 0 }

  action init = all {
    lastAction' = Init,
    front' = NoMessage,
    m1' = unsent,
    m2' = unsent,
    m3' = unsent,
    published' = 0,
    taken' = 0,
    gone' = 0,
    closed' = false,
    marked' = false,
    theRun' = NoRun,
    looks' = 0,
    seen' = contract::fresh,
  }

  // ---- a sender ------------------------------------------------------------

  action sends(step: Action, nextFront: int, nextPublished: int, nextLooks: int): bool = all {
    lastAction' = step,
    front' = nextFront,
    published' = nextPublished,
    looks' = nextLooks,
    taken' = taken,
    gone' = gone,
    closed' = closed,
    marked' = marked,
    theRun' = theRun,
  }

  action link(s: int): bool = {
    val linked = { ...unsent, stage: Linked, earlier: front }
    all {
      message(s).stage == Unsent,
      m1' = if (s == 1) linked else m1,
      m2' = if (s == 2) linked else m2,
      m3' = if (s == 3) linked else m3,
      seen' = seen,
      sends(Link({ s: s }), front, published, looks),
    }
  }

  pure def reached(m: Message, behind: int): Message =
    if (m.stage == Listed and m.place > behind) { ...m, stage: Lost } else m

  action publish(s: int, mode: Mode): bool = {
    val m = message(s)
    val refused = m.earlier == Mark and mode != EnterAfterTheMark
    val succeeds = not(refused) and (m.earlier == front or mode == IgnoreAChangedFront)
    val behind = if (not(succeeds)) published else if (isMessage(m.earlier)) placeOf(m.earlier) else taken
    val mine =
      if (refused) { ...m, stage: Refused }
      else if (succeeds) { ...m, stage: Listed, place: behind + 1, arrival: published + 1 }
      else { ...m, earlier: front }
    all {
      m.stage == Linked,
      m1' = if (s == 1) mine else reached(m1, behind),
      m2' = if (s == 2) mine else reached(m2, behind),
      m3' = if (s == 3) mine else reached(m3, behind),
      seen' = contract::observe(
        seen,
        succeeds and m.earlier != front,
        not(refused) and m.earlier == Mark,
        succeeds and mode == NoLookAfterThePush,
      ),
      sends(
        Publish({ s: s }),
        if (succeeds) s else front,
        if (succeeds) published + 1 else published,
        if (succeeds and mode != NoLookAfterThePush) looks + 1 else looks,
      ),
    }
  }

  // ---- the run -------------------------------------------------------------

  action runs(step: Action, nextFront: int, nextTaken: int, nextGone: int, nextRun: Run): bool = all {
    lastAction' = step,
    front' = nextFront,
    published' = published,
    taken' = nextTaken,
    gone' = nextGone,
    marked' = marked,
    theRun' = nextRun,
  }

  action nobodyLooks: bool = all {
    looks' = looks,
    closed' = closed,
  }

  action look(mode: Mode): bool = {
    val needed = theRun == NoRun and not(closed) and isMessage(front) and mode != LookPastTheList
    all {
      looks > 0,
      looks' = looks - 1,
      closed' = closed,
      m1' = m1,
      m2' = m2,
      m3' = m3,
      seen' = contract::observe(
        seen,
        false,
        false,
        theRun == NoRun and not(closed) and isMessage(front) and mode == LookPastTheList,
      ),
      runs(Look, front, taken, gone, if (needed) Waits else theRun),
    }
  }

  def takenOff(m: Message, mode: Mode): Message =
    if (m.stage != Listed) m
    else if (mode == LatestFirst) { ...m, stage: Taken, place: taken + published + 1 - m.place }
    else { ...m, stage: Taken }

  action take(mode: Mode): bool = {
    val found = isMessage(front)
    all {
      theRun == Waits or (theRun == Handles and taken == gone),
      m1' = takenOff(m1, mode),
      m2' = takenOff(m2, mode),
      m3' = takenOff(m3, mode),
      nobodyLooks,
      seen' = contract::observe(
        seen,
        found and mode == LatestFirst,
        not(found) and mode == EraseTheMark and front == Mark,
        false,
      ),
      runs(
        Take,
        if (found or mode == EraseTheMark) NoMessage else front,
        if (found) published else taken,
        gone,
        if (found) Handles else Ends,
      ),
    }
  }

  def restGets(m: Message, nextStage: Stage): Message =
    if (m.stage == Taken and m.place > gone + 1) { ...m, stage: nextStage } else m

  // The first message in the hands of the run is handled. If handling unwinds,
  // the rest of the taken local batch is dropped as in Pekko (`Mailbox.scala:305-318`),
  // while messages arriving on the list stay for the next run.
  action handle(outcome: Outcome, mode: Mode): bool = {
    val dropsTheRest = outcome == Unwinds and mode != KeepTheRestOnUnwind
    val keepsBroken = outcome == Unwinds and mode == KeepTheRestOnUnwind and taken > gone + 1
    val rest = if (dropsTheRest) Dropped else Taken
    def after(m: Message): Message =
      if (m.stage == Taken and m.place == gone + 1) { ...m, stage: Handled } else restGets(m, rest)
    all {
      theRun == Handles,
      not(closed),
      taken > gone,
      m1' = after(m1),
      m2' = after(m2),
      m3' = after(m3),
      looks' = looks,
      closed' = (outcome == ClosesTheMailbox),
      seen' = contract::observe(seen, false, false, keepsBroken),
      runs(
        Handle({ outcome: outcome }),
        front,
        taken,
        if (dropsTheRest) taken else gone + 1,
        if (outcome == ClosesTheMailbox) Closes
        else if (outcome == Returns) Handles
        else Ends,
      ),
    }
  }

  def allTakenGet(m: Message, nextStage: Stage): Message = if (m.stage == Taken) { ...m, stage: nextStage } else m

  action routeRest(mode: Mode): bool = {
    val nextStage = if (mode == LoseTheRestOnClose) Lost else DeadLettered
    all {
      theRun == Handles,
      closed,
      taken > gone,
      m1' = allTakenGet(m1, nextStage),
      m2' = allTakenGet(m2, nextStage),
      m3' = allTakenGet(m3, nextStage),
      nobodyLooks,
      seen' = contract::observe(seen, mode == LoseTheRestOnClose, false, false),
      runs(RouteRest, front, taken, taken, Ends),
    }
  }

  action clearBit(mode: Mode): bool = all {
    theRun == Ends,
    looks' = if (mode == NoLookAfterTheRun) looks else looks + 1,
    closed' = closed,
    m1' = m1,
    m2' = m2,
    m3' = m3,
    seen' = contract::observe(seen, false, false, mode == NoLookAfterTheRun),
    runs(ClearBit, front, taken, gone, NoRun),
  }

  // ---- a close -------------------------------------------------------------

  action closes(step: Action, nextFront: int, nextMarked: bool, nextRun: Run): bool = all {
    lastAction' = step,
    front' = nextFront,
    published' = published,
    taken' = taken,
    gone' = gone,
    closed' = true,
    marked' = nextMarked,
    theRun' = nextRun,
    looks' = looks,
    seen' = seen,
  }

  action setClosedBit: bool = all {
    not(closed),
    m1' = m1,
    m2' = m2,
    m3' = m3,
    closes(SetClosedBit, front, marked, theRun),
  }

  action putMark: bool = {
    def after(m: Message): Message = if (m.stage == Listed) { ...m, stage: DeadLettered } else m
    all {
      closed,
      not(marked),
      m1' = after(m1),
      m2' = after(m2),
      m3' = after(m3),
      closes(PutMark, Mark, true, if (theRun == Closes) Handles else theRun),
    }
  }

  def linksNext(s: int): bool = s == 1 or message(s - 1).stage != Unsent

  action step = any {
    {
      nondet s = OUTSIDERS.oneOf()
      val begun = message(s).stage != Unsent
      if (s > SENDERS) setClosedBit
      else if (begun) publish(s, replayMode)
      else all {
        linksNext(s),
        link(s),
      }
    },
    look(replayMode),
    take(replayMode),
    {
      nondet outcome = OUTCOMES.oneOf()
      handle(outcome, replayMode)
    },
    routeRest(replayMode),
    clearBit(replayMode),
    putMark,
  }

  // ---- invariants ----------------------------------------------------------

  val theFrontLeadsToAll =
    (if (isMessage(front)) placeOf(front) else if (front == Mark) published else taken) == published

  def inOrder(m: Message): bool =
    if (m.stage == Listed) m.place == m.arrival and taken < m.place
    else if (m.stage == Taken) m.place == m.arrival and gone < m.place and m.place <= taken
    else if (m.stage == Handled) m.place == m.arrival and m.place <= gone
    else if (m.stage == DeadLettered) m.place == m.arrival and (m.place <= gone or taken < m.place)
    else if (m.stage == Dropped) m.place == m.arrival and m.place <= gone
    else m.arrival == 0
  val firstInFirstHandled = inOrder(m1) and inOrder(m2) and inOrder(m3)

  def staysOut(m: Message): bool = and {
    m.stage == Listed implies not(marked),
    Set(DeadLettered, Refused).contains(m.stage) implies closed,
  }
  val closedForGood = and {
    marked implies (closed and front == Mark),
    staysOut(m1) and staysOut(m2) and staysOut(m3),
  }

  val nothingIsStranded = and {
    (not(closed) and isMessage(front)) implies (theRun != NoRun or looks > 0),
    taken > gone implies Set(Handles, Closes).contains(theRun),
  }

  invariant contractKept = contract::contractHolds(seen)

  val invariant = all {
    contractKept,
    theFrontLeadsToAll,
    firstInFirstHandled,
    closedForGood,
    nothingIsStranded,
  }

  // ---- runs ----------------------------------------------------------------

  def isAt(s: int, stage: Stage, place: int): bool = message(s).stage == stage and message(s).place == place

  val settled = theRun == NoRun and looks == 0 and (closed implies marked)

  run twoAreTakenTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(link(2)).then(publish(2, Normal))
      .then(take(Normal))

  run aStoppedSenderHoldsUpNobodyTest =
    init.then(link(1)).then(link(2)).then(publish(2, Normal)).then(look(Normal)).then(take(Normal))
      .then(handle(Returns, Normal)).then(take(Normal))
      .expect(isAt(2, Handled, 1) and m1.stage == Linked and theRun == Ends and invariant)
      .then(link(3)).then(publish(3, Normal))
      .then(publish(1, Normal)).expect(m1.stage == Linked and m1.earlier == 3)
      .then(publish(1, Normal)).then(clearBit(Normal)).then(look(Normal)).then(take(Normal))
      .expect(isAt(3, Taken, 2) and isAt(1, Taken, 3) and invariant)

  run aMessageAtTheEndOfARunGetsARunTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(take(Normal)).then(handle(Returns, Normal))
      .then(take(Normal))
      .then(link(2)).then(publish(2, Normal)).then(look(Normal))
      .expect(theRun == Ends and looks == 0 and isAt(2, Listed, 2) and invariant)
      .then(clearBit(Normal)).then(look(Normal))
      .expect(theRun == Waits and invariant)
      .then(take(Normal)).then(handle(Returns, Normal)).then(take(Normal)).then(clearBit(Normal)).then(look(Normal))
      .expect(isAt(2, Handled, 2) and settled and invariant)

  run aMessageThatClosesTheMailboxTest =
    twoAreTakenTest.then(link(3)).then(publish(3, Normal)).then(handle(ClosesTheMailbox, Normal))
      .expect(theRun == Closes and closed and isAt(3, Listed, 3) and invariant)
      .then(putMark).then(routeRest(Normal))
      .expect(isAt(1, Handled, 1) and isAt(2, DeadLettered, 2) and isAt(3, DeadLettered, 3) and invariant)
      .then(clearBit(Normal)).then(look(Normal)).then(look(Normal)).then(look(Normal))
      .expect(settled and front == Mark and invariant)

  run aStoppedSenderIsRefusedAfterTheCloseTest =
    init.then(link(1)).then(link(2)).then(publish(2, Normal)).then(setClosedBit)
      .expect(isAt(2, Listed, 1) and front == 2 and invariant)
      .then(putMark).then(publish(1, Normal)).then(publish(1, Normal))
      .expect(isAt(2, DeadLettered, 1) and m1.stage == Refused and invariant)

  run aCloseFromOutsideLeavesTheRestToTheRunTest =
    twoAreTakenTest.then(handle(Returns, Normal)).then(setClosedBit).then(putMark).then(routeRest(Normal))
      .expect(isAt(1, Handled, 1) and isAt(2, DeadLettered, 2) and theRun == Ends and invariant)

  run theMarkStaysWhenTheListIsTakenTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(setClosedBit).then(putMark).then(take(Normal))
      .expect(isAt(1, DeadLettered, 1) and front == Mark and theRun == Ends and invariant)
      .then(link(2)).then(publish(2, Normal))
      .expect(m2.stage == Refused and invariant)

  run aRunTakesTheListBeforeTheMarkTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(setClosedBit).then(take(Normal)).then(putMark)
      .expect(isAt(1, Taken, 1) and theRun == Handles and invariant)
      .then(routeRest(Normal))
      .expect(isAt(1, DeadLettered, 1) and theRun == Ends and invariant)

  // The run unwinds with the second message in its local batch: the second
  // message is dropped, while a third message arriving on the list is handled
  // by the next run (Pekko `Mailbox.scala:305-318`).
  run anUnwindingRunDropsTheRestAndNextRunTakesNewerOnesTest =
    twoAreTakenTest.then(link(3)).then(publish(3, Normal)).then(handle(Unwinds, Normal))
      .expect(isAt(1, Handled, 1) and isAt(2, Dropped, 2) and isAt(3, Listed, 3) and theRun == Ends and invariant)
      .then(clearBit(Normal)).then(look(Normal)).then(take(Normal)).then(handle(Returns, Normal))
      .expect(isAt(3, Handled, 3) and invariant)

  // A close after an unwinding run still leaves the dropped message accounted for.
  run anUnwindingRunDropsTheRestWhenClosedTest =
    twoAreTakenTest.then(handle(Unwinds, Normal)).then(setClosedBit).then(putMark)
      .expect(isAt(1, Handled, 1) and isAt(2, Dropped, 2) and front == Mark and theRun == Ends and invariant)

  // ---- the broken versions -------------------------------------------------

  run enterAfterTheMarkTest =
    init.then(setClosedBit).then(putMark).then(link(1)).expect(invariant)
      .then(publish(1, EnterAfterTheMark))
      .expect(not(closedForGood) and m1.stage == Listed)

  run ignoreAChangedFrontTest =
    init.then(link(1)).then(link(2)).then(publish(2, Normal)).expect(invariant)
      .then(publish(1, IgnoreAChangedFront))
      .expect(not(firstInFirstHandled) and not(theFrontLeadsToAll) and m2.stage == Lost)

  run noLookAfterThePushTest =
    init.then(link(1)).expect(invariant)
      .then(publish(1, NoLookAfterThePush))
      .expect(not(nothingIsStranded) and isAt(1, Listed, 1))

  run lookPastTheListTest =
    init.then(link(1)).then(publish(1, Normal)).expect(invariant)
      .then(look(LookPastTheList))
      .expect(not(nothingIsStranded) and isAt(1, Listed, 1))

  run eraseTheMarkTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(setClosedBit).then(putMark).expect(invariant)
      .then(take(EraseTheMark))
      .expect(not(closedForGood) and front == NoMessage)
      .then(link(2)).then(publish(2, Normal))
      .expect(m2.stage == Listed and closed)

  run latestFirstTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(link(2)).then(publish(2, Normal))
      .expect(invariant).then(take(LatestFirst))
      .expect(not(firstInFirstHandled) and isAt(2, Taken, 1))

  run loseTheRestOnCloseTest =
    twoAreTakenTest.then(handle(ClosesTheMailbox, Normal)).then(putMark).expect(invariant)
      .then(routeRest(LoseTheRestOnClose))
      .expect(not(firstInFirstHandled) and m2.stage == Lost)

  run keepTheRestOnUnwindTest =
    twoAreTakenTest.expect(invariant).then(handle(Unwinds, KeepTheRestOnUnwind))
      .expect(not(nothingIsStranded) and isAt(2, Taken, 2))

  run noLookAfterTheRunTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(take(Normal)).then(handle(Returns, Normal))
      .then(take(Normal)).then(link(2)).then(publish(2, Normal)).then(look(Normal)).expect(invariant)
      .then(clearBit(NoLookAfterTheRun))
      .expect(not(nothingIsStranded) and isAt(2, Listed, 2))

  // ---- the proof by induction ----------------------------------------------

  pure val STAGES = Unsent.to(Lost)
  pure val FRONTS = NoMessage.to(Mark)
  pure val PLACES = 0.to(SENDERS)

  def isKnown(m: Message): bool = and {
    m.place == m.arrival and m.arrival <= published,
    (m.stage == Linked and m.earlier == Mark) implies marked,
    (m.stage == DeadLettered and gone < m.place) implies marked,
    m.stage == Dropped implies m.place <= gone,
  }
  val facts = and {
    invariant,
    0 <= gone and gone <= taken and taken <= published,
    looks >= 0,
    front == Mark implies marked,
    isMessage(front) implies taken < published,
    isKnown(m1) and isKnown(m2) and isKnown(m3),
    PLACES.forall(place =>
      (1 <= place and place <= published) implies Set(m1.arrival, m2.arrival, m3.arrival).contains(place)
    ),
  }

  run theFactsHoldAtTheStartTest = init.expect(facts)

  action anyState: bool = {
    nondet stage1 = STAGES.oneOf()
    nondet stage2 = STAGES.oneOf()
    nondet stage3 = STAGES.oneOf()
    nondet earlier1 = FRONTS.oneOf()
    nondet earlier2 = FRONTS.oneOf()
    nondet earlier3 = FRONTS.oneOf()
    nondet place1 = PLACES.oneOf()
    nondet place2 = PLACES.oneOf()
    nondet place3 = PLACES.oneOf()
    nondet anyFront = FRONTS.oneOf()
    nondet anyPublished = PLACES.oneOf()
    nondet anyTaken = PLACES.oneOf()
    nondet anyGone = PLACES.oneOf()
    nondet anyClosed = Bool.oneOf()
    nondet anyMarked = Bool.oneOf()
    nondet anyRun = NoRun.to(Ends).oneOf()
    nondet anyLooks = Nat.oneOf()
    all {
      lastAction' = Init,
      front' = anyFront,
      m1' = { stage: stage1, earlier: earlier1, place: place1, arrival: place1 },
      m2' = { stage: stage2, earlier: earlier2, place: place2, arrival: place2 },
      m3' = { stage: stage3, earlier: earlier3, place: place3, arrival: place3 },
      published' = anyPublished,
      taken' = anyTaken,
      gone' = anyGone,
      closed' = anyClosed,
      marked' = anyMarked,
      theRun' = anyRun,
      looks' = anyLooks,
      seen' = contract::fresh,
    }
  }
}

module system_message_list_induction {
  import system_message_list as list

  var stepped: bool

  action init = all {
    list::anyState,
    stepped' = false,
  }

  action step = all {
    list::facts,
    list::step,
    stepped' = true,
  }

  val invariant = (stepped implies list::facts) and list::contractKept
}

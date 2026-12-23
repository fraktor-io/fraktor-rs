// spec-kind: impl
// #2439: the system messages of one mailbox lie on a list without a lock.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/dispatch:
// - `DefaultSystemMessageQueue` (Mailbox.scala:487-527). A sender puts its
//   message in front of the list with a compare-and-set. The run takes the
//   whole list. The mark `NoMessage` in place of the front turns senders away.
// - `systemDispatch` and `registerForExecution` (Dispatcher.scala:94-98 and
//   :146-171) and the end of `run` (Mailbox.scala:262-272). A sender that has
//   put its message on the list, and a run that has cleared the scheduled bit,
//   look at whether the mailbox needs a run.
// - `processAllSystemMessages` (Mailbox.scala:303-347). The run handles what it
//   took in the order it came, and takes the list again once nothing is left.
//   Once the mailbox is closed, it sends the rest to dead letters.
// - `becomeClosed` and `cleanUp` (Mailbox.scala:199-211 and :354-368). A close
//   sets the closed bit, and then puts the mark in place of the list.
// - The two orders of the lists (sysmsg/SystemMessage.scala:29-46 and :61-185).
//
// Changed on purpose: a run that unwinds puts the rest of what it took back on
// the list, ahead of what has come since (gather, putBack). In Pekko the rest
// is a local variable, and a fatal error loses it, so that a `Watch` in it is
// never answered. docs/pekko-differences/2440-system-messages-kept-on-unwind.yaml
// records the difference.
//
// Also changed on purpose: a sender that meets the mark gets its message back
// and sends it to dead letters. Pekko's `systemEnqueue` sends it there itself,
// on the same thread.
//
// The start of an actor that has waited for its parent takes the same steps as
// a run that unwinds (`Mailbox::point_and_enqueue_create`). Nobody runs the
// actor yet, so its parent is alone in taking from the list, and a sender leaves
// the run to it. The parent has `Create` in its hands. It gathers what has come,
// puts it back behind `Create`, and looks at whether the mailbox needs a run.
// Pekko too makes the cell with its `Create` only then, and replays what has
// waited (RepointableActorRef.scala:112-142 and :224-250).
//
// Left out: normal messages and the suspend count, which mailbox_scheduling.qnt
// describes, and nodes that get the address of a freed one, which
// unbounded_queue.qnt describes for the same list. So a run ends once it finds
// the list empty, and a link names the message at the front.
//
// A sender links its message to the front it sees (link), and makes the message
// the front with a compare-and-set (publish). When the front has changed since,
// it links the message to the front there is now and tries again. It may stop
// between the two steps for any time.
//
// A close from outside may come at any time, also between two messages of a
// run. A message may also close the mailbox itself, as `Terminate` does.
//
// Every sender sends one message, named after it.
//
// `quint verify` checks `system_message_list_induction`, at the end of this
// file. It takes one step from every state that has the facts below, so it
// covers traces of any length. Three senders are enough for one message in the
// hands of the run, one on the list, and one whose sender is on its way.
module system_message_list {
  // Integers and one record per message, because Apalache is slow on tagged
  // unions, maps and lists.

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
  // Dropped by a run that unwinds in a closed mailbox.
  pure val Dropped: Stage = 7
  // On its way to nobody, which happens only in the broken versions.
  pure val Lost: Stage = 8

  // What the front and a link hold: nothing, the name of a message, or the
  // mark.
  pure val NoMessage = 0
  pure val Mark = 4
  pure def isMessage(front: int): bool = front != NoMessage and front != Mark

  type Message = {
    stage: Stage,
    // The front that the message is linked to.
    earlier: int,
    // Its place from the first message on, counted along the links when it
    // gets on the list.
    place: int,
    // Its place among all that were published (ghost).
    arrival: int,
  }

  pure val SENDERS = 3
  // Who acts from outside: the senders, and whoever closes the mailbox.
  pure val OUTSIDERS = 1.to(SENDERS + 1)

  // Where the run of the mailbox is. The scheduled bit is set except in NoRun.
  type Run = int
  pure val NoRun: Run = 0
  // It waits for a thread.
  pure val Waits: Run = 1
  // It takes and handles messages.
  pure val Handles: Run = 2
  // The message in its hands has set the closed bit and puts the mark next.
  pure val Closes: Run = 3
  // It unwinds with messages left, and takes what has come since.
  pure val Gathers: Run = 4
  // It unwinds, and puts everything it has back.
  pure val PutsBack: Run = 5
  // It clears the scheduled bit next.
  pure val Ends: Run = 6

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
  pure val LoseTheRestOnUnwind: Mode = 8
  pure val RestBehindNewerOnes: Mode = 9
  pure val OverwriteNewerOnes: Mode = 10
  pure val NoLookAfterTheRun: Mode = 11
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
    | Gather
    | PutBack
    | ClearBit

  var lastAction: Action
  var front: int
  // The message of each sender.
  var m1: Message
  var m2: Message
  var m3: Message
  // How many messages were published, how many of these are not on the list any
  // more because the run took them, and how many of these it has no more. The
  // run has the places from `gone + 1` to `taken`.
  var published: int
  var taken: int
  var gone: int
  // The closed bit of the status word, and whether the close has put the mark.
  var closed: bool
  var marked: bool
  var theRun: Run
  // How many senders and ended runs have yet to look at whether the mailbox
  // needs a run.
  var looks: int

  def message(s: int): Message = if (s == 1) m1 else if (s == 2) m2 else m3

  // The place on the list of the message `name`, or 0 when it is not there.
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
      sends(Link({ s: s }), front, published, looks),
    }
  }

  // The new front leads to the message it is linked to, and on from there. What
  // the list held beyond that place is lost.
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

  // Somebody who has pushed a message, or cleared the scheduled bit, looks at
  // the status and at the list, and sets the bit when a run is needed.
  action look(mode: Mode): bool = {
    val needed = theRun == NoRun and not(closed) and isMessage(front) and mode != LookPastTheList
    all {
      looks > 0,
      looks' = looks - 1,
      closed' = closed,
      m1' = m1,
      m2' = m2,
      m3' = m3,
      runs(Look, front, taken, gone, if (needed) Waits else theRun),
    }
  }

  // A message once the run has taken the whole list.
  def takenOff(m: Message, mode: Mode): Message =
    if (m.stage != Listed) m
    else if (mode == LatestFirst) { ...m, stage: Taken, place: taken + published + 1 - m.place }
    else { ...m, stage: Taken }

  // The run has nothing left and takes the list. It ends when it finds none.
  action take(mode: Mode): bool = {
    val found = isMessage(front)
    all {
      theRun == Waits or (theRun == Handles and taken == gone),
      m1' = takenOff(m1, mode),
      m2' = takenOff(m2, mode),
      m3' = takenOff(m3, mode),
      nobodyLooks,
      runs(
        Take,
        if (found or mode == EraseTheMark) NoMessage else front,
        if (found) published else taken,
        gone,
        if (found) Handles else Ends,
      ),
    }
  }

  // The messages in the hands of the run, but for the first of them, get
  // `nextStage`.
  def restGets(m: Message, nextStage: Stage): Message =
    if (m.stage == Taken and m.place > gone + 1) { ...m, stage: nextStage } else m

  // The first message in the hands of the run is handled. The run sees the
  // closed bit before each one.
  action handle(outcome: Outcome, mode: Mode): bool = {
    val losesTheRest = outcome == Unwinds and mode == LoseTheRestOnUnwind
    val rest = if (losesTheRest) Lost else Taken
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
      runs(
        Handle({ outcome: outcome }),
        front,
        taken,
        if (losesTheRest) taken else gone + 1,
        if (outcome == ClosesTheMailbox) Closes
        else if (outcome == Returns) Handles
        else if (losesTheRest or taken == gone + 1) Ends
        else Gathers,
      ),
    }
  }

  def allTakenGet(m: Message, nextStage: Stage): Message = if (m.stage == Taken) { ...m, stage: nextStage } else m

  // The run sees the closed bit and sends the rest to dead letters.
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
      runs(RouteRest, front, taken, taken, Ends),
    }
  }

  // The run unwinds. It takes what has come since, behind the rest that it has.
  action gather(mode: Mode): bool = {
    def behindTheRest(m: Message): Message =
      if (mode != RestBehindNewerOnes) takenOff(m, mode)
      else if (m.stage == Listed) { ...m, stage: Taken, place: m.place - (taken - gone) }
      else if (m.stage == Taken) { ...m, place: m.place + (published - taken) }
      else m
    all {
      theRun == Gathers,
      m1' = behindTheRest(m1),
      m2' = behindTheRest(m2),
      m3' = behindTheRest(m3),
      nobodyLooks,
      runs(
        Gather,
        if (isMessage(front)) NoMessage else front,
        if (isMessage(front)) published else taken,
        gone,
        PutsBack,
      ),
    }
  }

  // The run puts all it has back with one compare-and-set, if the list is still
  // empty. A closed list hands it back, and the unwinding run drops it.
  action putBack(mode: Mode): bool = {
    val refused = front == Mark
    val succeeds = front == NoMessage or (not(refused) and mode == OverwriteNewerOnes)
    def after(m: Message): Message =
      if (refused) allTakenGet(m, Dropped)
      else if (succeeds and m.stage == Listed) { ...m, stage: Lost }
      else if (succeeds) allTakenGet(m, Listed)
      else m
    val latest = if (m1.stage == Taken and m1.place == taken) 1 else if (m2.stage == Taken and m2.place == taken) 2 else 3
    all {
      theRun == PutsBack,
      m1' = after(m1),
      m2' = after(m2),
      m3' = after(m3),
      nobodyLooks,
      runs(
        PutBack,
        if (succeeds) latest else front,
        if (succeeds) gone else taken,
        if (refused) taken else gone,
        if (refused or succeeds) Ends else Gathers,
      ),
    }
  }

  // The run clears the scheduled bit, and has yet to look once more.
  action clearBit(mode: Mode): bool = all {
    theRun == Ends,
    looks' = if (mode == NoLookAfterTheRun) looks else looks + 1,
    closed' = closed,
    m1' = m1,
    m2' = m2,
    m3' = m3,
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
  }

  // The first step of a close from outside.
  action setClosedBit: bool = all {
    not(closed),
    m1' = m1,
    m2' = m2,
    m3' = m3,
    closes(SetClosedBit, front, marked, theRun),
  }

  // The second step of whoever set the closed bit: the mark takes the place of
  // the list, whose messages go to dead letters.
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

  // Senders differ only by name, so they link their messages in the order of
  // their names.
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
    gather(replayMode),
    putBack(replayMode),
    clearBit(replayMode),
    putMark,
  }

  // ---- invariants ----------------------------------------------------------

  // The front is the latest message, so the list leads to all that the run has
  // not taken.
  val theFrontLeadsToAll =
    (if (isMessage(front)) placeOf(front) else if (front == Mark) published else taken) == published

  // Every published message has its place in the order of arrival, and is in one
  // place: gone from the hands of the run, still there, or on the list. The run
  // handles them in that order and skips none. None is lost.
  def inOrder(m: Message): bool =
    if (m.stage == Listed) m.place == m.arrival and taken < m.place
    else if (m.stage == Taken) m.place == m.arrival and gone < m.place and m.place <= taken
    else if (m.stage == Handled) m.place == m.arrival and m.place <= gone
    else if (m.stage == DeadLettered or m.stage == Dropped) m.place == m.arrival and (m.place <= gone or taken < m.place)
    else m.arrival == 0
  val firstInFirstHandled = inOrder(m1) and inOrder(m2) and inOrder(m3)

  // The mark stays for good, nothing lies on a list that has it, and whoever is
  // turned away or sent to dead letters finds the mailbox closed.
  def staysOut(m: Message): bool = and {
    m.stage == Listed implies not(marked),
    Set(DeadLettered, Refused, Dropped).contains(m.stage) implies closed,
  }
  val closedForGood = and {
    marked implies (closed and front == Mark),
    staysOut(m1) and staysOut(m2) and staysOut(m3),
  }

  // A message on the list of an open mailbox has a run that takes it, or
  // somebody has yet to look. What a run has taken stays with a run.
  val nothingIsStranded = and {
    (not(closed) and isMessage(front)) implies (theRun != NoRun or looks > 0),
    taken > gone implies Set(Handles, Closes, Gathers, PutsBack).contains(theRun),
  }

  val invariant = all {
    theFrontLeadsToAll,
    firstInFirstHandled,
    closedForGood,
    nothingIsStranded,
  }

  // ---- runs ----------------------------------------------------------------

  def isAt(s: int, stage: Stage, place: int): bool = message(s).stage == stage and message(s).place == place

  // Whoever has yet to act has acted, and the mailbox is idle.
  val settled = theRun == NoRun and looks == 0 and (closed implies marked)

  // Two messages were on the list, and their run has taken them.
  run twoAreTakenTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(link(2)).then(publish(2, Normal))
      .then(take(Normal))

  // A sender that stopped before its compare-and-set holds up neither another
  // sender nor the run, and its message comes after theirs.
  run aStoppedSenderHoldsUpNobodyTest =
    init.then(link(1)).then(link(2)).then(publish(2, Normal)).then(look(Normal)).then(take(Normal))
      .then(handle(Returns, Normal)).then(take(Normal))
      .expect(isAt(2, Handled, 1) and m1.stage == Linked and theRun == Ends and invariant)
      .then(link(3)).then(publish(3, Normal))
      .then(publish(1, Normal)).expect(m1.stage == Linked and m1.earlier == 3)
      .then(publish(1, Normal)).then(clearBit(Normal)).then(look(Normal)).then(take(Normal))
      .expect(isAt(3, Taken, 2) and isAt(1, Taken, 3) and invariant)

  // A message that comes while the run ends gets a run from whoever looks
  // last: its sender finds the scheduled bit set, and the ended run looks once
  // more.
  run aMessageAtTheEndOfARunGetsARunTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(take(Normal)).then(handle(Returns, Normal))
      .then(take(Normal))
      .then(link(2)).then(publish(2, Normal)).then(look(Normal))
      .expect(theRun == Ends and looks == 0 and isAt(2, Listed, 2) and invariant)
      .then(clearBit(Normal)).then(look(Normal))
      .expect(theRun == Waits and invariant)
      .then(take(Normal)).then(handle(Returns, Normal)).then(take(Normal)).then(clearBit(Normal)).then(look(Normal))
      .expect(isAt(2, Handled, 2) and settled and invariant)

  // The first message closes the mailbox. What came after it goes to dead
  // letters: the second message from the hands of the run, and the third from
  // the list.
  run aMessageThatClosesTheMailboxTest =
    twoAreTakenTest.then(link(3)).then(publish(3, Normal)).then(handle(ClosesTheMailbox, Normal))
      .expect(theRun == Closes and closed and isAt(3, Listed, 3) and invariant)
      .then(putMark).then(routeRest(Normal))
      .expect(isAt(1, Handled, 1) and isAt(2, DeadLettered, 2) and isAt(3, DeadLettered, 3) and invariant)
      .then(clearBit(Normal)).then(look(Normal)).then(look(Normal)).then(look(Normal))
      .expect(settled and front == Mark and invariant)

  // A close waits for no sender, and the sender on its way gets its message
  // back.
  run aStoppedSenderIsRefusedAfterTheCloseTest =
    init.then(link(1)).then(link(2)).then(publish(2, Normal)).then(setClosedBit)
      .expect(isAt(2, Listed, 1) and front == 2 and invariant)
      .then(putMark).then(publish(1, Normal)).then(publish(1, Normal))
      .expect(isAt(2, DeadLettered, 1) and m1.stage == Refused and invariant)

  // The mailbox closes from outside while its run has messages. The run sends
  // the rest to dead letters, and the mark stays when it takes the list again.
  run aCloseFromOutsideLeavesTheRestToTheRunTest =
    twoAreTakenTest.then(handle(Returns, Normal)).then(setClosedBit).then(putMark).then(routeRest(Normal))
      .expect(isAt(1, Handled, 1) and isAt(2, DeadLettered, 2) and theRun == Ends and invariant)

  run theMarkStaysWhenTheListIsTakenTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(setClosedBit).then(putMark).then(take(Normal))
      .expect(isAt(1, DeadLettered, 1) and front == Mark and theRun == Ends and invariant)
      .then(link(2)).then(publish(2, Normal))
      .expect(m2.stage == Refused and invariant)

  // The run takes messages that a close from outside has not reached yet. Then
  // they are its own to send to dead letters.
  run aRunTakesTheListBeforeTheMarkTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(setClosedBit).then(take(Normal)).then(putMark)
      .expect(isAt(1, Taken, 1) and theRun == Handles and invariant)
      .then(routeRest(Normal))
      .expect(isAt(1, DeadLettered, 1) and theRun == Ends and invariant)

  // The run unwinds with the second message in its hands. A sender on its way
  // comes between the two steps of the put-back, and its message ends up behind
  // the rest. The next run goes on with the rest.
  run theRestGoesBackAheadOfNewerOnesTest =
    twoAreTakenTest.then(link(3)).then(handle(Unwinds, Normal)).then(gather(Normal)).then(publish(3, Normal))
      .expect(theRun == PutsBack and isAt(2, Taken, 2) and isAt(3, Listed, 3) and invariant)
      .then(putBack(Normal)).expect(theRun == Gathers and front == 3 and invariant)
      .then(gather(Normal)).then(putBack(Normal))
      .expect(isAt(2, Listed, 2) and isAt(3, Listed, 3) and front == 3 and theRun == Ends and invariant)
      .then(clearBit(Normal)).then(look(Normal)).then(take(Normal)).then(handle(Returns, Normal))
      .expect(isAt(2, Handled, 2) and isAt(3, Taken, 3) and invariant)

  // The third sender saw the second message at the front. The run took that
  // message and put it back, so the compare-and-set succeeds.
  run aMessagePutBackIsTheFrontAgainTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(link(2)).then(publish(2, Normal)).then(link(3))
      .then(take(Normal)).then(handle(Unwinds, Normal)).then(gather(Normal)).then(putBack(Normal))
      .expect(front == 2 and message(3).earlier == 2)
      .then(publish(3, Normal))
      .expect(isAt(2, Listed, 2) and isAt(3, Listed, 3) and front == 3 and invariant)

  // The mailbox closes under a run that unwinds. Nobody is left to send the
  // rest to dead letters, and the run drops it.
  run anUnwindingRunDropsTheRestOnceClosedTest =
    twoAreTakenTest.then(handle(Unwinds, Normal)).then(gather(Normal)).then(setClosedBit).then(putMark)
      .then(putBack(Normal))
      .expect(isAt(2, Dropped, 2) and front == Mark and theRun == Ends and invariant)

  // ---- the broken versions -------------------------------------------------

  run enterAfterTheMarkTest =
    init.then(setClosedBit).then(putMark).then(link(1)).expect(invariant)
      .then(publish(1, EnterAfterTheMark))
      .expect(not(closedForGood) and m1.stage == Listed)

  run ignoreAChangedFrontTest =
    init.then(link(1)).then(link(2)).then(publish(2, Normal)).expect(invariant)
      .then(publish(1, IgnoreAChangedFront))
      .expect(not(firstInFirstHandled) and not(theFrontLeadsToAll) and m2.stage == Lost)

  // The run was over before the message came, so only its sender can look.
  run noLookAfterThePushTest =
    init.then(link(1)).expect(invariant)
      .then(publish(1, NoLookAfterThePush))
      .expect(not(nothingIsStranded) and isAt(1, Listed, 1))

  run lookPastTheListTest =
    init.then(link(1)).then(publish(1, Normal)).expect(invariant)
      .then(look(LookPastTheList))
      .expect(not(nothingIsStranded) and isAt(1, Listed, 1))

  // The mailbox closed from outside, and its run takes the list. The next
  // sender is told that its message is on its way, and nobody takes it.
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

  // What a fatal error does to the rest in Pekko.
  run loseTheRestOnUnwindTest =
    twoAreTakenTest.expect(invariant).then(handle(Unwinds, LoseTheRestOnUnwind))
      .expect(not(firstInFirstHandled) and m2.stage == Lost)

  run restBehindNewerOnesTest =
    twoAreTakenTest.then(handle(Unwinds, Normal)).then(link(3)).then(publish(3, Normal)).expect(invariant)
      .then(gather(RestBehindNewerOnes))
      .expect(not(firstInFirstHandled) and isAt(3, Taken, 2) and isAt(2, Taken, 3))

  run overwriteNewerOnesTest =
    twoAreTakenTest.then(handle(Unwinds, Normal)).then(gather(Normal)).then(link(3)).then(publish(3, Normal))
      .expect(invariant).then(putBack(OverwriteNewerOnes))
      .expect(not(firstInFirstHandled) and m3.stage == Lost)

  // The sender looked while the scheduled bit was set, so only the run can look
  // after it cleared the bit.
  run noLookAfterTheRunTest =
    init.then(link(1)).then(publish(1, Normal)).then(look(Normal)).then(take(Normal)).then(handle(Returns, Normal))
      .then(take(Normal)).then(link(2)).then(publish(2, Normal)).then(look(Normal)).expect(invariant)
      .then(clearBit(NoLookAfterTheRun))
      .expect(not(nothingIsStranded) and isAt(2, Listed, 2))

  // ---- the proof by induction ----------------------------------------------

  pure val STAGES = Unsent.to(Lost)
  pure val FRONTS = NoMessage.to(Mark)
  pure val PLACES = 0.to(SENDERS)

  // What the steps rely on besides the invariant.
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
    Set(Gathers, PutsBack).contains(theRun) implies gone < taken,
    isKnown(m1) and isKnown(m2) and isKnown(m3),
    PLACES.forall(place =>
      (1 <= place and place <= published) implies Set(m1.arrival, m2.arrival, m3.arrival).contains(place)
    ),
  }

  run theFactsHoldAtTheStartTest = init.expect(facts)

  // Any values of the right types. A place is the arrival, as the facts say.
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

  val invariant = stepped implies list::facts
}

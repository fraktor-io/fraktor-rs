// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// How the run of a mailbox reaches an executor without the list of waiting
// work that all actors of a system share (#105).
//
// A mailbox that wins its scheduled bit draws a number for the run and keeps
// it. The executor gets a ticket that names the mailbox and the number, called
// a box here. Whoever takes the number out of the mailbox has the run. Once the
// end of the system has been asked for, runs go through the list as before,
// because a caller that drives the end takes them from there. A box whose number
// is gone is a plain ticket: it runs the first entry of the list.
//
// The code of Pekko v2.0.0 that this follows is below
// `pekko/actor/src/main/scala/org/apache/pekko`:
//   dispatch/Dispatcher.scala:146-171 : `registerForExecution` hands the
//       mailbox that won the bit to the executor. After a refusal it tries once
//       more, then it lowers the bit and reports the error. A mailbox that has
//       closed is not handed over (dispatch/Mailbox.scala:255-260), so nobody
//       reports a refusal for one.
//   dispatch/Mailbox.scala:216-238, 262-272 : the scheduled bit, and `run`,
//       which lowers the bit at the end and registers the mailbox again.
//   dispatch/AbstractDispatcher.scala:279-285 : `unregister` closes the mailbox
//       of an actor that stops.
//
// Deliberate changes. Pekko has no counterpart for any of these states.
//   the number of a run (`waiting`, `last`, `no`) : Pekko's executor holds the
//       mailbox, and one that has closed still runs and does nothing
//       (Mailbox.scala:264). Here a run holds a reservation, and the end of the
//       system waits until none is left (`shares`). So a close takes the run
//       away while the executor still has the ticket, and the number tells that
//       ticket from the one of a later run. Work of a guardian holds a
//       reservation too, from its place in the list until its frame is left.
//   tickets (`boxes`, `tickets`) : the executor port takes a function without
//       arguments, because the port crate knows no mailbox.
//   the list and its lock (`list`, `bag`) : a no_std host without threads drives
//       its system by hand and has no executor that could hold the runs. The
//       guardians have no mailbox here, so their work is in the list too. In
//       Pekko they are actors (actor/ActorRefProvider.scala:322-360).
//   parked tickets (`parked`) : Pekko throws a second refusal at the caller. Work
//       of a guardian has no caller that could send it again, so its ticket waits
//       until the executor takes another one.
//   the end (`ending`, `gathered`, `frame`, `byHand`) : Pekko counts no runs. Its
//       system has ended when the root guardian has stopped
//       (actor/ActorRefProvider.scala:455-468). Here a decision ends the system,
//       and it has to see every run that waits or is active. It reads one number
//       for that, the count of the reservations.
// What a user can notice is in docs/design/issue-105-direct-hand-over.md.
//
// What the steps stand for (`crates/actor/kernel/src/kernel`):
//   send, idled          : `Mailbox::try_schedule` of a sender and of a run
//   kept, submits        : `ManualExecutor::keep_in_mailbox`
//   enlisted             : the section of the list in `ManualExecutor::enqueue`
//   accept, unpark       : `ManualExecutor::dispatch` with the parked tickets
//   refuse, takesBack    : `RecoverHandOver`, `ManualExecutor::take_back`
//   enters, claims, pops : `Executor::run_ticket`, and `run_end_until_idle`
//   closing, closing2    : `Mailbox::close`, `ManualExecutor::take_runs_of`
//   decide, gathers      : `Executor::advance_end_once`, `gather_runs`
//   shut, closes, stops  : `SharedTables::close_routes`, `Executor::stop_all`
//   commit               : `commit_actor_entry`
//   leavesG, frees       : the end of `Executor::run_ticket_task`, which gives
//       the reservation of work of no mailbox back after it has left the frame
//
// Rust-specific transitions:
//   (1) in flight : a box that waits in the executor while its mailbox closes,
//       its run moves into the list, or the whole system closes.
//   (2) a drop that never runs : an executor that dies loses its boxes.
//   (3) unwinding : a stop that foreign code unwinds halfway (`unwinds`).
//
// Not here, because other models hold it: the queue of a mailbox and its bit
// (`mailbox_scheduling.qnt`), the guardian's turns (`dispatcher_tickets.qnt`),
// who drives a requested end (`run_end_attention.qnt`), and who waits for it
// (`system_end_waits.qnt`). Every step is one
// step for all contexts. The orderings that this needs are checked by Miri and
// by `tools/syn-check`.
//
// Broken modes (negative controls):
//   noRecheck            : a sender does not look at the close and the end again
//   closedLeavesNoBox    : a sender keeps the box of a mailbox that closed
//   loserLeaves          : a box that lost its number does nothing
//   loserRuns            : a box that lost its number runs the mailbox anyway
//   closeKeepsNumber     : a close leaves the number behind
//   closeKeepsShare      : a close takes the number and keeps its reservation
//   refusalByMailbox     : a refused sender takes any number of the mailbox
//   refusedStaysScheduled: a refused sender leaves the bit up
//   refusedKeepsNumber   : a refused sender leaves its number behind
//   refusedLeaves        : a refused sender neither takes back nor parks
//   closedLeavesTheEnd   : a sender refused for a closed mailbox ignores the end
//   gatherSplit          : numbers leave in one section, enter in the next
//   gatherIgnoresClose   : the move lists the run of a closed mailbox
//   decidesByList        : a decision reads the list in place of the count
//   guardianUncounted    : work of a guardian holds no reservation
//   closeSkipsMove       : the system closes without moving the runs
//   silentClose          : the system closes without raising the flag
//   mixedNumbers         : the list numbers its entries itself
//   boxOwnsRun           : the box holds the run and its reservation
//   noLookAgain          : a run lowers the bit and ignores a new message
//   directSkipsParked    : an accepted box leaves the parked tickets parked
//   storesOutsideTable   : a mailbox keeps a run before its actor is known
module dispatcher_direct_run {
  // Callers send, close a mailbox, and ask for the end. Workers run boxes and tickets. Idle contexts are alike, so only
  // the lowest idle one of each kind starts something.
  pure val CALLERS = Set(1, 2, 3)
  pure val WORKERS = Set(11, 12)
  pure val CTX = CALLERS.union(WORKERS)
  pure val MAILBOXES = Set("a", "b")

  type Ref = (str, int)
  // A run in the list, or the guardian's work ("g"). `n` is the number it shows and `own` the one its mailbox drew. They
  // differ only under `mixedNumbers`.
  type Entry = { m: str, n: int, own: int }
  // How far a search goes, and which parts it has besides sends, closes, and the end: work of no mailbox, an actor `b`
  // that is not in the table yet, the close of the whole system, and an executor that dies.
  type Scope = { sends: int, refusals: int, guardian: bool, outside: bool, shut: bool, dies: bool }
  type State = {
    mode: str, scope: Scope,
    sched: str -> bool, closed: str -> bool, waiting: str -> int, last: str -> int, msgs: str -> int,
    // The mailboxes in the table. `left` are those that a stop took out of it before it unwound.
    table: Set[str], left: Set[str],
    list: List[Entry], listNo: int,
    // What the executor holds, and the tickets it still has to take from the slot.
    boxes: Set[Ref], tickets: int, parked: int,
    // The reservations that the completion of the end waits for.
    shares: int,
    // `ending` is read without a lock, `gathered` under the lock of the tables.
    ending: bool, gathered: bool, byHand: bool, alive: bool, routes: bool, listOpen: bool,
    // The contexts in a run frame, and what each context is doing, for which mailbox and number.
    frame: Set[int], pc: int -> str, at: int -> str, no: int -> int, own: int -> int, bag: List[Entry],
    sends: int, refusals: int,
    // Ghosts: what went wrong earlier.
    refusedIdle: str -> bool, tookNewer: bool, missed: bool, passedOver: bool,
  }

  pure val CORE = { sends: 2, refusals: 1, guardian: false, outside: false, shut: false, dies: true }
  pure val GUARDIAN = { ...CORE, refusals: 2, guardian: true, dies: false }
  pure val OUTSIDE = { ...CORE, outside: true }
  pure val SHUT = { ...CORE, shut: true }
  pure val ALL = { sends: 4, refusals: 2, guardian: true, outside: false, shut: true, dies: true }

  var s: State

  pure def start(mode: str, scope: Scope): State = {
    mode: mode, scope: scope,
    sched: MAILBOXES.mapBy(_ => false), closed: MAILBOXES.mapBy(_ => false), waiting: MAILBOXES.mapBy(_ => 0),
    last: MAILBOXES.mapBy(_ => 0), msgs: MAILBOXES.mapBy(_ => 0),
    table: if (scope.outside) Set("a") else MAILBOXES, left: Set(), list: List(), listNo: 0,
    boxes: Set(), tickets: 0, parked: 0, shares: 0,
    ending: false, gathered: false, byHand: false, alive: true, routes: true, listOpen: true,
    frame: Set(), pc: CTX.mapBy(_ => "idle"), at: CTX.mapBy(_ => "a"), no: CTX.mapBy(_ => 0), own: CTX.mapBy(_ => 0),
    bag: List(), sends: 0, refusals: 0,
    refusedIdle: MAILBOXES.mapBy(_ => false), tookNewer: false, missed: false, passedOver: false,
  }
  // The starts of the complete searches, one for each scope, and the start that random runs and Apalache use.
  action initCore = s' = start("none", CORE)
  action initGuardian = s' = start("none", GUARDIAN)
  action initOutside = s' = start("none", OUTSIDE)
  action initShut = s' = start("none", SHUT)
  action init = {
    nondet scope = oneOf(Set(CORE, GUARDIAN, OUTSIDE, SHUT, ALL))
    s' = start("none", scope)
  }
  action startWith(mode: str, scope: Scope): bool = s' = start(mode, scope)

  // --- what must hold ---
  pure def among(t: State, pcs: Set[str]): Set[int] = CTX.filter(c => pcs.contains(t.pc.get(c)))
  pure def on(t: State, m: str, pcs: Set[str]): Set[int] = among(t, pcs).filter(c => t.at.get(c) == m)
  pure def entries(t: State, m: str): int = length(t.list.select(r => r.m == m)) + length(t.bag.select(r => r.m == m))
  // Under `boxOwnsRun` the run travels with the box.
  pure def inBoxes(t: State, m: str): int =
    if (t.mode != "boxOwnsRun") 0
    else size(t.boxes.filter(r => r._1 == m)) + size(on(t, m, Set("hand", "refused", "holds", "entered")))
  pure def places(t: State, m: str): int =
    size(on(t, m, Set("won", "outside", "moving", "popped", "running", "ran"))) + entries(t, m) + inBoxes(t, m)
      + (if (t.waiting.get(m) != 0) 1 else 0)
  // A scheduled mailbox has its run in one place, an idle one has none. A closed system drops the runs it finds and leaves
  // the bit up.
  pure def oneRunPerMailbox(t: State): bool = MAILBOXES.forall(m =>
    t.closed.get(m) or places(t, m) == (if (t.sched.get(m)) 1 else 0) or (places(t, m) == 0 and not(t.routes)))
  pure def oneRunner(t: State): bool = MAILBOXES.forall(m => size(on(t, m, Set("running", "ran"))) <= 1)
  // The pieces of work that are not done yet, wherever they are.
  pure def live(t: State): int = size(MAILBOXES.filter(m => t.waiting.get(m) != 0))
    + size(among(t, Set("won", "outside", "moving", "popped", "running", "ran", "idled", "leavesG", "frees")))
    + length(t.list) + length(t.bag) + inBoxes(t, "a") + inBoxes(t, "b")
  pure def sharesBalanced(t: State): bool = t.shares == live(t)
  pure val NAMED = Set("stored", "lookEnd", "retake", "hand", "refused", "holds", "entered")
  // A box, or whoever makes or holds one, knows the number of a mailbox. An executor that died may have lost it.
  pure def numberHasABox(t: State): bool = MAILBOXES.forall(m =>
    t.waiting.get(m) == 0 or not(t.alive) or t.boxes.contains((m, t.waiting.get(m)))
      or on(t, m, NAMED).exists(c => t.no.get(c) == t.waiting.get(m)))
  pure def spent(t: State, r: Ref): bool = t.waiting.get(r._1) != r._2
  pure def ticketsIn(t: State): int = t.tickets + t.parked + size(t.boxes.filter(r => spent(t, r)))
    + size(among(t, Set("handT", "refusedT", "holdsT", "ticket")))
    + size(among(t, NAMED).filter(c => spent(t, (t.at.get(c), t.no.get(c)))))
  // A box whose number is gone counts as a ticket. Entries of a mailbox that is being closed are about to be taken out.
  pure def entryHasATicket(t: State): bool = t.byHand or not(t.alive) or not(t.routes)
    or length(t.list.select(r => on(t, r.m, Set("closing", "closing2")) == Set())) <= ticketsIn(t)
  // Once the runs have moved, only a sender that is about to look again can leave a number.
  pure def aboutToTakeBack(t: State, m: str): bool =
    on(t, m, Set("stored", "lookEnd", "retake")).exists(c => t.no.get(c) == t.waiting.get(m))
  pure def endFindsEveryRun(t: State): bool =
    (not(t.gathered) and t.routes) or MAILBOXES.forall(m => t.waiting.get(m) == 0 or aboutToTakeBack(t, m))
  // No decision took the system for idle while a piece of work was left.
  pure def decisionSeesEveryRun(t: State): bool = not(t.missed)
  pure def refusalTakesItsOwn(t: State): bool = not(t.tookNewer)
  pure def noStrandedMessage(t: State): bool = MAILBOXES.forall(m =>
    t.msgs.get(m) == 0 or t.sched.get(m) or t.closed.get(m) or t.refusedIdle.get(m) or on(t, m, Set("idled")) != Set())
  pure def closedKeepsNothing(t: State): bool = MAILBOXES.forall(m => not(t.closed.get(m)) or and {
    t.waiting.get(m) == 0 or on(t, m, Set("closing", "stored", "retake")) != Set()
      or (t.ending and on(t, m, Set("lookEnd")) != Set()) or among(t, Set(if (m == "a") "takesA" else "takesB")) != Set(),
    entries(t, m) == 0 or on(t, m, Set("closing", "closing2")) != Set() or (not(t.routes) and t.listOpen),
  })
  pure def parkedIsHandedOver(t: State): bool = not(t.passedOver) or among(t, Set("unparks")) != Set()
  pure def closeIsAnnounced(t: State): bool = t.routes or t.ending
  pure def quiet(t: State): bool = CTX.forall(c => t.pc.get(c) == "idle")
  pure def quietMeansNothingLeft(t: State): bool =
    not(quiet(t) and t.alive and t.routes and t.boxes == Set() and t.tickets == 0 and t.parked == 0)
      or (t.shares == 0 and t.list == List() and MAILBOXES.forall(m => t.waiting.get(m) == 0))
  // The list closes last. Then no reservation is left, whatever happened to the boxes, and also after a stop that unwound.
  pure def endReleasesEverything(t: State): bool = not(quiet(t) and not(t.listOpen)) or t.shares == 0

  val invariant = and {
    oneRunPerMailbox(s), oneRunner(s), sharesBalanced(s), numberHasABox(s), entryHasATicket(s), endFindsEveryRun(s),
    decisionSeesEveryRun(s), refusalTakesItsOwn(s), noStrandedMessage(s), closedKeepsNothing(s), parkedIsHandedOver(s),
    closeIsAnnounced(s), quietMeansNothingLeft(s), endReleasesEverything(s),
  }

  // --- a submitter ---
  pure def goto(t: State, c: int, p: str): State = { ...t, pc: t.pc.set(c, p) }
  // The context is through. If it is in a run frame, it still has to leave it.
  pure def done(t: State, c: int): State = {
    ...t, pc: t.pc.set(c, if (t.frame.contains(c)) "leaves" else "idle"), at: t.at.set(c, "a"), no: t.no.set(c, 0),
    own: t.own.set(c, 0),
  }
  pure def sent(t: State, c: int, m: str): State = {
    val u = { ...t, msgs: t.msgs.setBy(m, x => x + 1), sends: t.sends + 1, refusedIdle: t.refusedIdle.set(m, false) }
    if (t.sched.get(m)) u else goto({ ...u, sched: t.sched.set(m, true), shares: t.shares + 1, at: t.at.set(c, m) }, c, "won")
  }
  // Work of no mailbox, such as a child's failure for the guardian, always goes to the list. It counts from there on.
  pure def sentG(t: State, c: int): State = goto({
    ...t, sends: t.sends + 1, list: t.list.append({ m: "g", n: 0, own: 0 }), at: t.at.set(c, "g"),
    shares: if (t.mode == "guardianUncounted") t.shares else t.shares + 1,
  }, c, "handT")
  // The winner of the bit saw no end, perhaps long ago. It leaves the number in the mailbox, unless the move would not
  // find it there because the actor is not in the table yet.
  pure def kept(t: State, c: int): State = {
    val m = t.at.get(c)
    val n = t.last.get(m) + 1
    val u = { ...t, last: t.last.set(m, n), no: t.no.set(c, n), own: t.own.set(c, n) }
    if (not(t.table.contains(m)) and t.mode != "storesOutsideTable") goto(t, c, "outside")
    else if (t.mode == "boxOwnsRun") goto(u, c, "hand")
    else goto({ ...u, waiting: t.waiting.set(m, n) }, c, if (t.mode == "noRecheck") "hand" else "stored")
  }
  // The run enters the list. A closed mailbox and the closed list refuse it in the same section.
  pure def enlisted(t: State, c: int): State = {
    val m = t.at.get(c)
    val own = if (t.pc.get(c) == "moving") t.own.get(c) else t.last.get(m) + 1
    val n = if (t.mode == "mixedNumbers") t.listNo + 1 else own
    val u = { ...t, last: t.last.set(m, own), own: t.own.set(c, own), no: t.no.set(c, n),
              listNo: if (t.mode == "mixedNumbers") n else t.listNo }
    if (t.closed.get(m) or not(t.listOpen)) done({ ...u, shares: t.shares - 1 }, c)
    else goto({ ...u, list: t.list.append({ m: m, n: n, own: own }) }, c, "handT")
  }
  // It looks at the close and at the end again, in two steps. If one has begun, it takes its own number back itself. If the
  // number is gone, it hands the box over all the same: the run may be in the list and need the ticket.
  pure def submits(t: State, c: int): State = {
    val m = t.at.get(c)
    val p = t.pc.get(c)
    if (p == "won") (if (t.ending) enlisted(t, c) else kept(t, c))
    else if (p == "outside" or p == "moving") enlisted(t, c)
    else if (p == "stored") goto(t, c, if (t.closed.get(m)) "retake" else "lookEnd")
    else if (p == "lookEnd") goto(t, c, if (t.ending) "retake" else "hand")
    else if (t.waiting.get(m) == t.no.get(c)) goto({ ...t, waiting: t.waiting.set(m, 0) }, c, "moving")
    else if (t.mode == "closedLeavesNoBox" and t.closed.get(m)) done(t, c)
    else goto(t, c, "hand")
  }

  pure def owes(t: State): bool = t.parked > 0 and t.list != List()
  // The executor takes the box or the ticket. The submitter then hands over the tickets the slot owes.
  pure def accepted(t: State, c: int): State = {
    val box = t.pc.get(c) == "hand"
    val u = if (box) { ...t, boxes: t.boxes.union(Set((t.at.get(c), t.no.get(c)))) } else { ...t, tickets: t.tickets + 1 }
    if (owes(t) and not(box and t.mode == "directSkipsParked")) goto({ ...u, passedOver: true }, c, "unparks")
    else done({ ...u, passedOver: t.passedOver or owes(t) }, c)
  }
  pure def unparked(t: State): State = { ...t, passedOver: false, parked: t.parked - 1, tickets: t.tickets + 1 }
  pure def counted(t: State): State = { ...t, refusals: if (t.alive) t.refusals + 1 else t.refusals }
  pure def refusedBy(t: State, c: int): State = goto(counted(t), c, if (t.pc.get(c) == "hand") "refused" else "refusedT")
  // Refused twice: the submitter takes back its own number and sets the mailbox idle, else it looks in the list.
  pure def takesBack(t: State, c: int): State = {
    val m = t.at.get(c)
    val own = t.mode == "boxOwnsRun" or t.waiting.get(m) == t.no.get(c)
    if (t.mode == "refusedLeaves") done(t, c)
    else if (own or (t.mode == "refusalByMailbox" and t.waiting.get(m) != 0)) done({
      ...t, sched: if (t.mode == "refusedStaysScheduled") t.sched else t.sched.set(m, false), shares: t.shares - 1,
      waiting: if (t.mode == "refusedKeepsNumber") t.waiting else t.waiting.set(m, 0),
      refusedIdle: t.refusedIdle.set(m, own), tookNewer: t.tookNewer or not(own),
    }, c)
    else goto(t, c, "refusedT")
  }
  // Its run in the list, unless the end drives the list by hand. Else the slot keeps the ticket.
  pure def takesBackListed(t: State, c: int): State = {
    val m = t.at.get(c)
    val mine = t.list.select(r => m != "g" and r.m == m and r.n == t.no.get(c))
    if (t.byHand or mine == List()) done({ ...t, parked: t.parked + 1 }, c)
    else done({
      ...t, list: t.list.select(r => not(r.m == m and r.n == t.no.get(c))), sched: t.sched.set(m, false),
      shares: t.shares - 1, refusedIdle: t.refusedIdle.set(m, mine.head().own == t.own.get(c)),
      tookNewer: t.tookNewer or mine.head().own != t.own.get(c),
    }, c)
  }

  // --- a worker ---
  pure def taken(t: State, w: int, r: Ref): State = goto({
    ...t, boxes: t.boxes.exclude(Set(r)), at: t.at.set(w, r._1), no: t.no.set(w, r._2), own: t.own.set(w, r._2),
  }, w, "holds")
  // The run frame comes before the run. A closed system lets nobody in: a box has no number left then, and a caller that
  // drives the end has taken its entry before, as `run_end_until_idle` does.
  pure def enters(t: State, c: int): State = {
    val p = t.pc.get(c)
    if (t.routes) goto({ ...t, frame: t.frame.union(Set(c)) }, c,
      if (p == "holds") "entered" else if (p == "holdsT") "ticket" else "running")
    else if (Set("holds", "holdsT").contains(p)) done(t, c)
    else done({ ...t, shares: t.shares - 1 }, c)
  }
  pure def claims(t: State, w: int): State = {
    val m = t.at.get(w)
    val mine = t.waiting.get(m) == t.no.get(w)
    val u = if (mine) { ...t, waiting: t.waiting.set(m, 0) } else t
    if (mine or t.mode == "boxOwnsRun" or t.mode == "loserRuns") goto(u, w, "running")
    else if (t.mode == "loserLeaves") done(t, w)
    else goto(t, w, "ticket")
  }
  // The first entry of the list, for a ticket in its frame or for a caller that drives the end by hand.
  pure def pops(t: State, c: int): State = {
    val r = t.list.head()
    goto({ ...t, list: t.list.tail(), at: t.at.set(c, r.m), no: t.no.set(c, r.n), own: t.own.set(c, r.own) }, c,
      if (t.frame.contains(c)) "running" else "popped")
  }
  // One run: a message, then the bit goes down, then a look for a message that came in between. The run gives its
  // reservation back inside the frame, and work of no mailbox gives it back after the frame.
  pure def runs(t: State, c: int): State = {
    val m = t.at.get(c)
    val p = t.pc.get(c)
    if (p == "running" and m == "g") goto(t, c, "leavesG")
    else if (p == "running" and not(t.closed.get(m))) goto({ ...t, msgs: t.msgs.setBy(m, x => if (x > 0) x - 1 else 0) }, c, "ran")
    else if (p == "ran") goto({ ...t, sched: t.sched.set(m, false) }, c, "idled")
    else if (p == "idled" and t.msgs.get(m) > 0 and not(t.sched.get(m)) and not(t.closed.get(m)) and t.mode != "noLookAgain")
      goto({ ...t, sched: t.sched.set(m, true) }, c, "won")
    else done({ ...t, shares: t.shares - 1 }, c)
  }

  // --- the end ---
  // The waiting run of `m` moves into the list with its number. A closed mailbox gives up its reservation instead.
  pure def moveRun(t: State, m: str): State = {
    val n = t.waiting.get(m)
    val shown = if (t.mode == "mixedNumbers") t.listNo + 1 else n
    val u = { ...t, waiting: t.waiting.set(m, 0) }
    if (n == 0 or not(t.table.contains(m))) t
    else if (t.closed.get(m) and t.mode != "gatherIgnoresClose") { ...u, shares: t.shares - 1 }
    else { ...u, list: t.list.append({ m: m, n: shown, own: n }), listNo: if (t.mode == "mixedNumbers") shown else t.listNo }
  }
  // A decision takes the system for idle when it sees no run frame and no reservation. So it also sees a submitter that is
  // still at work, and a caller that has taken an entry of the list and not entered its frame yet (`reserved_end_waits.qnt`).
  pure def takesForIdle(t: State): bool =
    t.frame == Set() and (if (t.mode == "decidesByList") t.list == List() else t.shares == 0)
  pure def decided(t: State): State = { ...t, missed: t.missed or (takesForIdle(t) and live(t) != 0) }
  // The first decision moves every waiting run, under the lock of the tables. Whoever does not need that lock can act
  // between the moves.
  pure def decides(t: State, c: int): State = {
    val moved = moveRun(moveRun({ ...t, list: List() }, "a"), "b")
    if (t.gathered) decided(t)
    else if (t.mode == "gatherSplit")
      goto({ ...t, waiting: moved.waiting, shares: moved.shares, bag: moved.list, gathered: true }, c, "pushes")
    else goto(moveRun(t, "a"), c, "gathers")
  }
  // The close of the system raises the flag and moves the runs in the section that lets nobody in any more.
  pure def shutBy(t: State, c: int): State =
    if (t.mode == "closeSkipsMove") goto({ ...t, routes: false, ending: true }, c, "stopsA")
    else goto({ ...(if (t.gathered) t else moveRun(t, "a")), ending: t.ending or t.mode != "silentClose" }, c, "closes")
  // The stop closes the mailboxes of the table one by one, each with the flag first and the number second, then the list.
  pure def stops(t: State, c: int, m: str): State = {
    val first = t.pc.get(c) == (if (m == "a") "stopsA" else "stopsB")
    val u = if (not(t.table.contains(m)) or t.left.contains(m)) t
      else if (first) { ...t, closed: t.closed.set(m, true), msgs: t.msgs.set(m, 0) }
      else if (t.waiting.get(m) != 0) { ...t, waiting: t.waiting.set(m, 0), shares: t.shares - 1 }
      else t
    goto(u, c, if (m == "a") (if (first) "takesA" else "stopsB") else (if (first) "takesB" else "stopsList"))
  }
  pure def ends(t: State, c: int): State = {
    val p = t.pc.get(c)
    val open = t.bag.select(r => not(t.closed.get(r.m)))
    if (p == "gathers") goto({ ...moveRun(t, "b"), gathered: true }, c, "decides")
    else if (p == "decides") done(decided(t), c)
    else if (p == "pushes") done({ ...t, list: t.list.concat(open), bag: List(), shares: t.shares - (length(t.bag) - length(open)) }, c)
    else if (p == "closes") goto({ ...(if (t.gathered) t else moveRun(t, "b")), gathered: true, routes: false }, c, "stopsA")
    else if (p == "stopsA" or p == "takesA") stops(t, c, "a")
    else if (p == "stopsB" or p == "takesB") stops(t, c, "b")
    else done({ ...t, shares: t.shares - length(t.list), list: List(), listOpen: false, alive: false }, c)
  }
  // A close from outside a run: the flag, then the number, then the entries of the list.
  pure def closing(t: State, c: int, m: str): State =
    goto({ ...t, closed: t.closed.set(m, true), msgs: t.msgs.set(m, 0), at: t.at.set(c, m) }, c, "closing")
  pure def closesOne(t: State, c: int): State = {
    val m = t.at.get(c)
    val others = t.list.select(r => r.m != m)
    if (t.pc.get(c) == "closing2") done({ ...t, list: others, shares: t.shares - (length(t.list) - length(others)) }, c)
    else if (t.waiting.get(m) == 0 or t.mode == "closeKeepsNumber") goto(t, c, "closing2")
    else goto({ ...t, waiting: t.waiting.set(m, 0), shares: if (t.mode == "closeKeepsShare") t.shares else t.shares - 1 }, c, "closing2")
  }

  // --- the steps ---
  // What a context in the middle of something does next.
  pure def onward(t: State, c: int): State = {
    val p = t.pc.get(c)
    if (Set("won", "outside", "stored", "lookEnd", "retake", "moving").contains(p)) submits(t, c)
    else if (p == "refused") takesBack(t, c)
    else if (p == "refusedT") takesBackListed(t, c)
    else if (p == "unparks") done({ ...t, passedOver: false }, c)
    else if (Set("holds", "holdsT", "popped").contains(p)) enters(t, c)
    else if (p == "entered") claims(t, c)
    else if (p == "ticket") (if (t.list == List()) done(t, c) else pops(t, c))
    else if (Set("running", "ran", "idled").contains(p)) runs(t, c)
    else if (p == "leaves") goto({ ...t, frame: t.frame.exclude(Set(c)) }, c, "idle")
    else if (p == "leavesG") goto({ ...t, frame: t.frame.exclude(Set(c)) }, c, "frees")
    else if (p == "frees") done({ ...t, shares: t.shares - 1 }, c)
    else if (p == "closing" or p == "closing2") closesOne(t, c)
    else ends(t, c)
  }
  // Nobody is inside a section of the tables that takes more than one step here.
  val innerFree = among(s, Set("gathers", "decides", "pushes", "closes")) == Set()
  action goes(c: int): bool = {
    val p = s.pc.get(c)
    all {
      not(Set("idle", "hand", "handT").contains(p)), p != "unparks" or not(owes(s)),
      innerFree or not(Set("holds", "holdsT", "popped", "leaves", "leavesG").contains(p)),
      s' = onward(s, c),
    }
  }

  def free(c: int, those: Set[int]): bool = s.pc.get(c) == "idle" and those.forall(d => d >= c or s.pc.get(d) != "idle")
  // Whoever leaves a run frame looks after the end, so a worker does it too.
  def settles(c: int): bool = free(c, if (CALLERS.contains(c)) CALLERS else WORKERS) and innerFree
  def mayRefuse: bool = s.refusals < s.scope.refusals or not(s.alive)

  action send(c: int, m: str): bool = all {
    free(c, CALLERS), s.sends < s.scope.sends, not(s.closed.get(m)), s' = sent(s, c, m),
  }
  action sendG(c: int): bool = all {
    s.scope.guardian, free(c, CALLERS), s.sends < s.scope.sends, s.listOpen, s' = sentG(s, c),
  }
  // The flag went up after the winner of the bit had looked at it.
  action keepsLate(c: int): bool = all { s.pc.get(c) == "won", s.ending, s' = kept(s, c) }
  action accept(c: int): bool = all { Set("hand", "handT").contains(s.pc.get(c)), s.alive, s' = accepted(s, c) }
  action refuse(c: int): bool = all { Set("hand", "handT").contains(s.pc.get(c)), mayRefuse, s' = refusedBy(s, c) }
  action unpark(c: int): bool = all {
    s.pc.get(c) == "unparks", owes(s),
    any {
      all { s.alive, s' = unparked(s) },
      all { mayRefuse, s' = done({ ...counted(s), passedOver: false }, c) },
    },
  }
  action take(w: int, r: Ref): bool = all { free(w, WORKERS), s.boxes.contains(r), s' = taken(s, w, r) }
  action takeTicket(w: int): bool = all {
    free(w, WORKERS), s.tickets > 0, s' = goto({ ...s, tickets: s.tickets - 1 }, w, "holdsT"),
  }
  action stopInRun(c: int): bool = {
    val m = s.at.get(c)
    all {
      s.pc.get(c) == "running", m != "g", not(s.closed.get(m)),
      s' = done({ ...s, closed: s.closed.set(m, true), msgs: s.msgs.set(m, 0), shares: s.shares - 1 }, c),
    }
  }
  action close(c: int, m: str): bool = all {
    free(c, CALLERS), s.table.contains(m), s.routes, not(s.closed.get(m)), s' = closing(s, c, m),
  }
  action requestEnd(c: int): bool = all { free(c, CALLERS), not(s.ending), innerFree, s' = { ...s, ending: true } }
  action decide(c: int): bool = all { settles(c), s.ending, s.routes, s' = decides(s, c) }
  action driveByHand(c: int): bool = all { settles(c), s.gathered, not(s.byHand), s.routes, s' = { ...s, byHand: true } }
  action popAny(c: int): bool = all { free(c, CALLERS), s.byHand, s.routes, s.list != List(), s' = pops(s, c) }
  action shut(c: int): bool = all { s.scope.shut, settles(c), s.routes, s.frame == Set(), s' = shutBy(s, c) }
  pure val STOPPING = Set("stopsA", "takesA", "stopsB", "takesB", "stopsList")
  // The stop took the table out as a whole, so nobody closes the mailboxes it left. The next drive runs the stop again.
  action unwinds(c: int): bool = all {
    STOPPING.contains(s.pc.get(c)), s' = done({ ...s, left: s.table.filter(m => not(s.closed.get(m))) }, c),
  }
  action stopsAgain(c: int): bool = all {
    s.scope.shut, settles(c), not(s.routes), s.listOpen, among(s, STOPPING) == Set(), s' = goto(s, c, "stopsA"),
  }
  // The creator of `b` puts it into the table. A refused creation closes the mailbox.
  action commit(c: int): bool = all {
    s.scope.outside, free(c, CALLERS), not(s.table.contains("b")), not(s.closed.get("b")), innerFree,
    any { s' = closing(s, c, "b"), all { s.routes, s' = { ...s, table: MAILBOXES } } },
  }
  action dies = all { s.scope.dies, s.alive, s' = { ...s, alive: false } }
  pure def dropped(t: State, r: Ref): State =
    { ...t, boxes: t.boxes.exclude(Set(r)), shares: if (t.mode == "boxOwnsRun") t.shares - 1 else t.shares }
  action drops = all {
    not(s.alive),
    any {
      all { s.tickets > 0, s' = { ...s, tickets: s.tickets - 1 } },
      all { s.boxes != Set(), nondet r = oneOf(s.boxes) s' = dropped(s, r) },
    },
  }

  action step = any {
    nondet c = oneOf(CALLERS)
    any {
      nondet m = oneOf(MAILBOXES)
      any { send(c, m), close(c, m) },
      sendG(c), requestEnd(c), popAny(c), commit(c),
    },
    nondet c = oneOf(CTX)
    any {
      goes(c), keepsLate(c), accept(c), refuse(c), unpark(c), stopInRun(c), decide(c), driveByHand(c), shut(c), unwinds(c),
      stopsAgain(c),
    },
    nondet w = oneOf(WORKERS)
    any {
      all { s.boxes != Set(), nondet r = oneOf(s.boxes) take(w, r) },
      takeTicket(w),
    },
    dies, drops,
  }

  // --- faults that a race shows ---
  // The replay cannot stop the real code between the steps of these schedules, so they run on the model alone.
  run closedLeavesNoBoxTest =
    startWith("closedLeavesNoBox", CORE).then(send(1, "a")).then(send(2, "b")).then(requestEnd(3)).then(keepsLate(1))
      .then(decide(3)).then(goes(2)).then(accept(2)).then(close(2, "a")).then(2.reps(_ => goes(1))).then(2.reps(_ => goes(3)))
      .then(takeTicket(11)).then(2.reps(_ => goes(11)))
      .expect(not(entryHasATicket(s)))
  run refusalByMailboxTest =
    startWith("refusalByMailbox", CORE).then(send(1, "a")).then(3.reps(_ => goes(1))).then(requestEnd(2)).then(refuse(1))
      .then(decide(2)).then(2.reps(_ => goes(2))).then(driveByHand(2)).then(popAny(2)).then(3.reps(_ => goes(2)))
      .then(send(3, "a")).then(keepsLate(3)).then(goes(1))
      .expect(not(refusalTakesItsOwn(s)))
  run gatherSplitTest =
    startWith("gatherSplit", CORE).then(send(1, "a")).then(requestEnd(2)).then(keepsLate(1)).then(decide(2))
      .then(close(3, "a")).then(2.reps(_ => goes(3)))
      .expect(not(closedKeepsNothing(s)))
  run gatherIgnoresCloseTest =
    startWith("gatherIgnoresClose", CORE).then(send(1, "a")).then(close(2, "a")).then(2.reps(_ => goes(2)))
      .then(requestEnd(2)).then(keepsLate(1)).then(decide(2))
      .expect(not(closedKeepsNothing(s)))
  // A caller drives the end by hand and has taken the last entry of the list when another one decides (#2322).
  run takenBeforeItsFrameTest =
    startWith("none", CORE).then(send(1, "a")).then(requestEnd(2)).then(goes(1)).then(decide(2)).then(2.reps(_ => goes(2)))
      .then(accept(1)).then(driveByHand(1)).then(popAny(1)).then(decide(2)).then(5.reps(_ => goes(1))).then(decide(1))
      .expect(invariant and s.shares == 0)
  run decidesByListRaceTest =
    startWith("decidesByList", CORE).then(send(1, "a")).then(requestEnd(2)).then(goes(1)).then(decide(2)).then(2.reps(_ => goes(2)))
      .then(accept(1)).then(driveByHand(1)).then(popAny(1)).then(decide(2))
      .expect(not(decisionSeesEveryRun(s)))
  run storesOutsideTableTest =
    startWith("storesOutsideTable", OUTSIDE).then(send(1, "b")).then(3.reps(_ => goes(1))).then(requestEnd(2))
      .then(decide(2)).then(goes(2))
      .expect(not(endFindsEveryRun(s)))

  // The sender of the second run of `b` is refused and stops there. Meanwhile the end moves that run into the list, a spare
  // ticket runs it, and `b` goes again. The refused sender must not take the newer run for its own.
  run mixedNumbersTest =
    startWith("mixedNumbers", ALL).then(send(1, "b")).then(3.reps(_ => goes(1))).then(accept(1)).then(take(11, ("b", 1)))
      .then(6.reps(_ => goes(11))).then(send(1, "b")).then(3.reps(_ => goes(1))).then(refuse(1)).then(send(2, "b"))
      .then(send(2, "a")).then(3.reps(_ => goes(2))).then(accept(2)).then(close(2, "a")).then(2.reps(_ => goes(2)))
      .then(requestEnd(2)).then(decide(2)).then(2.reps(_ => goes(2))).then(take(11, ("a", 1))).then(7.reps(_ => goes(11)))
      .then(2.reps(_ => goes(1)))
      .expect(not(refusalTakesItsOwn(s)))
  run newerRunWhileRefusedTest =
    startWith("none", ALL).then(send(1, "b")).then(3.reps(_ => goes(1))).then(accept(1)).then(take(11, ("b", 1)))
      .then(6.reps(_ => goes(11))).then(send(1, "b")).then(3.reps(_ => goes(1))).then(refuse(1)).then(send(2, "b"))
      .then(send(2, "a")).then(3.reps(_ => goes(2))).then(accept(2)).then(close(2, "a")).then(2.reps(_ => goes(2)))
      .then(requestEnd(2)).then(decide(2)).then(2.reps(_ => goes(2))).then(take(11, ("a", 1))).then(7.reps(_ => goes(11)))
      .then(2.reps(_ => goes(1)))
      .expect(invariant and s.parked == 1 and s.list == List({ m: "b", n: 3, own: 3 }))
}

// The replay runs one call of a context up to the next place where the real one stops: in the executor's `execute`, in the
// actor's `receive`, or at the end of the call. It is apart from the model because it nests many steps.
module dispatcher_direct_run_replay {
  import dispatcher_direct_run.*

  type Step =
    | Init
    | Send({ c: int, m: str })
    | SendGuardian({ c: int })
    | Submit({ c: int })
    | Accept({ c: int })
    | Refuse({ c: int })
    | RefuseAgain({ c: int })
    | RunBox({ c: int, m: str, n: int })
    | RunTicket({ c: int })
    | Finish({ c: int })
    | StopInRun({ c: int })
    | Close({ c: int, m: str })
    | RequestEnd({ c: int })
    | Settle({ c: int })
    | Shut({ c: int })
    | Die
    | Rest

  var lastStep: Step
  // The end has begun. The real system stops its actors from here on, which the model leaves out.
  var begun: bool

  pure val REPLAYED = { ...ALL, sends: 12, refusals: 4 }
  action begin(mode: str): bool = all { startWith(mode, REPLAYED), lastStep' = Init, begun' = false }
  action replayInit = begin("none")

  pure def stopsHere(t: State, c: int): bool = {
    val p = t.pc.get(c)
    val m = t.at.get(c)
    Set("idle", "hand", "handT").contains(p) or (p == "unparks" and owes(t))
      or (p == "running" and m != "g" and not(t.closed.get(m)))
  }
  pure def through(t: State, c: int): State = range(0, 10).foldl(t, (u, _) => if (stopsHere(u, c)) u else onward(u, c))
  // A call into the system settles the end. A decision that finds the system idle begins it.
  pure def settled(t: State, c: int): State =
    if (t.pc.get(c) == "idle" and t.ending and t.routes) through(decides(t, c), c) else t
  pure def begins(t: State): bool = t.ending and t.routes and takesForIdle(t)

  // Nobody else acts while a context hands over a parked ticket, because the real one works on a count it took before.
  def may(c: int): bool = not(begun) and among(s, Set("unparks")).forall(d => d == c)
  action becomes(c: int, t: State, step: Step, settles_: bool): bool = all {
    may(c), s' = t, lastStep' = step, begun' = (settles_ and begins(t)),
  }
  action calls(c: int, t: State, step: Step): bool = becomes(c, through(t, c), step, false)
  // A ticket settles once it has left its run frame. So does whoever the executor refused twice, also when that is not
  // reported, because the mailbox of the run or the whole system has closed (#2628): the run was perhaps the last work the
  // end waited for, and nobody else has to come by.
  action callsAndSettles(c: int, t: State, step: Step): bool = {
    val u = settled(through(t, c), c)
    becomes(c, u, step, u.pc.get(c) == "idle")
  }
  action goesOn(c: int, t: State, step: Step): bool =
    if (WORKERS.contains(c)) callsAndSettles(c, t, step) else calls(c, t, step)
  // A ticket is a call into the system too, so it settles before it runs. `t` is the state after that.
  action starts(w: int, t: State, u: State, step: Step): bool =
    if (begins(t)) becomes(w, t, step, true) else callsAndSettles(w, u, step)

  action rSend(c: int, m: str): bool = all {
    free(c, CALLERS), s.sends < s.scope.sends, not(s.closed.get(m)), becomes(c, sent(s, c, m), Send({ c: c, m: m }), false),
  }
  action rSendGuardian(c: int): bool = all {
    free(c, CALLERS), s.sends < s.scope.sends, s.listOpen, becomes(c, sentG(s, c), SendGuardian({ c: c }), false),
  }
  action rSubmit(c: int): bool = all { s.pc.get(c) == "won", calls(c, onward(s, c), Submit({ c: c })) }
  action rAccept(c: int): bool = {
    val p = s.pc.get(c)
    all {
      Set("hand", "handT", "unparks").contains(p), s.alive,
      goesOn(c, if (p == "unparks") unparked(s) else accepted(s, c), Accept({ c: c })),
    }
  }
  action rRefuse(c: int): bool = all {
    Set("hand", "handT").contains(s.pc.get(c)), mayRefuse, becomes(c, refusedBy(s, c), Refuse({ c: c }), false),
  }
  // The second refusal, or both refusals of a parked ticket.
  action rRefuseAgain(c: int): bool = {
    val p = s.pc.get(c)
    val t = if (p == "unparks") done({ ...counted(s), passedOver: false }, c) else onward(s, c)
    all {
      Set("refused", "refusedT").contains(p) or (p == "unparks" and mayRefuse),
      if (s.mode == "closedLeavesTheEnd" and s.closed.get(s.at.get(c))) calls(c, t, RefuseAgain({ c: c }))
      else callsAndSettles(c, t, RefuseAgain({ c: c })),
    }
  }
  action rRunBox(w: int, r: Ref): bool = {
    val t = settled(s, w)
    all { free(w, WORKERS), s.boxes.contains(r), starts(w, t, taken(t, w, r), RunBox({ c: w, m: r._1, n: r._2 })) }
  }
  action rRunTicket(w: int): bool = {
    val t = settled(s, w)
    all { free(w, WORKERS), s.tickets > 0, starts(w, t, goto({ ...t, tickets: t.tickets - 1 }, w, "holdsT"), RunTicket({ c: w })) }
  }
  action rFinish(w: int): bool = all { s.pc.get(w) == "running", callsAndSettles(w, onward(s, w), Finish({ c: w })) }
  // The actor closes its own mailbox, as a stop does. Nothing waits there, because the run is the one that goes.
  action rStopInRun(w: int): bool = {
    val m = s.at.get(w)
    all {
      s.pc.get(w) == "running",
      callsAndSettles(w, done({ ...s, closed: s.closed.set(m, true), msgs: s.msgs.set(m, 0), shares: s.shares - 1 }, w), StopInRun({ c: w })),
    }
  }
  action rClose(c: int, m: str): bool = all {
    free(c, CALLERS), s.routes, not(s.closed.get(m)), on(s, m, Set("running")) == Set(),
    calls(c, closing(s, c, m), Close({ c: c, m: m })),
  }
  action rRequestEnd(c: int): bool = all {
    free(c, CALLERS), not(s.ending), becomes(c, { ...s, ending: true }, RequestEnd({ c: c }), false),
  }
  action rSettle(c: int): bool = all {
    free(c, CALLERS), s.ending, s.routes, becomes(c, settled(s, c), Settle({ c: c }), true),
  }
  action rShut(c: int): bool = all {
    free(c, CALLERS), s.routes, s.frame == Set(), calls(c, shutBy(s, c), Shut({ c: c })),
  }
  action rDie = all {
    s.alive,
    becomes(1, { ...s, alive: false, tickets: 0, boxes: Set(),
                 shares: if (s.mode == "boxOwnsRun") s.shares - size(s.boxes) else s.shares }, Die, false),
  }
  action rest = all { begun, s' = s, lastStep' = Rest, begun' = begun }

  // The picks are among those who can act, so that a random trace goes on.
  val starters = CALLERS.filter(c => free(c, CALLERS))
  action replayMessages = any {
    nondet c = oneOf(starters)
    nondet m = oneOf(MAILBOXES)
    any { rSend(c, m), rSendGuardian(c) },
    nondet c = oneOf(among(s, Set("won")))
    rSubmit(c),
    nondet c = oneOf(among(s, Set("hand", "handT", "unparks")))
    any { rAccept(c), rRefuse(c), rRefuseAgain(c) },
    nondet c = oneOf(among(s, Set("refused", "refusedT")))
    rRefuseAgain(c),
    nondet w = oneOf(among(s, Set("running")))
    rFinish(w),
    nondet w = oneOf(WORKERS.filter(c => free(c, WORKERS)))
    any { all { s.boxes != Set(), nondet r = oneOf(s.boxes) rRunBox(w, r) }, rRunTicket(w) },
    rest,
  }
  // What closes or ends something is rare and comes after a few messages, so that there is work to disturb.
  action replayStep = any {
    replayMessages,
    nondet c = oneOf(starters)
    rSettle(c),
    all {
      s.sends >= 4,
      nondet chance = oneOf(1.to(60))
      any {
        nondet c = oneOf(starters)
        nondet m = oneOf(MAILBOXES)
        any {
          all { chance <= 2, rClose(c, m) },
          all { chance <= 4, rRequestEnd(c) },
          all { chance == 5, rShut(c) },
        },
        all { chance == 6, rDie },
        nondet w = oneOf(among(s, Set("running")))
        all { chance <= 9, rStopInRun(w) },
      },
    },
  }

  // --- the schedules of the other faults, each on the fixed protocol first ---
  action handsOver(c: int, m: str): bool = rSend(c, m).then(rSubmit(c)).then(rAccept(c))

  action refusedTwice(mode: str): bool = begin(mode).then(rSend(1, "a")).then(rSubmit(1)).then(rRefuse(1)).then(rRefuseAgain(1))
  run refusedTwiceTest = refusedTwice("none").then(handsOver(1, "a")).expect(invariant and s.msgs.get("a") == 2)
  run refusedStaysScheduledTest = refusedTwice("refusedStaysScheduled").expect(not(oneRunPerMailbox(s)))
  run refusedKeepsNumberTest = refusedTwice("refusedKeepsNumber").expect(not(numberHasABox(s)) and not(sharesBalanced(s)))
  run refusedLeavesTest = refusedTwice("refusedLeaves").expect(not(quietMeansNothingLeft(s)))

  // The executor thinks about the box of `a`, while `a` closes and the end is asked for. Nothing else is left to do.
  action refusedLate(mode: str): bool = begin(mode).then(rSend(1, "a")).then(rSubmit(1)).then(rRefuse(1)).then(rClose(2, "a"))
    .then(rRequestEnd(2)).then(rRefuseAgain(1))
  run refusedLateTest = refusedLate("none").expect(invariant and begun)
  run closedLeavesTheEndTest = refusedLate("closedLeavesTheEnd").expect(quiet(s) and s.ending and s.list == List() and not(begun))

  action closedLate(mode: str): bool = begin(mode).then(rSend(1, "a")).then(rClose(2, "a")).then(rSubmit(1))
  run closedLateTest = closedLate("none").expect(invariant and s.pc.get(1) == "idle" and s.shares == 0)
  run noRecheckTest = closedLate("noRecheck").expect(not(closedKeepsNothing(s)))

  action closedBox(mode: str): bool = begin(mode).then(handsOver(1, "a")).then(rClose(1, "a"))
  run closedBoxTest = closedBox("none").then(rRunBox(11, ("a", 1))).expect(invariant and quiet(s) and s.shares == 0)
  run closeKeepsNumberTest = closedBox("closeKeepsNumber").expect(not(closedKeepsNothing(s)))
  run closeKeepsShareTest = closedBox("closeKeepsShare").expect(not(sharesBalanced(s)))

  // The first run of `a` has number 1. The second one moves into the list, and its box runs it there.
  action movedRun(mode: str): bool = begin(mode).then(handsOver(1, "a")).then(rRunBox(11, ("a", 1))).then(rFinish(11))
    .then(handsOver(1, "a")).then(rRequestEnd(1)).then(rSettle(1))
  run movedRunTest = movedRun("none").then(rRunBox(11, ("a", 2))).then(rFinish(11)).expect(invariant and begun)
  run loserLeavesTest = movedRun("loserLeaves").then(rRunBox(11, ("a", 2))).expect(not(entryHasATicket(s)))
  run loserRunsTest = movedRun("loserRuns").then(rRunBox(11, ("a", 2))).expect(not(oneRunPerMailbox(s)))
  run listNumbersTest = movedRun("mixedNumbers").expect(s.list == List({ m: "a", n: 1, own: 2 }))

  // The sender has won the run of `a` and has not handed it over yet when another caller asks for the end and decides.
  action wonRun(mode: str): bool = begin(mode).then(rSend(1, "a")).then(rRequestEnd(2)).then(rSettle(2))
  run wonRunTest = wonRun("none").then(rSubmit(1)).then(rAccept(1)).then(rRunTicket(11)).then(rFinish(11))
    .expect(invariant and begun)
  run decidesByListTest = wonRun("decidesByList").expect(not(decisionSeesEveryRun(s)) and begun)

  action guardianWork(mode: str): bool = begin(mode).then(rSendGuardian(1))
  run guardianWorkTest = guardianWork("none").then(rRequestEnd(2)).then(rSettle(2)).then(rAccept(1)).then(rRunTicket(11))
    .expect(invariant and begun)
  run guardianUncountedTest = guardianWork("guardianUncounted").expect(not(sharesBalanced(s)))

  action lostBox(mode: str): bool = begin(mode).then(handsOver(1, "a")).then(rDie)
  run lostBoxTest = lostBox("none").then(rRequestEnd(1)).then(rSettle(1)).expect(invariant and length(s.list) == 1)
  run boxOwnsRunTest = lostBox("boxOwnsRun").expect(not(oneRunPerMailbox(s)))

  action secondMessage(mode: str): bool = begin(mode).then(rSend(1, "a")).then(rSend(2, "a")).then(rSubmit(1)).then(rAccept(1))
    .then(rRunBox(11, ("a", 1))).then(rFinish(11))
  run secondMessageTest = secondMessage("none").then(rAccept(11)).then(rRunBox(11, ("a", 2))).then(rFinish(11))
    .expect(invariant and quiet(s) and s.shares == 0)
  run noLookAgainTest = secondMessage("noLookAgain").expect(not(noStrandedMessage(s)))

  action parkedTicket(mode: str): bool = begin(mode).then(rSendGuardian(1)).then(rRefuse(1)).then(rRefuseAgain(1)).then(handsOver(1, "a"))
  run parkedTicketTest = parkedTicket("none").then(rAccept(1)).then(rRunTicket(11)).expect(invariant and s.list == List())
  run directSkipsParkedTest = parkedTicket("directSkipsParked").expect(not(parkedIsHandedOver(s)))

  action shutWithABox(mode: str): bool = begin(mode).then(handsOver(1, "a")).then(rShut(1))
  run shutWithABoxTest = shutWithABox("none").then(rRunBox(11, ("a", 1))).expect(invariant and quiet(s) and s.shares == 0)
  run silentCloseTest = shutWithABox("silentClose").expect(not(closeIsAnnounced(s)))
  run closeSkipsMoveTest = shutWithABox("closeSkipsMove").expect(not(s.gathered))
}

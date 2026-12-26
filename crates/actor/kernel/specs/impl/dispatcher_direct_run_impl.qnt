// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// How the run of a mailbox reaches an executor directly through the mailbox's
// waiting-run slot without a shared list or end-time gather (#105, #1564, #2446).
//
// The executor gets the mailbox itself, called a box here (#2480). The box owns
// the run that waits in the mailbox. Whoever has the box runs it, or gives the
// run up together with its share of the live work when the box is dropped. A
// run has no number in the kernel. The numbers here only name the hand-overs,
// for the replay and for the rule that nobody takes the run of another one.
//
// A mailbox keeps a link to its executor from its first hand-over until it
// closes (#101). The link is "old" once the dispatcher has another executor.
// A thread that runs the mailbox takes the link out of it, which counts no
// reference, and puts it back before the mailbox becomes idle (#2480). A mailbox
// that has closed meanwhile does not take the link back, and the thread drops it.
//
// A run can leave work for the system: a timer that is due, or a ticket that its
// slot keeps because the executor refused it twice. The mailbox is idle and has its
// link again by then, so the thread keeps a reference to the link of its own until
// that work is done, also when no message is left and nothing is handed over
// again. The model has the ticket, which goes back to the executor. A due timer
// takes the same way out of the run, and has no state here.
//
// The rules count contexts by sums and not by the sizes of filtered sets. The
// solver of `quint verify` compares all pairs of elements for the size of a set.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
//   dispatch/Dispatcher.scala:146-171 : `registerForExecution` hands the
//       mailbox that won the scheduled bit to the executor, reads
//       `executorService` again and retries once on rejection, then clears the
//       bit and reports the error.
//   dispatch/Dispatcher.scala:52-66, 135-139 : the executor is made when work
//       first comes, and `shutdown` puts a new delegate in its place.
//   dispatch/Mailbox.scala:216-238, 262-272 : the scheduled bit and `run`,
//       which clears the bit at the end and re-schedules when messages remain.
//   dispatch/AbstractDispatcher.scala:279-285 : `unregister` closes the mailbox
//       of a stopping actor.
//   dispatch/AbstractDispatcher.scala:201-206 : `detach` ends the use of the
//       dispatcher, after which the mailbox knows its executor no longer.
//
// Stage 2 (#2446) simplification:
//   - Guardians have their own mailboxes, so the shared manual list carries no
//     guardian work and no end-time `gather` moves runs out of mailboxes.
//   - Only forced release (`Executor::force_release`) closes open mailboxes
//     from outside.
//
// `quint verify` proves the invariant by induction, one group of steps in each
// of three files, since the solver needs too long for all of them at once:
//   - `stepOfSender` in this file,
//   - `stepOfRefusal` in dispatcher_direct_run_refusal_impl.qnt,
//   - `stepOfRun` in dispatcher_direct_run_turn_impl.qnt.
// `stepOf` is made of the same three groups, so no step is left out.

// The states, the steps and the rules, without a variable, for all three files.
module dispatcher_direct_run_steps {
  pure val CALLERS = Set(1, 2, 3)
  pure val WORKERS = Set(11, 12)
  pure val CTX = CALLERS.union(WORKERS)
  pure val MAILBOXES = Set("a", "b")

  type Ref = (str, int)
  type Scope = { sends: int, refusals: int, shut: bool, dies: bool }
  type State = {
    mode: str,
    scope: Scope,
    sched: str -> bool,
    closed: str -> bool,
    waiting: str -> int,
    last: str -> int,
    msgs: str -> int,
    boxes: Set[Ref],
    // Mailboxes whose box the executor lost. They stay scheduled without a run,
    // as Pekko's do: only a run or a second rejection clears the bit.
    lost: str -> bool,
    // What each mailbox keeps of its executor: "none", "now" or "old". It is
    // "none" as well while a thread runs the mailbox and has its link in `asked`.
    link: str -> str,
    shares: int,
    alive: bool,
    open: bool,
    pc: int -> str,
    at: int -> str,
    no: int -> int,
    // The executor that each context hands its mailbox to, as in `link`. For a
    // thread that runs a mailbox it is the link of that mailbox itself.
    asked: int -> str,
    sends: int,
    refusals: int,
    refusedIdle: str -> bool,
    tookNewer: bool,
    // One ticket for work in the list of the system, which belongs to no mailbox:
    // "none", "parked" once the executor has refused it twice, "asked" while a
    // thread hands it over again, or "handed". Its work stays in the list, and in
    // the live work, until the system ends.
    ticket: str,
    // Whether a thread left the system after a run and the ticket stayed parked.
    leftParked: bool,
  }

  pure val CORE = { sends: 3, refusals: 2, shut: false, dies: true }
  pure val SHUT = { sends: 3, refusals: 2, shut: true, dies: true }
  pure val ALL = { sends: 10, refusals: 4, shut: true, dies: true }

  pure def unlinked: str -> str = MAILBOXES.mapBy(_ => "none")

  // The actors are new, and no mailbox has been handed over.
  pure def start(mode: str, scope: Scope): State = {
    mode: mode,
    scope: scope,
    sched: MAILBOXES.mapBy(_ => false),
    closed: MAILBOXES.mapBy(_ => false),
    waiting: MAILBOXES.mapBy(_ => 0),
    last: MAILBOXES.mapBy(_ => 0),
    msgs: MAILBOXES.mapBy(_ => 0),
    boxes: Set(),
    lost: MAILBOXES.mapBy(_ => false),
    link: unlinked,
    shares: 0,
    alive: true,
    open: true,
    pc: CTX.mapBy(_ => "idle"),
    at: CTX.mapBy(_ => "a"),
    no: CTX.mapBy(_ => 0),
    asked: CTX.mapBy(_ => "none"),
    sends: 0,
    refusals: 0,
    refusedIdle: MAILBOXES.mapBy(_ => false),
    tookNewer: false,
    ticket: "none",
    leftParked: false,
  }

  // The actors have had their first runs, so each mailbox knows its executor.
  pure def started(mode: str, scope: Scope): State = {
    ...start(mode, scope),
    link: MAILBOXES.mapBy(_ => "now"),
  }

  pure def among(t: State, pcs: Set[str]): Set[int] = CTX.filter(c => pcs.contains(t.pc.get(c)))

  pure def bit(b: bool): int = if (b) 1 else 0

  pure def isAt(t: State, c: int, m: str, p: str): bool = t.pc.get(c) == p and t.at.get(c) == m

  pure def handing(t: State, c: int, m: str): bool = isAt(t, c, m, "hand") or isAt(t, c, m, "refused")

  // How many of the five contexts are in one place. These are the members of CTX.
  pure def sumOf(one: int, two: int, three: int, eleven: int, twelve: int): int = one + two + three + eleven + twelve

  pure def handingOn(t: State, m: str): int =
    sumOf(bit(handing(t, 1, m)), bit(handing(t, 2, m)), bit(handing(t, 3, m)), bit(handing(t, 11, m)), bit(handing(t, 12, m)))

  pure def runningOn(t: State, m: str): int =
    sumOf(
      bit(isAt(t, 1, m, "running")), bit(isAt(t, 2, m, "running")), bit(isAt(t, 3, m, "running")),
      bit(isAt(t, 11, m, "running")), bit(isAt(t, 12, m, "running")),
    )

  pure def wonOn(t: State, m: str): int =
    sumOf(
      bit(isAt(t, 1, m, "won")), bit(isAt(t, 2, m, "won")), bit(isAt(t, 3, m, "won")),
      bit(isAt(t, 11, m, "won")), bit(isAt(t, 12, m, "won")),
    )

  pure def places(t: State, m: str): int =
    wonOn(t, m) + runningOn(t, m) + bit(t.waiting.get(m) != 0)

  // A mailbox is scheduled exactly while it has a run or the executor lost it.
  pure def oneRunPerMailbox(t: State): bool = MAILBOXES.forall(m =>
    t.closed.get(m) or places(t, m) + bit(t.lost.get(m)) == bit(t.sched.get(m))
  )

  pure def oneRunner(t: State): bool = MAILBOXES.forall(m => runningOn(t, m) <= 1)

  // The work in the list that the ticket is for.
  pure def listed(t: State): int = bit(t.ticket != "none")

  // Every context is at "a" or "b", so the places of both and the list are all
  // live work.
  pure def live(t: State): int = places(t, "a") + places(t, "b") + listed(t)

  pure def sharesBalanced(t: State): bool = t.shares == live(t)

  pure def numberHasABox(t: State): bool = MAILBOXES.forall(m =>
    t.waiting.get(m) == 0
      or t.boxes.contains((m, t.waiting.get(m)))
      or CTX.exists(c => handing(t, c, m) and t.no.get(c) == t.waiting.get(m))
  )

  // Two boxes of one mailbox would compete for its only waiting run. A box has
  // the last number of its mailbox, so a mailbox has one box at most, and nobody
  // hands the mailbox over while the executor has it. This says more than that
  // the boxes and the hand-overs of a mailbox are one at most.
  pure def oneBoxPerMailbox(t: State): bool = and {
    t.boxes.forall(r => r._2 == t.last.get(r._1) and CTX.forall(c => not(handing(t, c, r._1)))),
    MAILBOXES.forall(m => handingOn(t, m) <= 1),
  }

  pure def refusalTakesItsOwn(t: State): bool = not(t.tookNewer)

  pure def noStrandedMessage(t: State): bool = MAILBOXES.forall(m =>
    t.msgs.get(m) == 0 or t.sched.get(m) or t.closed.get(m) or t.refusedIdle.get(m)
  )

  // Neither a run nor a link, which would keep the executor and the system.
  pure def closedKeepsNothing(t: State): bool = MAILBOXES.forall(m =>
    not(t.closed.get(m)) or (t.waiting.get(m) == 0 and t.link.get(m) == "none")
  )

  // Whoever reserves an idle mailbox hands it over through its link. So one that
  // has been handed over before gets the link back before it becomes idle (#2480).
  pure def idleMailboxHasItsLink(t: State): bool = MAILBOXES.forall(m =>
    t.closed.get(m) or t.sched.get(m) or t.last.get(m) == 0 or t.link.get(m) != "none"
  )

  // After a run the thread uses the system for the parked ticket through a
  // reference to the link of its own, for the mailbox may lose its link (#2480).
  pure def followUpHasALink(t: State): bool = CTX.forall(c =>
    t.pc.get(c) == "follow" implies t.asked.get(c) != "none"
  )

  pure def parkedTicketIsFollowed(t: State): bool = not(t.leftParked)

  pure def closeIsAnnounced(t: State): bool =
    t.open or MAILBOXES.forall(m => t.closed.get(m))

  pure def quiet(t: State): bool = CTX.forall(c => t.pc.get(c) == "idle")

  pure def quietMeansNothingLeft(t: State): bool =
    not(quiet(t) and t.open and t.boxes == Set())
      or (t.shares == listed(t) and MAILBOXES.forall(m => t.waiting.get(m) == 0))

  pure def goto(t: State, c: int, p: str): State = { ...t, pc: t.pc.set(c, p) }
  pure def done(t: State, c: int): State = {
    ...t,
    pc: t.pc.set(c, "idle"), at: t.at.set(c, "a"), no: t.no.set(c, 0), asked: t.asked.set(c, "none"),
  }

  // The thread of an executor has done with its mailbox. It hands a parked ticket
  // over again, for which it keeps its link. A sender does not look for one. The
  // mode "noFollowUp" leaves at once, and "followUpWithoutLink" goes on without a
  // reference of its own.
  pure def leftMailbox(t: State, c: int): State =
    if (t.ticket != "parked" or not(c.in(WORKERS))) done(t, c)
    else if (t.mode == "noFollowUp") done({ ...t, leftParked: true }, c)
    else goto({
      ...t,
      ticket: "asked",
      no: t.no.set(c, 0),
      asked: if (t.mode == "followUpWithoutLink") t.asked.set(c, "none") else t.asked,
    }, c, "follow")

  // Work comes into the list, and the executor refuses its ticket twice.
  pure def parkedTicket(t: State): State = { ...t, ticket: "parked", shares: t.shares + 1 }

  // The executor takes the ticket. A dead one refuses it, and its slot keeps it
  // again. The end of the system has taken the work away.
  pure def followedUp(t: State, w: int): State = {
    val after = if (t.alive) "handed" else "parked"
    done({ ...t, ticket: if (t.ticket == "asked") after else t.ticket }, w)
  }

  pure def sent(t: State, c: int, m: str): State = {
    val u = { ...t, msgs: t.msgs.setBy(m, x => x + 1), sends: t.sends + 1, refusedIdle: t.refusedIdle.set(m, false) }
    if (t.sched.get(m)) u
    else goto({ ...u, sched: t.sched.set(m, true), shares: t.shares + 1, at: t.at.set(c, m) }, c, "won")
  }

  pure def submitted(t: State, c: int): State = {
    val m = t.at.get(c)
    if (t.closed.get(m) and t.mode != "noRecheck") done({ ...t, shares: t.shares - 1 }, c)
    else {
      val n = t.last.get(m) + 1
      val asks = if (t.link.get(m) == "none") "now" else t.link.get(m)
      goto({
        ...t,
        last: t.last.set(m, n),
        no: t.no.set(c, n),
        waiting: t.waiting.set(m, n),
        link: if (t.closed.get(m)) t.link else t.link.set(m, asks),
        asked: t.asked.set(c, asks),
      }, c, "hand")
    }
  }

  // An executor that lives and has not been replaced takes the mailbox, at the
  // first or at the second time of asking. The end of the system leaves no
  // executor to ask again.
  pure def mayAccept(t: State, c: int): bool = and {
    t.alive,
    t.asked.get(c) == "now",
    t.pc.get(c) == "hand" or (t.pc.get(c) == "refused" and t.open),
  }

  pure def accepted(t: State, c: int): State =
    leftMailbox({ ...t, boxes: t.boxes.union(Set((t.at.get(c), t.no.get(c)))) }, c)

  // An executor that lives chooses to refuse. A dead or a replaced one must.
  pure def refusalCounted(t: State, c: int): int =
    if (t.alive and t.asked.get(c) != "old") t.refusals + 1 else t.refusals

  // The sender gives up the run that waits, and its mailbox becomes idle.
  pure def refusedForGood(t: State, c: int): State = {
    val m = t.at.get(c)
    leftMailbox({ ...t, sched: t.sched.set(m, false), shares: t.shares - 1, waiting: t.waiting.set(m, 0) }, c)
  }

  // The mailbox gets the executor that its dispatcher has now, and the sender
  // asks that one. The mode "staleGivesUp" does not ask again.
  pure def refusedOnce(t: State, c: int): State = {
    val m = t.at.get(c)
    val u = { ...t, refusals: refusalCounted(t, c) }
    if (u.mode == "staleGivesUp") refusedForGood(u, c)
    else goto({
      ...u,
      link: if (u.closed.get(m)) u.link else u.link.set(m, "now"),
      asked: u.asked.set(c, "now"),
    }, c, "refused")
  }

  // The refused box gives up the run that waits. It knows no number, so
  // `tookNewer` records whether that was the run of another hand-over. Without
  // a run there, a close has taken it.
  pure def refusedTwice(t: State, c: int): State = {
    val m = t.at.get(c)
    val u = { ...t, refusals: refusalCounted(t, c) }
    val given = refusedForGood(u, c)
    if (u.mode == "refusedLeaves" or u.waiting.get(m) == 0) leftMailbox(u, c)
    else {
      ...given,
      sched: if (u.mode == "refusedStaysScheduled") u.sched else given.sched,
      waiting: if (u.mode == "refusedKeepsNumber") u.waiting else given.waiting,
      refusedIdle: u.refusedIdle.set(m, true),
      tookNewer: u.tookNewer or u.waiting.get(m) != u.no.get(c),
    }
  }

  // The link moves from the mailbox to the thread, which needs it for the run and
  // for the next hand-over.
  pure def ranBox(t: State, w: int, r: Ref): State = {
    val m = r._1
    val u = { ...t, boxes: t.boxes.exclude(Set(r)) }
    val n = u.waiting.get(m)
    if (not(u.open) or u.mode == "boxRunsNothing" or n == 0) u
    else goto({
      ...u,
      waiting: u.waiting.set(m, 0),
      at: u.at.set(w, m),
      no: u.no.set(w, n),
      asked: u.asked.set(w, u.link.get(m)),
      link: u.link.set(m, "none"),
    }, w, "running")
  }

  // The thread puts the link back before it clears the bit. In the mode
  // "idleBeforeLinkBack" it clears the bit first, and the mailbox is as a sender
  // then finds it: idle, and without its link.
  //
  // When messages are left, the thread hands the mailbox over again to the
  // executor that it came from.
  pure def finished(t: State, w: int): State = {
    val m = t.at.get(w)
    val left = if (t.msgs.get(m) > 0) t.msgs.get(m) - 1 else 0
    val back = if (t.closed.get(m) or t.mode == "idleBeforeLinkBack") t.link else t.link.set(m, t.asked.get(w))
    val u = { ...t, msgs: t.msgs.set(m, left), link: back }
    if (left > 0 and not(u.closed.get(m)) and u.open and u.mode != "noLookAgain") {
      val n = u.last.get(m) + 1
      goto({ ...u, last: u.last.set(m, n), waiting: u.waiting.set(m, n), no: u.no.set(w, n) }, w, "hand")
    } else {
      leftMailbox({ ...u, sched: u.sched.set(m, false), shares: u.shares - 1 }, w)
    }
  }

  // The mailbox closes in its own run and has no link to give up. The thread drops
  // the one that it has when the run is over.
  pure def stoppedInRun(t: State, w: int): State = {
    val m = t.at.get(w)
    leftMailbox({ ...t, closed: t.closed.set(m, true), msgs: t.msgs.set(m, 0), shares: t.shares - 1 }, w)
  }

  pure def closedMailbox(t: State, m: str): State = {
    val had = t.waiting.get(m) != 0
    {
      ...t,
      closed: t.closed.set(m, true),
      msgs: t.msgs.set(m, 0),
      waiting: if (t.mode == "closeKeepsNumber") t.waiting else t.waiting.set(m, 0),
      link: if (t.mode == "closeKeepsLink") t.link else t.link.set(m, "none"),
      shares: if (had and t.mode != "closeKeepsShare") t.shares - 1 else t.shares,
    }
  }

  // The forced end also closes a mailbox that a thread runs. That thread keeps the
  // message that it handles and the link that it has taken until its run is over.
  // The list closes with its work.
  pure def shutSystem(t: State): State = {
    val dropped = bit(t.waiting.get("a") != 0) + bit(t.waiting.get("b") != 0)
    {
      ...t,
      open: t.mode == "silentClose",
      closed: MAILBOXES.mapBy(_ => true),
      msgs: MAILBOXES.mapBy(m => runningOn(t, m)),
      waiting: MAILBOXES.mapBy(_ => 0),
      link: unlinked,
      shares: t.shares - dropped - listed(t),
      ticket: "none",
    }
  }

  // Whether the run that waits in `m` belongs to a box of the executor.
  pure def boxHasRun(t: State, m: str): bool =
    t.waiting.get(m) != 0 and t.boxes.exists(r => r._1 == m)

  // The executor dies with its boxes. Each box gives its run and its share of
  // the live work up as it is dropped, so the end of the system waits for
  // neither. The mode "lostBoxKeepsRun" leaves both behind.
  pure def died(t: State): State = {
    val gone = if (t.mode == "lostBoxKeepsRun") Set() else MAILBOXES.filter(m => boxHasRun(t, m))
    {
      ...t,
      alive: false,
      boxes: Set(),
      waiting: MAILBOXES.mapBy(m => if (m.in(gone)) 0 else t.waiting.get(m)),
      lost: MAILBOXES.mapBy(m => m.in(gone) or t.lost.get(m)),
      shares: t.shares - bit("a".in(gone)) - bit("b".in(gone)),
    }
  }

  // The dispatcher shuts its executor down and makes another one for the next
  // caller. The old one still runs the boxes that it took, and refuses the rest.
  pure def replaced(t: State): State = {
    ...t,
    link: MAILBOXES.mapBy(m => if (t.link.get(m) == "now") "old" else t.link.get(m)),
    asked: CTX.mapBy(c => if (t.asked.get(c) == "now") "old" else t.asked.get(c)),
  }

  pure def free(t: State, c: int, group: Set[int]): bool =
    t.pc.get(c) == "idle" and group.forall(d => t.pc.get(d) == "idle" implies c <= d)

  pure def mayRefuse(t: State, c: int): bool =
    t.refusals < t.scope.refusals or not(t.alive) or t.asked.get(c) == "old"

  // The steps from the state `t`. `go` moves the variables of a file to the next
  // state. This group sends and hands over, and ends the system.
  action stepOfSender(t: State, go: State => bool): bool = any {
    all {
      t.sends < t.scope.sends,
      nondet c = oneOf(CALLERS)
      nondet m = oneOf(MAILBOXES)
      all { free(t, c, CALLERS), not(t.closed.get(m)), go(sent(t, c, m)) },
    },
    nondet c = oneOf(CALLERS)
    all { t.pc.get(c) == "won", go(submitted(t, c)) },
    nondet c = oneOf(CTX)
    all { mayAccept(t, c), go(accepted(t, c)) },
    nondet c = oneOf(CALLERS)
    all { t.scope.shut, free(t, c, CALLERS), t.open, go(shutSystem(t)) },
    all { t.scope.dies, t.alive, go(died(t)) },
    all { t.open, t.ticket == "none", go(parkedTicket(t)) },
  }

  // A hand-over that the executor refuses, and what can come between: the close
  // of a mailbox, and another executor of the dispatcher.
  action stepOfRefusal(t: State, go: State => bool): bool = any {
    nondet c = oneOf(CTX)
    all { t.pc.get(c) == "hand", mayRefuse(t, c), go(refusedOnce(t, c)) },
    nondet c = oneOf(CTX)
    all { t.pc.get(c) == "refused", go(refusedTwice(t, c)) },
    all { t.alive, t.open, go(replaced(t)) },
    nondet c = oneOf(CALLERS)
    nondet m = oneOf(MAILBOXES)
    all { free(t, c, CALLERS), t.open, not(t.closed.get(m)), CTX.forall(d => not(isAt(t, d, m, "running"))), go(closedMailbox(t, m)) },
  }

  // A thread of the executor runs a box to the end of the run, and does what the
  // run leaves for the system.
  action stepOfRun(t: State, go: State => bool): bool = any {
    all {
      t.boxes != Set(),
      nondet w = oneOf(WORKERS)
      nondet r = oneOf(t.boxes)
      all { free(t, w, WORKERS), go(ranBox(t, w, r)) },
    },
    nondet w = oneOf(WORKERS)
    all { t.pc.get(w) == "running", go(finished(t, w)) },
    nondet w = oneOf(WORKERS)
    all { t.pc.get(w) == "running", go(stoppedInRun(t, w)) },
    nondet w = oneOf(WORKERS)
    all { t.pc.get(w) == "follow", go(followedUp(t, w)) },
  }

  action stepOf(t: State, go: State => bool): bool = any {
    stepOfSender(t, go),
    stepOfRefusal(t, go),
    stepOfRun(t, go),
  }

  // The first state of the model.
  action startOf(go: State => bool): bool = {
    nondet scope = oneOf(Set(CORE, SHUT, ALL))
    nondet isStarted = Bool.oneOf()
    go(if (isStarted) started("none", scope) else start("none", scope))
  }

  pure def rulesKept(t: State): bool = and {
    oneRunPerMailbox(t),
    oneRunner(t),
    sharesBalanced(t),
    numberHasABox(t),
    oneBoxPerMailbox(t),
    refusalTakesItsOwn(t),
    noStrandedMessage(t),
    closedKeepsNothing(t),
    idleMailboxHasItsLink(t),
    followUpHasALink(t),
    parkedTicketIsFollowed(t),
    closeIsAnnounced(t),
    quietMeansNothingLeft(t),
  }


  // What the proof by induction needs besides `invariant`. All of it holds in
  // the mode "none", which is the only one that `startOf` starts.
  pure val PLACES = Set("idle", "won", "hand", "refused", "running", "follow")
  pure val LINKS = Set("none", "now", "old")
  pure val TICKETS = Set("none", "parked", "asked", "handed")

  pure def inRange(t: State): bool = and {
    t.mode == "none",
    t.ticket.in(TICKETS),
    CTX.forall(c => t.pc.get(c).in(PLACES) and t.at.get(c).in(MAILBOXES) and t.asked.get(c).in(LINKS)),
    t.boxes.forall(r => r._1.in(MAILBOXES)),
    MAILBOXES.forall(m => t.link.get(m).in(LINKS) and t.last.get(m) >= 0),
  }

  // The run that waits, and the run that a context hands over, have the last
  // number of their mailbox. No hand-over has the number zero.
  pure def numbersAreTheLast(t: State): bool = MAILBOXES.forall(m => and {
    t.waiting.get(m) == 0 or t.waiting.get(m) == t.last.get(m),
    CTX.forall(c => handing(t, c, m) implies (t.no.get(c) == t.last.get(m) and t.no.get(c) > 0)),
  })

  // Only a closed mailbox loses its run while the executor has the mailbox, or
  // while a context hands it over.
  pure def handedRunWaits(t: State): bool = MAILBOXES.forall(m =>
    t.closed.get(m) or t.waiting.get(m) != 0
      or (t.boxes.forall(r => r._1 != m) and CTX.forall(c => not(handing(t, c, m))))
  )

  // A thread that gets a mailbox from the executor, and a sender that is refused,
  // find the link.
  pure def handedMailboxIsLinked(t: State): bool = MAILBOXES.forall(m =>
    t.closed.get(m) or t.link.get(m) != "none"
      or (t.boxes.forall(r => r._1 != m) and CTX.forall(c => not(handing(t, c, m))))
  )

  // The link of a mailbox that a thread runs is with that thread alone.
  pure def runHasTheLink(t: State): bool = CTX.forall(c =>
    t.pc.get(c) == "running" implies (t.asked.get(c) != "none" and t.link.get(t.at.get(c)) == "none")
  )

  // Whoever hands a mailbox over has the link that it asks through, which a thread
  // of the executor keeps for the parked ticket after a second refusal.
  pure def handOverHasALink(t: State): bool = CTX.forall(c =>
    (t.pc.get(c) == "hand" or t.pc.get(c) == "refused") implies t.asked.get(c) != "none"
  )

  pure def holdsRun(t: State, c: int): bool = t.pc.get(c) == "won" or t.pc.get(c) == "running"

  // A run is in one place, also in a closed mailbox: with a context, or waiting.
  // `places` counts the same, and the solver is slow to find it from sums.
  pure def runIsInOnePlace(t: State): bool = and {
    CTX.forall(c => CTX.forall(d =>
      (c < d and holdsRun(t, c) and holdsRun(t, d)) implies t.at.get(c) != t.at.get(d)
    )),
    CTX.forall(c => holdsRun(t, c) implies t.waiting.get(t.at.get(c)) == 0),
    CTX.forall(c => holdsRun(t, c) implies (t.sched.get(t.at.get(c)) or t.closed.get(t.at.get(c)))),
    MAILBOXES.forall(m => t.waiting.get(m) != 0 implies t.sched.get(m)),
  }

  // An idle context keeps nothing of what it did before.
  pure def idleKeepsNothing(t: State): bool =
    CTX.forall(c => t.pc.get(c) == "idle" implies (
      t.at.get(c) == "a" and t.no.get(c) == 0 and t.asked.get(c) == "none"
    ))

  pure def helpersKept(t: State): bool = and {
    inRange(t),
    runIsInOnePlace(t),
    idleKeepsNothing(t),
    numbersAreTheLast(t),
    handedRunWaits(t),
    handedMailboxIsLinked(t),
    runHasTheLink(t),
    handOverHasALink(t),
  }

  // Any state that keeps the rules, as the start of a step. The rules are assumed
  // here and not in the step, where the solver would get them for each action
  // again. The numbers have no bound. Three fields are not chosen, since the
  // rules leave them one value: `mode`, `tookNewer` and `leftParked`. They also
  // leave a mailbox no other box than the one with its last number, so a choice
  // says only whether that box exists.
  action anyStateKept(go: State => bool): bool = {
    nondet scope = Set(CORE, SHUT, ALL).oneOf()
    nondet sched = MAILBOXES.setOfMaps(Bool).oneOf()
    nondet closed = MAILBOXES.setOfMaps(Bool).oneOf()
    nondet refusedIdle = MAILBOXES.setOfMaps(Bool).oneOf()
    nondet waiting = MAILBOXES.setOfMaps(Int).oneOf()
    nondet last = MAILBOXES.setOfMaps(Int).oneOf()
    nondet msgs = MAILBOXES.setOfMaps(Int).oneOf()
    nondet boxed = MAILBOXES.setOfMaps(Bool).oneOf()
    nondet pc = CTX.setOfMaps(PLACES).oneOf()
    nondet at = CTX.setOfMaps(MAILBOXES).oneOf()
    nondet no = CTX.setOfMaps(Int).oneOf()
    nondet asked = CTX.setOfMaps(LINKS).oneOf()
    nondet link = MAILBOXES.setOfMaps(LINKS).oneOf()
    nondet lost = MAILBOXES.setOfMaps(Bool).oneOf()
    nondet shares = Int.oneOf()
    nondet sends = Int.oneOf()
    nondet refusals = Int.oneOf()
    nondet alive = Bool.oneOf()
    nondet open = Bool.oneOf()
    nondet ticket = TICKETS.oneOf()
    val chosen = {
      mode: "none", scope: scope, sched: sched, closed: closed, waiting: waiting, last: last, msgs: msgs,
      boxes: MAILBOXES.filter(m => boxed.get(m)).map(m => (m, last.get(m))),
      lost: lost, link: link,
      shares: shares, alive: alive, open: open, pc: pc, at: at, no: no, asked: asked, sends: sends, refusals: refusals,
      refusedIdle: refusedIdle, tookNewer: false,
      ticket: ticket, leftParked: false,
    }
    all { rulesKept(chosen), helpersKept(chosen), go(chosen) }
  }
}

// The state of the model beside its contract.
module dispatcher_direct_run_model {
  import dispatcher_direct_run_steps.*
  import direct_run_rules as contract from "../interface/system_termination_contract"

  var s: State
  var seen: contract::Contract

  pure def observeContract(c: contract::Contract, t: State): contract::Contract =
    contract::observe(
      c,
      oneRunPerMailbox(t) and oneRunner(t),
      sharesBalanced(t),
      closedKeepsNothing(t),
      refusalTakesItsOwn(t),
    )

  // A state that the contract observes as its first one.
  action observedAt(t: State): bool = all { s' = t, seen' = observeContract(contract::fresh, t) }

  action startWith(mode: str, scope: Scope): bool = observedAt(start(mode, scope))

  // The chosen state of the proof, which has kept the contract so far.
  action assumedAt(t: State): bool = all { s' = t, seen' = contract::fresh }

  // The name keeps the solver from working the state out once for each use.
  action applyState(t: State): bool = {
    val after = t
    all { s' = after, seen' = observeContract(seen, after) }
  }

  invariant contractKept = contract::contractHolds(seen)
  val invariant = and { contractKept, rulesKept(s) }
  val keptByEachStep = and { invariant, helpersKept(s) }
}

// The model from its first state, which `quint run` walks through.
module dispatcher_direct_run_impl {
  import dispatcher_direct_run_steps.*
  import dispatcher_direct_run_model.*

  action init = startOf(observedAt)
  action step = stepOf(s, applyState)

  // The start of the induction: every state of `startOf` keeps
  // `keptByEachStep`.
  run firstStateTest = startWith("none", CORE).expect(keptByEachStep)
    .then(startWith("none", SHUT)).expect(keptByEachStep)
    .then(startWith("none", ALL)).expect(keptByEachStep)

  // The first state of the replay keeps the rules as well.
  run startedStateTest = observedAt(started("none", ALL)).expect(keptByEachStep)

  // Why the box gives its run up before its mailbox becomes idle (#1564). A
  // sender that found the mailbox idle first would leave a newer run there, and
  // the box, which knows no number, would take it.
  run idleBeforeGivingUpViolatesContractTest = {
    val t0 = refusedOnce(submitted(sent(start("none", CORE), 1, "a"), 1), 1)
    val t1 = { ...t0, waiting: t0.waiting.set("a", 2), last: t0.last.set("a", 2) }
    observedAt(refusedTwice(t1, 1))
      .expect(not(refusalTakesItsOwn(s)) and not(contractKept))
  }
}

// The proof by induction that `quint verify` checks, here for `stepOfSender`: a
// step from any state that keeps `keptByEachStep` leads to a state that keeps
// it. With the other two files, `keptByEachStep`, and with it `invariant`, holds
// after any number of steps of `stepOf`, and `firstStateTest` shows that it holds
// at first.
module dispatcher_direct_run_induction {
  import dispatcher_direct_run_steps.*
  import dispatcher_direct_run_model.*

  // Whether the state is still the freely chosen one.
  var isAnywhere: bool

  action init = all { anyStateKept(assumedAt), isAnywhere' = true }
  action step = all { isAnywhere, isAnywhere' = false, stepOfSender(s, applyState) }

  // The contract, which the chosen state keeps as well, and after the step
  // `keptByEachStep`: `isAnywhere or keptByEachStep`, in the form that Apalache
  // splits into the parts of the invariant.
  val inductive = and {
    contractKept,
    (if (isAnywhere) Set() else Set(true)).forall(_ => keptByEachStep),
  }
}

module dispatcher_direct_run_replay {
  import dispatcher_direct_run_steps.*
  import dispatcher_direct_run_model.*

  type Step =
    | Init
    | Send({ c: int, m: str })
    | Submit({ c: int })
    | Accept({ c: int })
    | Refuse({ c: int })
    | RefuseAgain({ c: int })
    | RunBox({ c: int, m: str, n: int })
    | Finish({ c: int })
    | StopInRun({ c: int })
    | Close({ c: int, m: str })
    | Shut({ c: int })
    | Replace
    | Die
    | Park({ c: int })
    | FollowUp({ c: int })
    | Rest

  var lastStep: Step

  action begin(mode: str): bool = all {
    observedAt(started(mode, ALL)),
    lastStep' = Init,
  }

  action replayInit = begin("none")

  action takeStep(t: State, step: Step): bool = all {
    applyState(t),
    lastStep' = step,
  }

  action rSend(c: int, m: str): bool = all {
    free(s, c, CALLERS),
    s.sends < s.scope.sends,
    not(s.closed.get(m)),
    takeStep(sent(s, c, m), Send({ c: c, m: m })),
  }
  action rSubmit(c: int): bool = all {
    s.pc.get(c) == "won",
    takeStep(submitted(s, c), Submit({ c: c })),
  }
  action rAccept(c: int): bool = all {
    mayAccept(s, c),
    takeStep(accepted(s, c), Accept({ c: c })),
  }
  action rRefuse(c: int): bool = all {
    s.pc.get(c) == "hand",
    mayRefuse(s, c),
    takeStep(refusedOnce(s, c), Refuse({ c: c })),
  }
  action rRefuseAgain(c: int): bool = all {
    s.pc.get(c) == "refused",
    takeStep(refusedTwice(s, c), RefuseAgain({ c: c })),
  }
  action rRunBox(w: int, r: Ref): bool = all {
    free(s, w, WORKERS),
    s.boxes.contains(r),
    takeStep(ranBox(s, w, r), RunBox({ c: w, m: r._1, n: r._2 })),
  }
  action rFinish(w: int): bool = all {
    s.pc.get(w) == "running",
    takeStep(finished(s, w), Finish({ c: w })),
  }
  action rStopInRun(w: int): bool = all {
    s.pc.get(w) == "running",
    takeStep(stoppedInRun(s, w), StopInRun({ c: w })),
  }
  action rClose(c: int, m: str): bool = all {
    free(s, c, CALLERS),
    s.open,
    not(s.closed.get(m)),
    CTX.forall(d => not(isAt(s, d, m, "running"))),
    takeStep(closedMailbox(s, m), Close({ c: c, m: m })),
  }
  action rShut(c: int): bool = all {
    free(s, c, CALLERS),
    s.open,
    takeStep(shutSystem(s), Shut({ c: c })),
  }
  action rReplace: bool = all {
    s.alive,
    s.open,
    takeStep(replaced(s), Replace),
  }
  action rDie: bool = all {
    s.alive,
    takeStep(died(s), Die),
  }
  // The caller `c` brings the work into the list.
  action rPark(c: int): bool = all {
    free(s, c, CALLERS),
    s.open,
    s.ticket == "none",
    takeStep(parkedTicket(s), Park({ c: c })),
  }
  action rFollowUp(w: int): bool = all {
    s.pc.get(w) == "follow",
    takeStep(followedUp(s, w), FollowUp({ c: w })),
  }
  action rRest: bool = all {
    s' = s,
    seen' = seen,
    lastStep' = Rest,
  }

  val starters = CALLERS.filter(c => free(s, c, CALLERS))
  action replayMessages = any {
    all {
      starters != Set(),
      nondet c = oneOf(starters)
      nondet m = oneOf(MAILBOXES)
      rSend(c, m),
    },
    all {
      among(s, Set("won")) != Set(),
      nondet c = oneOf(among(s, Set("won")))
      rSubmit(c),
    },
    all {
      among(s, Set("hand")) != Set(),
      nondet c = oneOf(among(s, Set("hand")))
      any { rAccept(c), rRefuse(c) },
    },
    all {
      among(s, Set("refused")) != Set(),
      nondet c = oneOf(among(s, Set("refused")))
      any { rAccept(c), rRefuseAgain(c) },
    },
    all {
      among(s, Set("running")) != Set(),
      nondet w = oneOf(among(s, Set("running")))
      rFinish(w),
    },
    all {
      among(s, Set("follow")) != Set(),
      nondet w = oneOf(among(s, Set("follow")))
      rFollowUp(w),
    },
    all {
      WORKERS.filter(c => free(s, c, WORKERS)) != Set(),
      s.boxes != Set(),
      nondet w = oneOf(WORKERS.filter(c => free(s, c, WORKERS)))
      nondet r = oneOf(s.boxes)
      rRunBox(w, r),
    },
    rRest,
  }

  action replayStep = any {
    replayMessages,
    all {
      s.sends >= 3,
      nondet chance = oneOf(1.to(40))
      any {
        all {
          starters != Set(),
          nondet c = oneOf(starters)
          nondet m = oneOf(MAILBOXES)
          any {
            all { chance <= 2, rClose(c, m) },
            all { chance == 3, rShut(c) },
            all { chance >= 10, chance <= 15, rPark(c) },
          },
        },
        all { chance == 4, rDie },
        all { chance >= 7, chance <= 9, rReplace },
        all {
          among(s, Set("running")) != Set(),
          nondet w = oneOf(among(s, Set("running")))
          all { chance <= 6, rStopInRun(w) },
        },
      },
    },
  }

  action handsOver(c: int, m: str): bool = rSend(c, m).then(rSubmit(c)).then(rAccept(c))

  action refusedTwiceSeq(mode: str): bool =
    begin(mode).then(rSend(1, "a")).then(rSubmit(1)).then(rRefuse(1)).then(rRefuseAgain(1))
  run refusedTwiceTest = refusedTwiceSeq("none").then(handsOver(1, "a")).expect(invariant and s.msgs.get("a") == 2)
  run refusedStaysScheduledTest = refusedTwiceSeq("refusedStaysScheduled").expect(not(oneRunPerMailbox(s)))
  run refusedKeepsNumberTest = refusedTwiceSeq("refusedKeepsNumber").expect(not(numberHasABox(s)) and not(sharesBalanced(s)))
  run refusedLeavesTest = refusedTwiceSeq("refusedLeaves").expect(not(quietMeansNothingLeft(s)))

  action closedLateSeq(mode: str): bool =
    begin(mode).then(rSend(1, "a")).then(rClose(2, "a")).then(rSubmit(1))
  run closedLateTest = closedLateSeq("none").expect(invariant and s.pc.get(1) == "idle" and s.shares == 0)
  run noRecheckTest = closedLateSeq("noRecheck").expect(not(closedKeepsNothing(s)))

  action closedBoxSeq(mode: str): bool =
    begin(mode).then(handsOver(1, "a")).then(rClose(1, "a"))
  run closedBoxTest = closedBoxSeq("none").then(rRunBox(11, ("a", 1))).expect(invariant and quiet(s) and s.shares == 0)
  run closeKeepsNumberTest = closedBoxSeq("closeKeepsNumber").expect(not(closedKeepsNothing(s)))
  run closeKeepsLinkTest = closedBoxSeq("closeKeepsLink").expect(not(closedKeepsNothing(s)) and not(contractKept))
  run closeKeepsShareTest = closedBoxSeq("closeKeepsShare").expect(not(sharesBalanced(s)))

  // The box is the way of its run into the system, so a box that takes nothing
  // leaves the run behind.
  run boxRunsNothingTest = begin("boxRunsNothing").then(handsOver(1, "a")).then(rRunBox(11, ("a", 1)))
    .expect(not(numberHasABox(s)) and not(quietMeansNothingLeft(s)))

  action secondMessageSeq(mode: str): bool =
    begin(mode).then(rSend(1, "a")).then(rSend(2, "a")).then(rSubmit(1)).then(rAccept(1))
      .then(rRunBox(11, ("a", 1))).then(rFinish(11))
  run secondMessageTest = secondMessageSeq("none").then(rAccept(11)).then(rRunBox(11, ("a", 2))).then(rFinish(11))
    .expect(invariant and quiet(s) and s.shares == 0)
  run noLookAgainTest = secondMessageSeq("noLookAgain").expect(not(noStrandedMessage(s)))

  // The thread clears the bit before it puts the link back, so a sender in between
  // reserves a mailbox that knows no executor.
  run idleBeforeLinkBackTest = begin("idleBeforeLinkBack").then(handsOver(1, "a")).then(rRunBox(11, ("a", 1)))
    .then(rFinish(11)).expect(not(s.sched.get("a")) and not(idleMailboxHasItsLink(s)))

  // The executor is lost with a box. The box gives up its run and its share, and
  // the mailbox stays scheduled, so a later message reserves nothing.
  action lostBoxSeq(mode: str): bool =
    begin(mode).then(handsOver(1, "a")).then(rDie)
  run lostBoxTest = lostBoxSeq("none").then(rSend(1, "a"))
    .expect(invariant and quiet(s) and s.sched.get("a") and s.waiting.get("a") == 0 and s.shares == 0)
  run lostBoxKeepsRunTest = lostBoxSeq("lostBoxKeepsRun")
    .expect(not(numberHasABox(s)) and not(quietMeansNothingLeft(s)))

  // A mailbox keeps the executor of its first hand-over. Once that one has been
  // replaced it refuses, and the retry reaches the executor that is there now.
  action staleExecutorSeq(mode: str): bool =
    begin(mode).then(rReplace).then(rSend(1, "a")).then(rSubmit(1)).then(rRefuse(1))
  run staleExecutorTest = staleExecutorSeq("none").then(rAccept(1)).then(rRunBox(11, ("a", 1))).then(rFinish(11))
    .then(handsOver(1, "a"))
    .expect(invariant and quiet(s) and s.link.get("a") == "now" and s.boxes == Set(("a", 2)))
  run staleGivesUpTest = staleExecutorSeq("staleGivesUp").expect(not(noStrandedMessage(s)))

  action shutWithABoxSeq(mode: str): bool =
    begin(mode).then(handsOver(1, "a")).then(rShut(1))
  run shutWithABoxTest = shutWithABoxSeq("none").then(rRunBox(11, ("a", 1))).expect(invariant and quiet(s) and s.shares == 0)
  run silentCloseTest = shutWithABoxSeq("silentClose").expect(not(s.open) == false)

  // The forced end meets a mailbox whose link is with the thread that runs it.
  run shutInRunTest = begin("none").then(handsOver(1, "a")).then(rRunBox(11, ("a", 1))).then(rShut(1))
    .expect(invariant and s.asked.get(11) == "now" and s.shares == 1)
    .then(rFinish(11)).expect(invariant and quiet(s) and s.shares == 0)

  // The run leaves no message, so nothing hands the mailbox over again. The thread
  // still has a reference to the link, and hands the parked ticket over with it.
  action followUpSeq(mode: str): bool =
    begin(mode).then(rPark(1)).then(handsOver(1, "a")).then(rRunBox(11, ("a", 1))).then(rFinish(11))
  run followUpTest = followUpSeq("none")
    .expect(invariant and s.pc.get(11) == "follow" and s.asked.get(11) == "now" and s.link.get("a") == "now")
    .expect(not(s.sched.get("a")) and s.boxes == Set() and s.shares == 1)
    .then(rFollowUp(11)).expect(invariant and quiet(s) and s.ticket == "handed")
  run noFollowUpTest = followUpSeq("noFollowUp")
    .expect(quiet(s) and s.ticket == "parked" and not(parkedTicketIsFollowed(s)))
  run followUpWithoutLinkTest = followUpSeq("followUpWithoutLink")
    .expect(s.pc.get(11) == "follow" and not(followUpHasALink(s)))

  // The mailbox closes in the run and takes no link back.
  run followUpAfterStopTest = begin("none").then(rPark(1)).then(handsOver(1, "a")).then(rRunBox(11, ("a", 1)))
    .then(rStopInRun(11)).expect(invariant and s.pc.get(11) == "follow" and s.link.get("a") == "none")
    .then(rFollowUp(11)).expect(invariant and quiet(s) and s.ticket == "handed")

  // A dead executor refuses the ticket again, and it stays parked.
  run followUpRefusedTest = followUpSeq("none").then(rDie).then(rFollowUp(11))
    .expect(invariant and quiet(s) and s.ticket == "parked" and s.shares == 1)
}

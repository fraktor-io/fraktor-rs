// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of two threads that read the boundary of a system on a
// pool, while the system may close (#2628).
//
// What the library tells a guardian of such a system goes to the pool at once
// (#2395, `pooled_boundary_delivery.qnt`). What a caller's own transport posts
// waits at the boundary until a thread moves it into the list of work
// (`SharedTables::take_one_from_boundary`):
// 1. `beginRead`: the thread waits until nobody else has the turn
//    (`await_boundary_turn`).
// 2. `poll`: it takes the next envelope out (`ShardBoundary::poll`). When
//    there is none, it gives the turn back and is done.
// 3. `putInList`: it puts the envelope into the list
//    (`ManualExecutor::queue_envelope`) and gives the turn back. The list of a
//    system that has closed refuses the envelope.
// 4. `offer`: it offers the pool a ticket for the envelope
//    (`ManualExecutor::follow_up`, `hand_over`). When the pool refuses, it
//    tells the subscribers of the event stream, unless the system has closed.
// 5. `finish`: the subscribers have heard of the refusal, or the envelope that
//    the list has refused is dropped.
// A thread whose ticket is refused also looks after the end of the system.
// That step is in `dispatcher_direct_run.qnt` (`callsAndSettles`).
//
// A stage of the end takes the turn too, while it looks for work
// (`SharedTables::end_has_no_work`). It asks the boundary whether an envelope
// waits and takes none, so for the readers it is like a `poll` that finds
// nothing.
//
// The executor of the pool, the subscribers and the `Drop` of a message are
// code of the user. It may take any time and wait for anything, also for the
// thread that waits for the turn. A logger waits for the standard output, for
// example, which the other thread may hold. So the turn ends before step 4.
//
// When the callers drive the system themselves, everything that a guardian is
// told waits at the boundary. Instead of step 4 a thread raises the signal that
// wakes a waiting caller, which comes with the boundary and so is code of the
// user as well. The unit tests in `boundary_turn_test.rs` check that system.
//
// The broken variants:
// - `untilOffered`: the turn lasts until the pool and the subscribers have
//   answered.
// - `untilDropped`: the turn lasts until a refused envelope is dropped.
// - `reportsAfterTheEnd`: the subscribers hear of a refusal by a system that
//   has closed.
// - `old`: these three together, which is the code before #2628.
// - `noTurn`: both threads read at the same time.
// - `noTicket`: nobody offers the ticket once the turn has ended.
//
// The three Rust-specific transitions:
// - in-flight: an envelope is out of the boundary and in no list yet
//   (`carrying`), and the close may come then. The close may also come between
//   the list and the pool (`offering`).
// - an unrun `Drop`: the turn is a guard, so a `poll` that unwinds gives it
//   back. What follows the turn needs no guard for it.
// - re-entry: a boundary that drives its own system inside `poll` has the turn
//   already and does not wait for itself. The unit test
//   `a_reader_does_not_wait_for_itself` checks it, as the model's threads read
//   one envelope at a time.
//
// Pekko v2.0.0: a message to a guardian goes into the guardian's own mailbox
// (`Dispatcher.scala:80-84`), and the sender offers the mailbox to the
// executor itself without a lock (`Dispatcher.registerForExecution`,
// `Dispatcher.scala:146-172`). Matched are the retry and the report of a
// refusal there, and that no closed mailbox is offered
// (`Mailbox.canBeScheduledForExecution`, `Mailbox.scala:255-260`).
//
// Deliberate differences:
// - Pekko has neither the boundary nor the turn. Here a guardian has no
//   mailbox of its own (#2446), so an envelope for it can come through the
//   boundary of the system, and the turn keeps such envelopes in the order in
//   which they were posted.
// - Pekko has no tickets. It offers the mailbox itself. Here one pool runs the
//   work of a whole list, and a ticket is the request to run the next piece of
//   it. So the system may close while a ticket is still being offered, and the
//   offer looks for that after a refusal.
module boundary_turn {
  // The action a step took, for the replay (`mbt::actionTaken` as a sum type).
  type Step =
    | Init
    | Post
    | BeginRead({ t: int })
    | Poll({ t: int })
    | PutInList({ t: int })
    | Offer({ t: int, accepts: bool })
    | Finish({ t: int })
    | Deliver
    | End

  type System = {
    mode: str,
    // Whether the list and the pool take work. They close with the system.
    open: bool,
    // The envelopes are numbered in the order in which they were posted. Those
    // after `taken` still wait at the boundary.
    posted: int,
    taken: int,
    list: List[int],
    // The number of the last envelope that a ticket has handled.
    delivered: int,
    // The thread that has the turn, or 0.
    turn: int,
    // Where each thread is: "out", "waiting", "reading", "carrying",
    // "offering", "reporting" or "dropping".
    place1: str,
    place2: str,
    // The envelope in the hands of each thread, or 0.
    carried1: int,
    carried2: int,
    // The tickets that the pool holds, and those that it has refused and that
    // are offered to it again.
    tickets: int,
    owed: int,
    // How many refusals the subscribers were told of, and whether one of them
    // came from a system that has closed.
    reports: int,
    lateReport: bool,
  }

  var s: System
  var lastStep: Step

  pure val MAX_POSTED = 3

  pure def other(t: int): int = 3 - t

  def at(t: int, place: str): bool = (if (t == 1) s.place1 else s.place2) == place

  // Whether a thread keeps its turn although its envelope has left its hands,
  // because the list has `taken` or refused it.
  def keepsTurn(taken: bool): bool =
    s.mode == "old" or s.mode == (if (taken) "untilOffered" else "untilDropped")

  // Thread `t` comes to `place`. If it gives a turn back that the other thread
  // waits for, that thread reads.
  def comesTo(t: int, place: str, givesBack: bool): System = {
    val passes = givesBack and s.turn == t
    val wakes = passes and at(other(t), "waiting")
    {
      ...s,
      turn: if (wakes) other(t) else if (passes) 0 else s.turn,
      place1: if (t == 1) place else if (wakes) "reading" else s.place1,
      place2: if (t == 2) place else if (wakes) "reading" else s.place2,
    }
  }

  action becomes(system: System, taken: Step): bool = all {
    s' = system,
    lastStep' = taken,
  }

  action initWith(m: str): bool = all {
    s' = {
      mode: m,
      open: true,
      posted: 0,
      taken: 0,
      list: [],
      delivered: 0,
      turn: 0,
      place1: "out",
      place2: "out",
      carried1: 0,
      carried2: 0,
      tickets: 0,
      owed: 0,
      reports: 0,
      lateReport: false,
    },
    lastStep' = Init,
  }

  action init = initWith("fixed")

  // A caller's own transport posts an envelope for a guardian.
  action post = all {
    s.open,
    s.posted < MAX_POSTED,
    becomes({ ...s, posted: s.posted + 1 }, Post),
  }

  action beginRead(t: int): bool = {
    val free = s.turn == 0 or s.mode == "noTurn"
    all {
      at(t, "out"),
      becomes({
        ...comesTo(t, if (free) "reading" else "waiting", false),
        turn: if (free and s.mode != "noTurn") t else s.turn,
      }, BeginRead({ t: t })),
    }
  }

  action poll(t: int): bool = {
    val found = s.taken < s.posted
    all {
      at(t, "reading"),
      becomes({
        ...comesTo(t, if (found) "carrying" else "out", not(found)),
        taken: if (found) s.taken + 1 else s.taken,
        carried1: if (found and t == 1) s.taken + 1 else s.carried1,
        carried2: if (found and t == 2) s.taken + 1 else s.carried2,
      }, Poll({ t: t })),
    }
  }

  action putInList(t: int): bool = {
    val place = if (not(s.open)) "dropping" else if (s.mode == "noTicket") "out" else "offering"
    all {
      at(t, "carrying"),
      becomes({
        ...comesTo(t, place, not(keepsTurn(s.open))),
        list: if (s.open) s.list.append(if (t == 1) s.carried1 else s.carried2) else s.list,
        carried1: if (t == 1) 0 else s.carried1,
        carried2: if (t == 2) 0 else s.carried2,
      }, PutInList({ t: t })),
    }
  }

  // A pool that takes a ticket is offered the refused ones again. One that has
  // been shut down with its system refuses every ticket.
  action offer(t: int, accepts: bool): bool = {
    val reported = not(accepts) and (s.open or s.mode == "old" or s.mode == "reportsAfterTheEnd")
    all {
      at(t, "offering"),
      accepts implies s.open,
      becomes({
        ...comesTo(t, if (reported) "reporting" else "out", not(reported)),
        tickets: if (accepts) s.tickets + 1 + s.owed else s.tickets,
        owed: if (accepts) 0 else s.owed + 1,
        reports: if (reported) s.reports + 1 else s.reports,
        lateReport: s.lateReport or (reported and not(s.open)),
      }, Offer({ t: t, accepts: accepts })),
    }
  }

  action finish(t: int): bool = all {
    at(t, "reporting") or at(t, "dropping"),
    becomes(comesTo(t, "out", true), Finish({ t: t })),
  }

  // A thread of the pool runs a ticket, which takes the first envelope of the
  // list. Once that is delivered, the pool is offered the refused tickets again,
  // and takes them here. The tickets of a system that has closed find nothing.
  action deliver = all {
    s.open,
    s.tickets > 0,
    becomes({
      ...s,
      list: s.list.tail(),
      delivered: s.list.head(),
      tickets: s.tickets - 1 + s.owed,
      owed: 0,
    }, Deliver),
  }

  // The system closes (`SharedTables::stop_all`). What waits in the list goes to
  // dead letters, and what waits at the boundary is dropped.
  action end = all {
    s.open,
    becomes({ ...s, open: false, taken: s.posted, list: [] }, End),
  }

  // What thread `t` does next.
  action goOn(t: int): bool = any {
    beginRead(t),
    poll(t),
    putInList(t),
    nondet accepts = Set(true, false).oneOf()
    offer(t, accepts),
    finish(t),
  }

  action step = any {
    post,
    goOn(1),
    goOn(2),
    deliver,
    end,
  }

  // The step of the random traces that the replay follows. The system closes
  // seldom in them, and only when a thread is about to do something that the
  // close changes. With `step`, most of them would be over before an envelope
  // has left the boundary.
  action replayStep = {
    nondet chance = 1.to(8).oneOf()
    any {
      post,
      goOn(1),
      goOn(2),
      deliver,
      all {
        chance == 1,
        Set(1, 2).exists(t => at(t, "carrying") or at(t, "offering") or at(t, "reporting")),
        end,
      },
    }
  }

  // A thread waits only for one that reads the boundary. It never waits for
  // code of the user.
  def waitsRightly(t: int): bool = at(t, "waiting") implies and {
    s.turn == other(t),
    at(other(t), "reading") or at(other(t), "carrying"),
  }

  val waitsForAReader = waitsRightly(1) and waitsRightly(2)

  def count(holds: bool): int = if (holds) 1 else 0

  // The envelopes enter the list in the order in which they were posted, and
  // none is lost while the system is open.
  val inOrder = s.open implies and {
    s.list.indices().forall(i => s.list[i] == s.delivered + 1 + i),
    s.delivered + s.list.length() + count(s.carried1 > 0) + count(s.carried2 > 0) == s.taken,
  }

  // Every envelope of an open list has a ticket: the pool holds it, a thread is
  // offering it, or it is offered again with the next one.
  val everyEnvelopeHasATicket = s.open implies
    s.list.length() == s.tickets + s.owed + count(at(1, "offering")) + count(at(2, "offering"))

  val noReportAfterTheEnd = not(s.lateReport)

  val invariant = waitsForAReader and inOrder and everyEnvelopeHasATicket and noReportAfterTheEnd

  // The pool takes its time over the ticket of the first thread. The second one
  // reads meanwhile, and its ticket is taken first.
  run fixedASecondThreadReadsWhileThePoolIsAskedTest =
    init
      .then(post)
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(putInList(1)).expect(s.turn == 0 and at(1, "offering") and invariant)
      .then(beginRead(2)).expect(at(2, "reading") and invariant)
      .then(poll(2))
      .then(putInList(2)).expect(s.list == [1, 2] and invariant)
      .then(offer(2, true)).expect(s.tickets == 1 and invariant)
      .then(deliver).expect(s.delivered == 1 and invariant)
      .then(offer(1, true)).expect(s.tickets == 1 and invariant)
      .then(deliver).expect(s.delivered == 2 and invariant)

  // A subscriber takes its time over a refusal. The refused ticket is offered
  // again with the one of the second thread.
  run fixedASecondThreadReadsWhileARefusalIsReportedTest =
    init
      .then(post)
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(putInList(1))
      .then(offer(1, false)).expect(at(1, "reporting") and s.reports == 1 and s.owed == 1 and invariant)
      .then(beginRead(2)).expect(at(2, "reading") and invariant)
      .then(poll(2))
      .then(putInList(2))
      .then(offer(2, true)).expect(s.tickets == 2 and s.owed == 0 and invariant)
      .then(finish(1)).expect(at(1, "out") and invariant)
      .then(deliver)
      .then(deliver).expect(s.delivered == 2 and invariant)

  // The system closes while the first thread carries an envelope, which the
  // list refuses. Its `Drop` takes its time.
  run fixedASecondThreadReadsWhileAnEnvelopeIsDroppedTest =
    init
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(end).expect(at(1, "carrying") and invariant)
      .then(putInList(1)).expect(at(1, "dropping") and s.turn == 0 and invariant)
      .then(beginRead(2)).expect(at(2, "reading") and invariant)
      .then(poll(2)).expect(at(2, "out") and invariant)
      .then(finish(1)).expect(at(1, "out") and invariant)

  // The system closes before the pool answers. Nobody hears of the refusal.
  run fixedARefusalAfterTheEndIsNotReportedTest =
    init
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(putInList(1))
      .then(end).expect(at(1, "offering") and invariant)
      .then(offer(1, false)).expect(at(1, "out") and s.reports == 0 and invariant)

  // The second thread waits until the envelope of the first is in the list.
  run fixedASecondThreadWaitsForTheEnvelopeOfTheFirstTest =
    init
      .then(post)
      .then(post)
      .then(beginRead(2))
      .then(poll(2))
      .then(beginRead(1)).expect(at(1, "waiting") and invariant)
      .then(putInList(2)).expect(at(1, "reading") and s.turn == 1 and s.list == [1] and invariant)
      .then(poll(1))
      .then(putInList(1)).expect(s.list == [1, 2] and invariant)

  // A thread that finds nothing passes its turn on.
  run fixedAnEmptyBoundaryPassesTheTurnOnTest =
    init
      .then(beginRead(1))
      .then(beginRead(2)).expect(at(2, "waiting") and invariant)
      .then(poll(1)).expect(at(1, "out") and at(2, "reading") and s.turn == 2 and invariant)
      .then(poll(2)).expect(s.turn == 0 and invariant)

  // Negative control: the hang of #2628. The system closes before the pool
  // answers, the first thread tells the subscribers in its turn, and the second
  // thread waits for that turn.
  run oldReportsInItsTurnTest =
    initWith("old")
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(putInList(1)).expect(s.turn == 1)
      .then(end)
      .then(offer(1, false)).expect(at(1, "reporting") and s.turn == 1 and not(noReportAfterTheEnd))
      .then(beginRead(2)).expect(at(2, "waiting") and not(waitsForAReader))

  // Negative control: the second thread waits for the pool.
  run untilOfferedWaitsForThePoolTest =
    initWith("untilOffered")
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(putInList(1)).expect(s.turn == 1 and invariant)
      .then(beginRead(2)).expect(at(2, "waiting") and not(waitsForAReader))

  // Negative control: the second thread waits for the `Drop` of a message.
  run untilDroppedWaitsForTheDropTest =
    initWith("untilDropped")
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(end)
      .then(putInList(1)).expect(at(1, "dropping") and s.turn == 1 and invariant)
      .then(beginRead(2)).expect(at(2, "waiting") and not(waitsForAReader))

  // Negative control: the subscribers hear of a refusal that lost nothing.
  run reportsAfterTheEndTest =
    initWith("reportsAfterTheEnd")
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(putInList(1))
      .then(end)
      .then(offer(1, false)).expect(at(1, "reporting") and not(noReportAfterTheEnd))

  // Negative control: the second envelope overtakes the first.
  run noTurnOvertakesTest =
    initWith("noTurn")
      .then(post)
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(beginRead(2)).expect(at(2, "reading") and invariant)
      .then(poll(2))
      .then(putInList(2)).expect(s.list == [2] and not(inOrder))

  // Negative control: the envelope waits in the list and no ticket comes.
  run noTicketLeavesTheEnvelopeTest =
    initWith("noTicket")
      .then(post)
      .then(beginRead(1))
      .then(poll(1))
      .then(putInList(1)).expect(at(1, "out") and s.list == [1] and not(everyEnvelopeHasATicket))
}

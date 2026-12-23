// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of how a system whose default dispatcher has an executor
// delivers what is sent to a recipient without a mailbox: a guardian or the
// event stream's unsubscriber (#2395).
//
// Pekko v2.0.0 has no such recipient on a dispatcher. What the model keeps of
// it, and what differs on purpose:
// - The guardians are actors, so what they are sent waits in a mailbox that a
//   dispatcher thread runs without a caller (`ActorSystemImpl.stop`,
//   `ActorSystem.scala:970-979`; the root, `/user` and `/system` guardians,
//   `ActorRefProvider.scala:545-606`). Here the guardians have no mailbox: the
//   envelope goes into the list of the system's work, and the executor gets a
//   ticket for it. #2446 is to remove this difference.
// - The unsubscriber is an actor too, told by the event stream
//   (`EventStream.scala:150`). Here its notices take the same list.
// - An empty reference publishes the `DeadLetter` on the sender's thread
//   (`ActorRef.scala:650-684`). The code hands the message to the dead letter
//   rules there too (`BoundaryGate::send_to_nobody`) and never to the list, so
//   a path that names no actor is not in the model.
// - A mailbox runs on one thread at a time and in order (`Mailbox.scala:226-275`).
//   Here a thread that delivers to a recipient holds that recipient's turn.
// - A mailbox that closes sends what it holds to dead letters
//   (`Mailbox.cleanUp`, `Mailbox.scala:355-373`), and so does the list.
//
// Envelopes 1 and 2 go to `/system`, sent in this order by one sender, and
// envelope 3 to `/` by another. Threads 1 and 2 are the pool's. A send has two
// steps, since the system may close between them: `check` reads the gate, and
// `submit` puts the envelope in the list. Nobody drives the system by hand,
// and such a drive leaves the envelopes to the pool. Only a caller that
// finishes the end of the system itself takes them too. The model lets that
// caller come at any time, not only once the end was asked for. In Pekko the
// end runs on the dispatchers alone.
//
// The system closes in two steps: `closeRoutes` lets no run start from then on,
// and `closeList` closes the list later. The caller takes an envelope and
// enters its run in one section of the executor's lock (#2322,
// `reserved_end_waits.qnt`), so the routes do not close while it holds one it
// can run. Between the two steps it still finds the list open and takes an
// envelope that it can no longer run. A pool thread enters its run before it
// looks at the list, so it takes nothing then.
// The rows are (spec | code in crates/actor/kernel/src/kernel):
// - check, submit     | `BoundaryGate::post`, `SharedTables::deliver_on_pool`,
//                     | `ManualExecutor::submit_envelope`
// - takeTicket        | `SharedTables::run_ticket`: `ManualExecutor::pop_for`,
//                     | or `park_ticket` when nothing can run
// - finish            | `SharedTables::run_ticket_task`, `Turn::finish`
// - takeForEnd        | `SharedTables::take_task` in
//                     | `SharedTables::run_end_until_idle`
// - runForEnd         | `SharedTables::run_task`
// - closeRoutes       | `SharedTables::close_routes`
// - closeList         | `SharedTables::stop_all`, `ManualExecutor::close`
//
// The three Rust-specific transitions:
// - in-flight: a send between `check` and `submit` while the system closes, or
//   an envelope that the caller takes between `closeRoutes` and `closeList`.
// - an unrun `Drop`: a delivery that unwinds gives its turn back from `Turn`'s
//   `Drop` as `finish` does, so `finish` stands for both ways out.
// - re-entry: a delivery that sends to a recipient without a mailbox only
//   puts an envelope in the list, so a `submit` may come between a
//   `takeTicket` and its `finish`.
//
// Each mutant leaves out one of the rules:
// - `leaveAtBoundary`: the envelope is put on the boundary, which no pool
//   thread looks at (the code before #2395).
// - `noTurns`: a second thread, or the caller that finishes the end, takes the
//   next envelope of a busy recipient.
// - `dropParked`: the end of a turn does not hand over the tickets that found
//   nothing to run meanwhile.
// - `dropAtClose`: the close drops what the list holds.
// - `dropRefused`: a send that the closed list refuses is dropped.
// - `dropTaken`: the caller that finishes the end takes an envelope after the
//   routes have closed and drops it.

module pooled_boundary_delivery {
  // unsent, checked, boundary, list, delivering, taken, delivered, dead or
  // lost.
  type Place = str

  var mode: str
  // Where each envelope is.
  var at: int -> Place
  // The envelopes in the list, first in first.
  var queue: List[int]
  // The tickets the executor holds.
  var tickets: int
  // The tickets that found nothing to run and wait for a turn to end.
  var parked: int
  // The envelope each pool thread delivers (0: none).
  var holding: int -> int
  // The envelope the caller that finishes the end has taken and not yet run
  // (0: none).
  var forEnd: int
  // Whether the routes have closed: no run starts, and the gate is closed.
  var closed: bool
  // Whether the list has closed too.
  var listClosed: bool
  var lastAction: str

  pure val envelopes = Set(1, 2, 3)
  pure val threads = Set(1, 2)

  pure def recipientOf(e: int): str = if (e == 3) "/" else "/system"

  // Whether a thread may take `e` while the threads hold `held` and the caller
  // that finishes the end holds `kept`.
  pure def isFree(m: str, e: int, held: int -> int, kept: int): bool = or {
    m == "noTurns",
    and {
      kept == 0 or recipientOf(kept) != recipientOf(e),
      threads.forall(t => held.get(t) == 0 or recipientOf(held.get(t)) != recipientOf(e)),
    },
  }

  // The first envelope of `q` a thread may take (0: none).
  pure def firstFree(m: str, q: List[int], held: int -> int, kept: int): int =
    q.foldl(0, (found, e) => if (found == 0 and isFree(m, e, held, kept)) e else found)

  // Whether `e` may be sent now: envelope 2 follows envelope 1.
  def mayCheck(e: int): bool =
    at.get(e) == "unsent" and (e == 2 implies not(at.get(1).in(Set("unsent", "checked"))))

  action initWith(m: str): bool = all {
    mode' = m,
    at' = envelopes.mapBy(_ => "unsent"),
    queue' = List(),
    tickets' = 0,
    parked' = 0,
    holding' = threads.mapBy(_ => 0),
    closed' = false,
    listClosed' = false,
    forEnd' = 0,
    lastAction' = "init",
  }

  action init = initWith("fixed")

  // A sender reads the gate. A closed one sends the envelope to dead letters.
  action check(e: int): bool = all {
    mayCheck(e),
    mode' = mode,
    at' = at.set(e, if (closed) "dead" else "checked"),
    queue' = queue,
    tickets' = tickets,
    parked' = parked,
    holding' = holding,
    closed' = closed,
    listClosed' = listClosed,
    forEnd' = forEnd,
    lastAction' = "check",
  }

  // The sender puts the envelope in the list and hands over a ticket, and the
  // parked tickets too when something can run. Once the routes have closed, a
  // ticket does nothing. A closed list refuses the envelope.
  action submit(e: int): bool = all {
    at.get(e) == "checked",
    val taken = not(listClosed) and mode != "leaveAtBoundary"
    val ticketed = taken and not(closed)
    val q = if (taken) queue.append(e) else queue
    val rehand = ticketed and firstFree(mode, q, holding, forEnd) != 0
    all {
      at' = at.set(e,
        if (listClosed) (if (mode == "dropRefused") "lost" else "dead")
        else if (taken) "list"
        else "boundary"),
      queue' = q,
      tickets' = tickets + (if (ticketed) 1 else 0) + (if (rehand) parked else 0),
      parked' = if (rehand) 0 else parked,
    },
    mode' = mode,
    holding' = holding,
    closed' = closed,
    listClosed' = listClosed,
    forEnd' = forEnd,
    lastAction' = "submit",
  }

  // A pool thread runs a ticket: it takes the first envelope whose recipient
  // has no turn running, or keeps the ticket while the list is not empty.
  action takeTicket(t: int): bool = all {
    not(closed),
    tickets > 0,
    holding.get(t) == 0,
    val e = firstFree(mode, queue, holding, forEnd)
    all {
      at' = if (e == 0) at else at.set(e, "delivering"),
      queue' = queue.select(other => other != e),
      parked' = if (e == 0 and queue.length() > 0) parked + 1 else parked,
      holding' = holding.set(t, e),
    },
    tickets' = tickets - 1,
    mode' = mode,
    closed' = closed,
    listClosed' = listClosed,
    forEnd' = forEnd,
    lastAction' = "takeTicket",
  }

  // The delivery returns, and the turn it held ends.
  action finish(t: int): bool = all {
    holding.get(t) != 0,
    val held = holding.set(t, 0)
    val rehand = firstFree(mode, queue, held, forEnd) != 0 and mode != "dropParked"
    all {
      at' = at.set(holding.get(t), "delivered"),
      holding' = held,
      tickets' = tickets + (if (rehand) parked else 0),
      parked' = if (rehand) 0 else parked,
    },
    queue' = queue,
    mode' = mode,
    closed' = closed,
    listClosed' = listClosed,
    forEnd' = forEnd,
    lastAction' = "finish",
  }

  // The caller that finishes the end looks for an envelope. It takes the first
  // one that can run, and with it the turn of its recipient, or nothing when
  // the list holds only envelopes of busy recipients. The envelope's ticket
  // stays at the executor. It enters its run in the same step, unless the
  // routes have closed.
  action takeForEnd: bool = all {
    not(listClosed),
    forEnd == 0,
    queue.length() > 0,
    val e = firstFree(mode, queue, holding, forEnd)
    all {
      at' = if (e == 0) at else at.set(e, "taken"),
      queue' = queue.select(other => other != e),
      forEnd' = e,
    },
    tickets' = tickets,
    parked' = parked,
    holding' = holding,
    mode' = mode,
    closed' = closed,
    listClosed' = listClosed,
    lastAction' = "takeForEnd",
  }

  // That caller runs what it took. What it took after the routes had closed
  // goes to dead letters: they do not close while it can run an envelope.
  action runForEnd: bool = all {
    forEnd != 0,
    val rehand = not(closed) and firstFree(mode, queue, holding, 0) != 0 and mode != "dropParked"
    all {
      at' = at.set(forEnd, if (not(closed)) "delivered" else if (mode == "dropTaken") "lost" else "dead"),
      tickets' = tickets + (if (rehand) parked else 0),
      parked' = if (rehand) 0 else parked,
    },
    forEnd' = 0,
    queue' = queue,
    holding' = holding,
    mode' = mode,
    closed' = closed,
    listClosed' = listClosed,
    lastAction' = "runForEnd",
  }

  // The routes close once no delivery runs, neither on a pool thread nor in
  // the caller that finishes the end. The tickets left do nothing.
  action closeRoutes: bool = all {
    not(closed),
    forEnd == 0,
    threads.forall(t => holding.get(t) == 0),
    mode' = mode,
    at' = at,
    queue' = queue,
    tickets' = 0,
    parked' = 0,
    holding' = holding,
    closed' = true,
    listClosed' = listClosed,
    forEnd' = forEnd,
    lastAction' = "closeRoutes",
  }

  // The list closes and refuses what comes later. What it still holds goes to
  // dead letters.
  action closeList: bool = all {
    closed,
    not(listClosed),
    mode' = mode,
    at' = envelopes.mapBy(e =>
      if (at.get(e) == "list") (if (mode == "dropAtClose") "lost" else "dead") else at.get(e)),
    queue' = List(),
    tickets' = tickets,
    parked' = parked,
    holding' = holding,
    closed' = closed,
    listClosed' = true,
    forEnd' = forEnd,
    lastAction' = "closeList",
  }

  action stutter: bool = all {
    listClosed,
    isDone,
    mode' = mode,
    at' = at,
    queue' = queue,
    tickets' = tickets,
    parked' = parked,
    holding' = holding,
    closed' = closed,
    listClosed' = listClosed,
    forEnd' = forEnd,
    lastAction' = "stutter",
  }

  // Whether nothing is left to do but to close the system.
  def isDone: bool = envelopes.forall(e => at.get(e).in(Set("boundary", "delivered", "dead", "lost")))

  // The routes may close at any time. `late` only makes a random walk choose it
  // less often: otherwise nearly every walk closes the system before two
  // deliveries meet. It takes no state away.
  action step = {
    nondet e = oneOf(envelopes)
    nondet t = oneOf(threads)
    nondet late = oneOf(1.to(16))
    any {
      check(e),
      submit(e),
      takeTicket(t),
      finish(t),
      takeForEnd,
      runForEnd,
      all { late == 1 or isDone, closeRoutes },
      closeList,
      stutter,
    }
  }

  // An envelope sent while the system runs is never left with nobody to
  // deliver it: it is in the list, with a ticket at the executor or a turn
  // whose end hands one over. Once the routes have closed, `closeList` takes it.
  val noStrandedEnvelope = and {
    envelopes.forall(e => at.get(e) != "boundary"),
    queue.length() > 0 implies (closed or tickets > 0 or forEnd != 0 or threads.exists(t => holding.get(t) != 0)),
  }

  // A recipient takes one envelope at a time.
  val oneAtATime = and {
    holding.get(1) == 0 or holding.get(2) == 0 or recipientOf(holding.get(1)) != recipientOf(holding.get(2)),
    forEnd == 0 or threads.forall(t => holding.get(t) == 0 or recipientOf(holding.get(t)) != recipientOf(forEnd)),
  }

  // `/system` takes what one sender sent it in the order of the sends. What the
  // caller takes after the routes have closed is on its way to dead letters.
  val inOrder =
    (at.get(2).in(Set("delivering", "delivered")) or (at.get(2) == "taken" and not(closed)))
      implies at.get(1) == "delivered"

  // No envelope is lost, also when its send or its delivery meets the end.
  val nothingLost = and {
    envelopes.forall(e => at.get(e) != "lost"),
    closed implies envelopes.forall(e => at.get(e) != "delivering"),
    listClosed implies envelopes.forall(e => at.get(e) != "list"),
  }

  val invariant = noStrandedEnvelope and oneAtATime and inOrder and nothingLost

  // Nobody drives the system, and each envelope is delivered. The second
  // thread finds `/system` busy, and the end of the turn hands its ticket back.
  run fixedIdlePoolDeliversInOrderTest =
    init
      .then(check(1)).then(submit(1)).expect(tickets == 1 and invariant)
      .then(check(2)).then(submit(2)).expect(tickets == 2 and invariant)
      .then(takeTicket(1)).expect(at.get(1) == "delivering" and invariant)
      .then(takeTicket(2)).expect(at.get(2) == "list" and parked == 1 and tickets == 0 and invariant)
      .then(finish(1)).expect(tickets == 1 and parked == 0 and invariant)
      .then(takeTicket(2)).then(finish(2)).expect(at.get(2) == "delivered" and invariant)

  // A busy recipient holds up no other one.
  run fixedOtherRecipientIsDeliveredMeanwhileTest =
    init
      .then(check(1)).then(submit(1)).then(check(2)).then(submit(2)).then(check(3)).then(submit(3))
      .then(takeTicket(1))
      .then(takeTicket(2)).expect(holding.get(1) == 1 and holding.get(2) == 3 and invariant)

  // The close sends what the list holds to dead letters, and a send that read
  // the open gate before it as well, whether the list still takes it or not.
  run fixedEndMeetsTheSendsTest =
    init
      .then(check(1)).then(submit(1)).then(check(3))
      .then(closeRoutes).then(closeList).expect(at.get(1) == "dead" and invariant)
      .then(submit(3)).expect(at.get(3) == "dead" and invariant)
      .then(check(2)).expect(at.get(2) == "dead" and invariant)

  run fixedOpenListTakesASendAfterTheRoutesClosedTest =
    init
      .then(check(1)).then(closeRoutes)
      .then(submit(1)).expect(at.get(1) == "list" and tickets == 0 and invariant)
      .then(closeList).expect(at.get(1) == "dead" and invariant)

  // The caller that finishes the end holds the turn as a pool thread does. The
  // routes do not close while it can run what it took, and what it takes after
  // they closed goes to dead letters, also when the list closes meanwhile.
  run fixedCallerAtTheEndMeetsTheCloseTest =
    init
      .then(check(1)).then(submit(1)).then(check(2)).then(submit(2))
      .then(takeForEnd).expect(at.get(1) == "taken" and invariant)
      .then(takeTicket(1)).expect(at.get(2) == "list" and parked == 1 and invariant)
      .then(runForEnd).expect(at.get(1) == "delivered" and parked == 0 and tickets == 2 and invariant)
      .then(closeRoutes).then(takeForEnd).then(closeList).expect(at.get(2) == "taken" and invariant)
      .then(runForEnd).expect(at.get(2) == "dead" and invariant)

  run fixedRoutesWaitForTheCallerAtTheEndTest =
    init
      .then(check(1)).then(submit(1)).then(takeForEnd)
      .then(closeRoutes).fail()

  // The caller that finishes the end leaves the envelopes of a busy recipient
  // in the list, and takes one of another recipient.
  run fixedCallerAtTheEndWaitsForTheTurnTest =
    init
      .then(check(1)).then(submit(1)).then(check(2)).then(submit(2))
      .then(takeTicket(1))
      .then(takeForEnd).expect(forEnd == 0 and at.get(2) == "list" and invariant)
      .then(check(3)).then(submit(3))
      .then(takeForEnd).expect(forEnd == 3 and at.get(2) == "list" and invariant)

  // The code before #2395: the stop waits on the boundary.
  run leaveAtBoundaryStrandsTheEnvelopeTest =
    initWith("leaveAtBoundary")
      .then(check(1)).then(submit(1)).expect(not(noStrandedEnvelope) and tickets == 0)

  // Without turns, two threads deliver to `/system` at once.
  run noTurnsDeliversTwoAtOnceTest =
    initWith("noTurns")
      .then(check(1)).then(submit(1)).then(check(2)).then(submit(2))
      .then(takeTicket(1)).then(takeTicket(2)).expect(not(oneAtATime) and not(inOrder))

  // Without turns, the caller that finishes the end joins the pool thread.
  run noTurnsLetsTheCallerJoinTest =
    initWith("noTurns")
      .then(check(1)).then(submit(1)).then(check(2)).then(submit(2))
      .then(takeTicket(1)).then(takeForEnd).expect(not(oneAtATime) and not(inOrder))

  // The ticket that found `/system` busy is not handed back.
  run dropParkedStrandsTheEnvelopeTest =
    initWith("dropParked")
      .then(check(1)).then(submit(1)).then(check(2)).then(submit(2))
      .then(takeTicket(1)).then(takeTicket(2)).then(finish(1)).expect(not(noStrandedEnvelope))

  run dropAtCloseLosesTheEnvelopeTest =
    initWith("dropAtClose")
      .then(check(1)).then(submit(1)).then(closeRoutes).then(closeList).expect(not(nothingLost))

  run dropRefusedLosesTheEnvelopeTest =
    initWith("dropRefused")
      .then(check(1)).then(closeRoutes).then(closeList).then(submit(1)).expect(not(nothingLost))

  run dropTakenLosesTheEnvelopeTest =
    initWith("dropTaken")
      .then(check(1)).then(submit(1)).then(closeRoutes).then(takeForEnd).then(runForEnd).expect(not(nothingLost))
}

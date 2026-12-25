// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How calls into a system share one ticket that has a thread of the default pool settle
// the end of the system (#2889).
//
// `Executor::lend_inner` leaves the end that its call has closed in the tables and asks
// for a ticket (`InternalTaskExecutor::try_schedule_settle_async`). Before #2889 every
// call queued a task and a ticket. A caller that drains the tasks until none is left then
// went round for as long as the ticket waited, and each turn left one more of both. Now a
// call may rely on the ticket of another call. The steps of a ticket are
// `PoolTicketPhase` of the domain crate:
//
// - A call relies on a ticket only once the pool has accepted it and while it has not
//   started. An offered ticket can still be refused, and the call that offers it may be
//   `terminate`, which does not settle the system by itself.
// - The ticket starts, in a section of the lock that the calls look at, before it looks
//   for work. So it finds the work of every call that relied on it.
// - A ticket that starts before the pool has answered never waits.
// - A ticket that goes away without a settle before the answer leaves the work to the
//   call that offered it. After the answer it leaves a mark for a caller's drive.
// - A caller that drives the end (`EndWait::drive`), and a ticket of the default
//   dispatcher itself, do the work directly and hand nothing over.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1031,
// 1120-1148 and 1335-1363. The contract names what each of these lines promises.
//
// Deliberate differences:
// - Pekko has neither the ticket nor the mark. Its callbacks are a `Future` chain that the
//   default dispatcher runs.
//
// The model leaves out what a system does before it closes, and the loop of an executor
// that runs a ticket on the thread that hands tasks over, after its answer. That ticket
// leaves the mark as a lost one does (`settle_ticket_test.rs`).
//
// `rule` is "kernel" for the model. Every other value breaks one rule, and the runs show
// that `invariant` rejects it.
module settle_ticket {
  import settle_ticket_rules as contract from "../boundary/settle_ticket_boundary"

  pure val CALLS = Set(1, 2, 3)

  var rule: str
  // "NotYet", "Leaves" and "Asks" while the call offers its ticket, or "Returned". A call
  // that asks, as `terminate` does, leaves no work.
  var calls: int -> str
  // "None", "Offered", "StartedEarly", "LeftEarly" or "Waiting".
  var phase: int -> str
  // The ticket has started and not settled the system yet.
  var settling: int -> bool
  // "None", "Left", "ByPool" or "ByCaller".
  var work: int -> str
  // A caller's drive finds that a ticket was lost.
  var marked: bool
  var seen: contract::Contract

  action initWith(broken: str): bool = all {
    rule' = broken,
    calls' = CALLS.mapBy(_ => "NotYet"),
    phase' = CALLS.mapBy(_ => "None"),
    settling' = CALLS.mapBy(_ => false),
    work' = CALLS.mapBy(_ => "None"),
    marked' = false,
    seen' = contract::fresh,
  }

  action init = initWith("kernel")

  // Whether a call may rely on a ticket in this phase (`carries_settle`).
  def carries(p: str): bool = rule != "offersEachTime" and
    (p == "Waiting" or (rule == "reliesOnAnOffer" and p == "Offered"))

  // The phase after the pool has accepted the ticket (`answered`).
  def accepted(p: str): str =
    if (Set("Offered", "Waiting").contains(p)) "Waiting"
    else if (rule == "forgetsAnEarlyStart" and p == "StartedEarly") "Waiting"
    else "None"

  // The phase after the pool has given the ticket back (`answered`).
  pure def refused(p: str): str = if (p == "Waiting") p else "None"

  // Whether an accepted ticket does the work of the call that offers it (`serves_offerer`).
  pure def serves(p: str): bool = Set("Offered", "StartedEarly").contains(p)

  // The phase after a thread of the pool has started the ticket (`started`).
  def started(p: str): str =
    if (p == "Offered") "StartedEarly"
    else if (rule == "keepsAStartedTicket" or Set("StartedEarly", "LeftEarly").contains(p)) p
    else "None"

  // The phase after the ticket has gone without a settle (`left`).
  pure def gone(p: str): str =
    if (p == "Offered") "LeftEarly"
    else if (Set("StartedEarly", "LeftEarly").contains(p)) p
    else "None"

  val leftWork = CALLS.filter(n => work.get(n) == "Left")

  pure def runBy(w: int -> str, all_: Set[int], who: str): int -> str =
    CALLS.mapBy(n => if (all_.contains(n)) who else w.get(n))

  // Call `n` begins. It relies on a ticket that carries a settle, or offers its own.
  action asksThePool(n: int, leaves: bool): bool = {
    val relies = CALLS.exists(t => carries(phase.get(t)))
    val begun = contract::begin(seen, n, leaves)
    val offered = contract::offer(begun, n)
    val closed = contract::close(begun, n)
    all {
      calls.get(n) == "NotYet",
      calls' = calls.set(n, if (relies) "Returned" else if (leaves) "Leaves" else "Asks"),
      phase' = if (relies) phase else phase.set(n, "Offered"),
      work' = if (leaves) work.set(n, "Left") else work,
      seen' = if (relies) closed else offered,
      rule' = rule, settling' = settling, marked' = marked,
    }
  }

  // `Executor::lend`: the call closes the system and leaves its end behind.
  action leavesTheEnd(n: int): bool = asksThePool(n, true)

  // `ActorSystem::terminate`, once the coordinated shutdown has started.
  action asksOnly(n: int): bool = asksThePool(n, false)

  // The pool has answered call `n`. Unless the ticket `serves` it, a call that has left
  // work behind does all that is left by itself.
  action returns(n: int, serves: bool, after: contract::Contract): bool = {
    val takes = not(serves) and calls.get(n) == "Leaves"
    val given = contract::give(after, leftWork)
    all {
      calls' = calls.set(n, "Returned"),
      work' = if (takes) runBy(work, leftWork, "ByCaller") else work,
      seen' = contract::close(if (takes) given else after, n),
      rule' = rule, settling' = settling, marked' = marked,
    }
  }

  val offering = CALLS.filter(n => Set("Leaves", "Asks").contains(calls.get(n)))

  // The executor returns from the offer without an error.
  action accepts(n: int): bool = all {
    offering.contains(n),
    phase' = phase.set(n, accepted(phase.get(n))),
    returns(n, serves(phase.get(n)) or rule == "servesALostOffer", contract::accept(seen, n)),
  }

  // The executor gives the ticket back.
  action refuses(n: int): bool = all {
    phase.get(n) == "Offered",
    phase' = phase.set(n, refused(phase.get(n))),
    returns(n, false, contract::drop(seen, n, false)),
  }

  // The tickets that the pool has. The broken rule that keeps the phase of a started
  // ticket would have it start again.
  val held = CALLS.filter(n => Set("Offered", "Waiting").contains(phase.get(n)) and
    Set("Offered", "Accepted").contains(seen.ticket.get(n)))

  // A thread of the pool starts the ticket. It has not looked at the tables yet.
  action starts(n: int): bool = all {
    held.contains(n),
    phase' = phase.set(n, started(phase.get(n))),
    settling' = settling.set(n, true),
    seen' = contract::start(seen, n),
    rule' = rule, calls' = calls, work' = work, marked' = marked,
  }

  // The thread settles the system: it runs all that is left.
  action settles(n: int): bool = {
    val given = contract::give(seen, leftWork)
    all {
      settling.get(n),
      settling' = settling.set(n, false),
      work' = runBy(work, leftWork, "ByPool"),
      seen' = contract::drop(given, n, false),
      rule' = rule, calls' = calls, phase' = phase, marked' = marked,
    }
  }

  // The executor drops the ticket, or runs it on the thread that offers it.
  action loses(n: int): bool = {
    val leavesAMark = phase.get(n) == "Waiting" and rule != "hidesALoss"
    all {
      held.contains(n),
      phase' = phase.set(n, gone(phase.get(n))),
      marked' = (marked or leavesAMark),
      seen' = contract::drop(seen, n, leavesAMark),
      rule' = rule, calls' = calls, settling' = settling, work' = work,
    }
  }

  action losesTheTicket(n: int): bool = loses(n)

  action runsOnItsOfferer(n: int): bool = all { offering.contains(n), loses(n) }

  // A caller drives the end (`EndWait::drive`), or a ticket of the default dispatcher
  // closes the system. Either does the work of all by itself.
  action worksDirectly(n: int, who: str): bool = {
    val hands = rule == "handsTheDriveOver"
    val all_ = leftWork.union(Set(n))
    val begun = contract::begin(seen, n, true)
    val given = if (hands) begun else contract::give(begun, all_)
    val driven = if (who == "ByCaller") contract::drive(given) else given
    all {
      calls.get(n) == "NotYet",
      calls' = calls.set(n, "Returned"),
      work' = if (hands) work.set(n, "Left") else runBy(work, all_, who),
      marked' = (marked and who != "ByCaller"),
      seen' = contract::close(driven, n),
      rule' = rule, phase' = phase, settling' = settling,
    }
  }

  action drivesTheEnd(n: int): bool = worksDirectly(n, "ByCaller")

  action runsADefaultTicket(n: int): bool = worksDirectly(n, "ByPool")

  action over = all {
    CALLS.forall(n => calls.get(n) == "Returned" and phase.get(n) == "None" and not(settling.get(n))),
    rule' = rule, calls' = calls, phase' = phase, settling' = settling, work' = work,
    marked' = marked, seen' = seen,
  }

  action step = {
    nondet n = CALLS.oneOf()
    any {
      leavesTheEnd(n),
      asksOnly(n),
      accepts(n),
      refuses(n),
      starts(n),
      settles(n),
      losesTheTicket(n),
      runsOnItsOfferer(n),
      drivesTheEnd(n),
      runsADefaultTicket(n),
      over,
    }
  }

  invariant contractKept = contract::contractHolds(seen)

  // The tables and the contract agree on what is left.
  val sameWork = CALLS.forall(n => seen.left.get(n) == (work.get(n) == "Left"))

  val invariant = and { contractKept, sameWork }

  // One ticket serves the calls that come before it starts.
  run aWaitingTicketServesLaterCallsTest =
    init
      .then(leavesTheEnd(1))
      .then(accepts(1))
      .then(leavesTheEnd(2))
      .then(leavesTheEnd(3))
      .expect(CALLS.forall(n => calls.get(n) == "Returned") and phase.get(2) == "None" and invariant)
      .then(starts(1))
      .then(settles(1))
      .expect(CALLS.forall(n => work.get(n) == "ByPool") and invariant)

  // The race of #2889: the ticket on which another call would have relied is refused.
  run aRefusedOfferTakesNobodyAlongTest =
    init
      .then(asksOnly(1))
      .then(leavesTheEnd(2))
      .expect(phase.get(2) == "Offered")
      .then(refuses(1))
      .then(accepts(2))
      .then(starts(2))
      .then(settles(2))
      .expect(work.get(2) == "ByPool" and invariant)

  run aCallAfterTheStartGetsItsOwnTicketTest =
    init
      .then(leavesTheEnd(1))
      .then(starts(1))
      .then(accepts(1))
      .then(leavesTheEnd(2))
      .expect(phase.get(2) == "Offered" and invariant)
      .then(settles(1))
      .expect(work.get(1) == "ByPool" and work.get(2) == "ByPool")
      .then(accepts(2))
      .then(starts(2))
      .then(settles(2))
      .expect(invariant)

  run aLostTicketIsFoundByTheNextDriveTest =
    init
      .then(leavesTheEnd(1))
      .then(accepts(1))
      .then(losesTheTicket(1))
      .expect(marked and work.get(1) == "Left" and invariant)
      .then(drivesTheEnd(2))
      .expect(not(marked) and work.get(1) == "ByCaller" and invariant)

  run aLostOfferIsDoneByItsCallTest =
    init
      .then(leavesTheEnd(1))
      .then(runsOnItsOfferer(1))
      .then(accepts(1))
      .expect(work.get(1) == "ByCaller" and invariant)

  // Each broken rule breaks the contract.
  run reliesOnAnOfferIsRejectedTest =
    initWith("reliesOnAnOffer").then(asksOnly(1)).then(leavesTheEnd(2)).expect(not(invariant))

  run offersEachTimeIsRejectedTest =
    initWith("offersEachTime").then(leavesTheEnd(1)).then(accepts(1)).then(leavesTheEnd(2)).expect(not(invariant))

  run forgetsAnEarlyStartIsRejectedTest =
    initWith("forgetsAnEarlyStart")
      .then(leavesTheEnd(1)).then(starts(1)).then(accepts(1)).then(settles(1))
      .then(leavesTheEnd(2))
      .expect(not(invariant))

  run keepsAStartedTicketIsRejectedTest =
    initWith("keepsAStartedTicket")
      .then(leavesTheEnd(1)).then(accepts(1)).then(starts(1)).then(settles(1))
      .then(leavesTheEnd(2))
      .expect(not(invariant))

  run servesALostOfferIsRejectedTest =
    initWith("servesALostOffer")
      .then(leavesTheEnd(1)).then(losesTheTicket(1)).then(accepts(1)).expect(not(invariant))

  run hidesALossIsRejectedTest =
    initWith("hidesALoss")
      .then(leavesTheEnd(1)).then(accepts(1)).then(losesTheTicket(1)).expect(not(invariant))

  run handsTheDriveOverIsRejectedTest =
    initWith("handsTheDriveOver").then(drivesTheEnd(1)).expect(not(invariant))
}

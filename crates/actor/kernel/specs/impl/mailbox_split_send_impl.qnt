// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// A send to an actor in two parts (#101): the sender puts its message on the
// queue and looks at the scheduled bit, and only a sender that finds the bit
// down goes on to hand a run to the dispatcher. Both parts overlap with the
// runs of the actor on the threads of its dispatcher.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor/src/main/scala/org/apache/pekko:
// - `sendMessage` is one call of `dispatch` inside `try ... catch
//   handleException`, and `handleException` logs what the send throws
//   (actor/dungeon/Dispatch.scala:136-179).
// - `dispatch` enqueues and then calls `registerForExecution`
//   (dispatch/Dispatcher.scala:80-84), which sets the scheduled bit and hands
//   the mailbox to the executor (:146-171, dispatch/Mailbox.scala:216-225).
// - `run` handles messages, lowers the bit and registers the mailbox again
//   (dispatch/Mailbox.scala:262-272 and :277-294).
//
// Added by fraktor, with no counterpart in Pekko:
// - The split. Pekko makes the whole send inside the `try`. In fraktor the
//   `try` is a call of a port, the failure catcher. A push to the queue of a
//   default mailbox cannot throw, so the sender makes it before that call
//   (`Mailbox::push_plainly`), and a sender that finds the bit up makes no such
//   call at all. The others go on inside it (`Mailbox::dispatch_pushed`).
// - Anything may happen between the two parts, because the thread of the sender
//   may lose its processor there. Pekko has the same gap between the two calls
//   of `dispatch`. Here the sender has also looked at the bit before the gap,
//   and what it saw may be out of date when it goes on.
//
// Changed on purpose, as in `mailbox_scheduling_impl.qnt`: a sender that goes on
// asks the queue again. Pekko passes a hint that a message waits, and so may
// hand out a run that finds nothing.
//
// What this model leaves out:
// - The orders that a weak memory allows. Each step here is seen by all threads
//   at once. The fence between the push and the look is checked with loom
//   (`wake_up` in tools/kernel-loom-tests).
// - A closed mailbox, which hands the push back
//   (`mailbox_closing_queue_impl.qnt`), and a suspended one or one with system
//   messages (`mailbox_scheduling_impl.qnt`).
// - The two steps in which a dispatch reads the mailbox and sets the bit, which
//   `mailbox_scheduling_impl.qnt` has.
//
// A run handles one message, as with a throughput of 1. So a message that comes
// while the actor handles another is always left to the look after the run.
//
// `step` has every step of its own, and `quint verify` proves the invariant for
// it by induction (`mailbox_split_send_induction`). `stepOnThreads` is for the
// replay: no thread can be stopped inside the push, or between the end of a run
// and its last look, so it takes each of these pairs at once.
module mailbox_split_send {
  import mailbox_queue_rules as contract from "../boundary/mailbox_queue_boundary"

  // Every sender sends one message, named after it.
  pure val SENDERS = Set("s1", "s2", "s3")

  // Where a sender is.
  // - Idle: it has not sent yet.
  // - Pushed: its message is on the queue, and it has not looked at the bit.
  // - Held: it saw the bit down and has not gone on to the dispatcher.
  // - Returned: the send is over.
  type Sender = {
    phase: str,
    // The place of the message among all that came to the queue, from 1.
    arrival: int,
    // The place of the message among all that a run took, from 1.
    turn: int,
  }

  type State = {
    senders: str -> Sender,
    scheduled: bool,
    // The runs that wait for a thread of the dispatcher.
    submitted: int,
    // Whether the actor handles a message, the last one that was taken.
    handling: bool,
    // The runs that have lowered the bit and have not looked at the queue again.
    // They hold the actor no more, so the next run may begin meanwhile.
    leaving: int,
  }

  var st: State
  var seen: contract::Contract

  pure val start: State = {
    senders: SENDERS.mapBy(_ => { phase: "Idle", arrival: 0, turn: 0 }),
    scheduled: false,
    submitted: 0,
    handling: false,
    leaving: 0,
  }

  // ---- what lies on the queue ------------------------------------------------

  pure def one(holds: bool): int = if (holds) 1 else 0

  pure def arrived(s: State): int =
    one(s.senders.get("s1").arrival > 0) + one(s.senders.get("s2").arrival > 0) + one(s.senders.get("s3").arrival > 0)

  pure def taken(s: State): int =
    one(s.senders.get("s1").turn > 0) + one(s.senders.get("s2").turn > 0) + one(s.senders.get("s3").turn > 0)

  pure def isQueued(e: Sender): bool = e.arrival > 0 and e.turn == 0

  pure def queued(s: State): int = arrived(s) - taken(s)

  // ---- the rules ---------------------------------------------------------------

  // The bit is up exactly while a run waits for a thread or handles a message,
  // and there is one such run at most.
  pure def oneRunAtATime(s: State): bool = s.submitted + one(s.handling) == one(s.scheduled)

  // Someone will still see to the messages on the queue: the run that has the
  // bit, a run that looks once more, or a sender that has not returned.
  pure def nobodyIsStranded(s: State): bool = or {
    queued(s) == 0,
    s.scheduled,
    s.leaving > 0,
    SENDERS.exists(name => s.senders.get(name).phase.in(Set("Pushed", "Held"))),
  }

  pure def firstInFirstOut(s: State): bool =
    SENDERS.forall(name => {
      val e = s.senders.get(name)
      e.turn == 0 or e.turn == e.arrival
    })

  // The mailbox stays open, so nobody drains it or turns a message away.
  pure def observed(c: contract::Contract, s: State): contract::Contract =
    contract::observe(
      c,
      false,
      false,
      queued(s),
      s.submitted + one(s.handling),
      false,
      firstInFirstOut(s),
      true,
      nobodyIsStranded(s),
      true,
    )

  // What the contract has seen of a walk that starts with `s`.
  pure def firstSeen(s: State): contract::Contract = observed(contract::fresh, s)
  pure def keepsTheContract(s: State): bool = contract::contractHolds(firstSeen(s))

  // ---- the parts of a send -----------------------------------------------------

  pure def withPhase(s: State, name: str, phase: str): State =
    { ...s, senders: s.senders.setBy(name, e => { ...e, phase: phase }) }

  // Sets the bit and hands a run to the dispatcher, when a message waits and
  // the bit is down.
  pure def reserved(s: State): State =
    if (queued(s) > 0 and not(s.scheduled)) { ...s, scheduled: true, submitted: s.submitted + 1 } else s

  pure def afterPush(s: State, name: str): State =
    { ...s, senders: s.senders.set(name, { phase: "Pushed", arrival: arrived(s) + 1, turn: 0 }) }

  pure def afterLook(s: State, name: str): State = withPhase(s, name, if (s.scheduled) "Returned" else "Held")

  pure def afterDispatch(s: State, name: str): State = withPhase(reserved(s), name, "Returned")

  // ---- the parts of a run --------------------------------------------------------

  // The run that waited takes the first message of the queue.
  pure def afterStart(s: State): State = {
    ...s,
    senders: s.senders.keys().mapBy(name => {
      val e = s.senders.get(name)
      if (e.arrival == taken(s) + 1) { ...e, turn: taken(s) + 1 } else e
    }),
    submitted: s.submitted - 1,
    handling: true,
  }

  pure def afterLower(s: State): State = { ...s, handling: false, scheduled: false, leaving: s.leaving + 1 }

  pure def afterLastLook(s: State): State = { ...reserved(s), leaving: s.leaving - 1 }

  // ---- the steps -----------------------------------------------------------------

  action becomes(after: State): bool = all { st' = after, seen' = observed(seen, after) }

  action startsAt(first: State): bool = all { st' = first, seen' = firstSeen(first) }

  action init = startsAt(start)

  pure def isAt(s: State, name: str, phase: str): bool = s.senders.get(name).phase == phase

  action pushBy(name: str): bool = all { isAt(st, name, "Idle"), becomes(afterPush(st, name)) }
  action lookBy(name: str): bool = all { isAt(st, name, "Pushed"), becomes(afterLook(st, name)) }
  action sendBy(name: str): bool = all { isAt(st, name, "Idle"), becomes(afterLook(afterPush(st, name), name)) }
  action dispatchBy(name: str): bool = all { isAt(st, name, "Held"), becomes(afterDispatch(st, name)) }

  action startRun = all { st.submitted > 0, not(st.handling), becomes(afterStart(st)) }
  action lowerTheBit = all { st.handling, becomes(afterLower(st)) }
  action lookOnceMore = all { st.leaving > 0, becomes(afterLastLook(st)) }
  action endRun = all { st.handling, becomes(afterLastLook(afterLower(st))) }

  action push = {
    nondet name = SENDERS.oneOf()
    pushBy(name)
  }

  action look = {
    nondet name = SENDERS.oneOf()
    lookBy(name)
  }

  action send = {
    nondet name = SENDERS.oneOf()
    sendBy(name)
  }

  action dispatch = {
    nondet name = SENDERS.oneOf()
    dispatchBy(name)
  }

  action step = any { push, look, dispatch, startRun, lowerTheBit, lookOnceMore }

  action stepOnThreads = any { send, dispatch, startRun, endRun }

  // ---- invariants ----------------------------------------------------------------

  invariant contractKept = contract::contractHolds(seen)

  val invariant = and {
    contractKept,
    oneRunAtATime(st),
    nobodyIsStranded(st),
    firstInFirstOut(st),
  }

  // ---- runs ----------------------------------------------------------------------

  // The send to an idle actor (Dispatch.scala:172-179, Dispatcher.scala:80-84).
  // The sender looks after its push, finds the bit down and goes on.
  run aSendToAnIdleActorHandsOutARunTest =
    init
      .then(pushBy("s1"))
      .then(lookBy("s1"))
      .expect(isAt(st, "s1", "Held") and st.submitted == 0 and invariant)
      .then(dispatchBy("s1"))
      .expect(isAt(st, "s1", "Returned") and st.submitted == 1 and invariant)

  // Added by fraktor: the send to a busy actor is over with the push. In Pekko
  // `registerForExecution` finds the bit up (Dispatcher.scala:146-171,
  // Mailbox.scala:216-225). The run registers the mailbox once more after it has
  // lowered the bit (Mailbox.scala:268-271), and so finds the message.
  run aSendToABusyActorIsLeftToTheRunTest =
    init
      .then(sendBy("s1"))
      .then(dispatchBy("s1"))
      .then(startRun)
      .then(pushBy("s2"))
      .then(lookBy("s2"))
      .expect(isAt(st, "s2", "Returned") and st.submitted == 0 and invariant)
      .then(lowerTheBit)
      .then(lookOnceMore)
      .expect(st.submitted == 1 and queued(st) == 1 and invariant)

  // Added by fraktor: two senders find the bit down before either goes on. Only
  // the first sets it, as `setAsScheduled` lets one caller win
  // (Mailbox.scala:216-225), and its run may take the message of the other.
  run onlyOneOfTwoHeldSendersHandsOutARunTest =
    init
      .then(sendBy("s1"))
      .then(sendBy("s2"))
      .expect(isAt(st, "s1", "Held") and isAt(st, "s2", "Held"))
      .then(dispatchBy("s2"))
      .then(startRun)
      .expect(st.senders.get("s1").turn == 1 and isAt(st, "s1", "Held") and invariant)
      .then(dispatchBy("s1"))
      .expect(st.submitted == 0 and st.handling and invariant)

  // Added by fraktor: the message of a held sender is handled before the sender
  // goes on. It asks the queue again and hands out no run, where the hint of
  // Pekko (Dispatcher.scala:83, Mailbox.scala:255-260) would make an empty one.
  run aHeldSenderWhoseMessageIsHandledHandsOutNoRunTest =
    init
      .then(sendBy("s1"))
      .then(sendBy("s2"))
      .then(dispatchBy("s2"))
      .then(startRun)
      .then(endRun)
      .then(startRun)
      .then(endRun)
      .expect(queued(st) == 0 and isAt(st, "s1", "Held") and not(st.scheduled))
      .then(dispatchBy("s1"))
      .expect(st.submitted == 0 and not(st.scheduled) and invariant)

  // A push between the two last steps of a run (Mailbox.scala:269-270). The run
  // and the sender both look, and one of them sets the bit.
  run aPushBehindTheLoweredBitIsFoundOnceTest =
    init
      .then(sendBy("s1"))
      .then(dispatchBy("s1"))
      .then(startRun)
      .then(lowerTheBit)
      .then(pushBy("s2"))
      .then(lookBy("s2"))
      .expect(isAt(st, "s2", "Held") and invariant)
      .then(lookOnceMore)
      .expect(st.submitted == 1 and invariant)
      .then(dispatchBy("s2"))
      .expect(st.submitted == 1 and invariant)
}

// Broken versions of the split. Each walk starts in a state in which the broken
// step shows, and the replay has to refuse that step. The contract is not told
// of it, or quint would stop before the replay does.
module mailbox_split_send_mutants {
  import mailbox_split_send.*

  action breaks(after: State): bool = all { st' = after, seen' = seen }

  pure val firstHeld = afterLook(afterPush(start, "s1"), "s1")
  pure val firstInHand = afterStart(afterDispatch(firstHeld, "s1"))
  pure val twoHeld = afterLook(afterPush(firstHeld, "s2"), "s2")

  action initIdle = startsAt(start)
  // The actor handles the message of `s1`.
  action initBusy = startsAt(firstInHand)
  // It does, and the message of `s2` waits.
  action initBusyWithOneQueued = startsAt(afterLook(afterPush(firstInHand, "s2"), "s2"))
  // Both senders saw the bit down, and `s2` has gone on.
  action initSecondDispatched = startsAt(afterDispatch(twoHeld, "s2"))

  // The sender looks at the bit before its push, or not at all, and leaves its
  // message to a run that does not exist.
  action mutantIdleActorIsLeftAlone = breaks(withPhase(afterPush(st, "s1"), "s1", "Returned"))

  // Every send goes on to the dispatcher inside the `try`, as in Pekko
  // (Dispatch.scala:172-179) and as before the split.
  action mutantBusyActorHoldsTheSender = breaks(withPhase(afterPush(st, "s2"), "s2", "Held"))

  // The run lowers the bit and does not look at the queue again.
  action mutantRunForgetsTheRest = breaks({ ...afterLower(st), leaving: 0 })

  // A sender that saw the bit down hands out a run whatever the bit says now.
  action mutantHeldSenderHandsOutASecondRun =
    breaks({ ...withPhase(st, "s1", "Returned"), submitted: st.submitted + 1 })

  // The message of a sender reaches the queue only when the sender goes on, so
  // the run finds that of `s2` alone.
  action mutantPushWaitsForTheDispatch = breaks({
    ...st,
    senders: st.senders
      .setBy("s1", e => { ...e, arrival: 0 })
      .setBy("s2", e => { ...e, arrival: 1, turn: 1 }),
    submitted: 0,
    handling: true,
  })
}

// The proof by induction, for walks of any length. A trace starts with the first
// state, or in any state in which `inductive` holds, and from there it takes one
// step. The model has no counterpart in Pekko beyond that of the steps.
module mailbox_split_send_induction {
  import mailbox_split_send as model

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  // What the invariant needs from the state before a step.
  val inductive = {
    val s = model::st
    all {
      model::invariant,
      // The contract has seen the state as it is.
      model::seen == model::firstSeen(s),
      s.submitted >= 0,
      s.leaving >= 0,
      // A run that waits finds a message.
      s.submitted > 0 implies model::queued(s) > 0,
      // The messages came one after the other, and runs took the first of them.
      model::SENDERS.forall(name => {
        val e = s.senders.get(name)
        and {
          (e.phase == "Idle") == (e.arrival == 0),
          e.arrival <= model::arrived(s),
          (e.turn > 0) == (e.arrival > 0 and e.arrival <= model::taken(s)),
          model::SENDERS.forall(other =>
            other == name or e.arrival == 0 or s.senders.get(other).arrival != e.arrival),
        }
      }),
    }
  }

  // Any state that keeps the contract. `step` goes on from those that keep
  // `inductive` only.
  action anywhere = {
    nondet phases = model::SENDERS.setOfMaps(Set("Idle", "Pushed", "Held", "Returned")).oneOf()
    nondet arrivals = model::SENDERS.setOfMaps(0.to(3)).oneOf()
    nondet turns = model::SENDERS.setOfMaps(0.to(3)).oneOf()
    nondet scheduled = Set(false, true).oneOf()
    nondet submitted = 0.to(1).oneOf()
    nondet handling = Set(false, true).oneOf()
    nondet leaving = Int.oneOf()
    val first = {
      senders: model::SENDERS.mapBy(name =>
        { phase: phases.get(name), arrival: arrivals.get(name), turn: turns.get(name) }),
      scheduled: scheduled,
      submitted: submitted,
      handling: handling,
      leaving: leaving,
    }
    all { model::keepsTheContract(first), model::startsAt(first) }
  }

  action init = any {
    all { isAnywhere' = false, model::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, inductive, isAnywhere' = false, model::step }

  // `isAnywhere or inductive`. The checker takes the parts of a `forall` one by
  // one, which is quicker.
  val keptByTheStep = (if (isAnywhere) Set() else Set(true)).forall(_ => inductive)

  val invariant = and { model::contractKept, keptByTheStep }
}

// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a calling-thread mailbox forgets the drained queue of a sending context that has
// departed (#2882). `departed` is the answer `Some(false)` of
// `ExecutionHost::is_context_live`; the queue of a live context stays. A sweep asks a
// queue of the user whether it is drained, so it holds no lock then. It notes the
// visits to the queue first, and forgets the queue only when there was none since.
//
// The model has one sending context with two visits to its queue at a time, one sweep
// at a time, and anyone who takes from the queue. Every visit has a number of its own.
// Two visits are open at once when a callback of the first one sends again. No visit is
// open at `depart`, because the stack of the thread is gone then. A visit may still come
// after it: a host learns of a thread's end from one of its last destructors, and
// another one may send.
//
// `init` is any state that keeps the invariant, so `quint verify` proves it by
// induction in one step. A replay starts at `start`.
//
// | spec | Rust |
// |---|---|
// | `enter`, `enterSecond` | `CallingThreadQueue::own_queue`, up to the enqueue |
// | `place`, `leave` and their `Second` | the enqueue on the queue of the context, the drop of `QueueVisit` |
// | `take` | `CallingThreadQueue::dequeue` or a gather |
// | `depart` | the end of the context, which `ExecutionHost::is_context_live` tells |
// | `startSweep`, `passSweep` | `ContextQueues::forget_departed` up to the look, `CallingThreadQueueVisits::may_sweep` |
// | `look`, `finish` | `has_messages` of the queue, the last locked section with `CallingThreadQueueVisits::may_forget` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): `look` is
// the callback in flight. A visit ends in `Drop`, so also when a callback unwinds; a
// sweep that unwinds forgets nothing. A forgotten queue drops outside the lock.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-106, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:117-133, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-368
// spec: no counterpart.
// Differences: Pekko learns from the garbage collector that a thread is gone, and may lose the messages
// in its queue then. Here the execution host tells it, and the queue stays until it is drained.
module calling_thread_queue_reclaim_impl {
  import calling_thread_queue_reclaim_rules as contract from "../boundary/calling_thread_queue_reclaim_boundary"

  // fraktor-added: bound of the sends in one walk.
  pure val MAX_SENDS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  type Entry = Gone | Registered({ instance: int, lastVisit: int, visitors: int })

  // fraktor-added: one visit of the sending context, with the queue it holds.
  type Sender = Away | Inside(int) | Placed(int)

  // fraktor-added: a sweep outside the lock, with the visit it noted.
  type Sweep = Resting | Looking(int) | Looked({ noted: int, drained: bool })

  // fraktor-added: one record. `queued` counts what waits in the registered queue, and `made` the
  // queues of the context so far. `undisturbed` says that nobody came since the sweep began.
  type State = {
    entry: Entry,
    first: Sender,
    second: Sender,
    departed: bool,
    sweep: Sweep,
    queued: int,
    made: int,
    visits: int,
    undisturbed: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a live context that has not sent.
  pure val initial: State = {
    entry: Gone,
    first: Away,
    second: Away,
    departed: false,
    sweep: Resting,
    queued: 0,
    made: 0,
    visits: 0,
    undisturbed: false,
    seen: contract::initial,
  }

  // fraktor-added: the visit `sender`, to the queue `instance`.
  pure def heldAs(sender: Sender, instance: int): Sender =
    match sender {
      | Away => Away
      | Inside(_) => Inside(instance)
      | Placed(_) => Placed(instance)
    }

  // fraktor-added: 1 for a visit that has not ended.
  pure def isHeld(sender: Sender): int =
    match sender {
      | Away => 0
      | Inside(_) => 1
      | Placed(_) => 1
    }

  // fraktor-added: 1 for a visit that has put nothing into the queue yet.
  pure def isPlacing(sender: Sender): int =
    match sender {
      | Away => 0
      | Inside(_) => 1
      | Placed(_) => 0
    }

  // fraktor-added: the visits that the registered queue counts.
  pure def visitorsOf(entry: Entry): int =
    match entry {
      | Gone => 0
      | Registered(e) => e.visitors
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  pure def entered(s: State): State = {
    pure val visit = s.visits + 1
    pure val instance = match s.entry {
      | Gone => s.made + 1
      | Registered(e) => e.instance
    }
    {
      ...s,
      entry: Registered({ instance: instance, lastVisit: visit, visitors: visitorsOf(s.entry) + 1 }),
      made: instance,
      visits: visit,
      undisturbed: false,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:370
  pure def placed(s: State, held: int): State = {
    pure val reaches = match s.entry {
      | Gone => false
      | Registered(e) => e.instance == held
    }
    { ...s, queued: if (reaches) s.queued + 1 else s.queued, seen: contract::accepts(s.seen) }
  }

  // fraktor-added: the registered queue counts `visitors`.
  pure def counting(s: State, visitors: int): State =
    match s.entry {
      | Gone => s
      | Registered(e) => { ...s, entry: Registered({ ...e, visitors: visitors }) }
    }

  // fraktor-added: one visit fewer. A count of zero stays there.
  pure def left(s: State): State =
    counting(s, if (visitorsOf(s.entry) > 0) visitorsOf(s.entry) - 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:84-92
  pure def forgotten(s: State): State = { ...s, entry: Gone, queued: 0 }

  // fraktor-added: the end of a sweep, which forgets the queue or not.
  pure def finished(s: State, wasDrained: bool, forgets: bool): State = {
    pure val after = if (forgets) forgotten(s) else s
    {
      ...after,
      sweep: Resting,
      undisturbed: false,
      seen: contract::sweeps(s.seen, not(s.departed), wasDrained and s.undisturbed, after.entry != Gone),
    }
  }

  // fraktor-added: the entry is the one that the sweep noted, and nobody visits it.
  pure def isUnchanged(s: State, noted: int): bool =
    match s.entry {
      | Gone => false
      | Registered(e) => e.lastVisit == noted and e.visitors == 0
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:88
  pure def maySweep(s: State): bool = s.departed and s.entry != Gone and visitorsOf(s.entry) == 0

  // fraktor-added: the visit `sender`, if there is one, holds the registered queue.
  pure def holdsTheEntry(s: State, sender: Sender): bool =
    sender == Away or (s.entry != Gone and sender == heldAs(sender, s.made))

  // fraktor-added: what a sweep knows of the queue while it holds no lock.
  pure def sweepKnows(s: State, noted: int): bool = and {
    s.departed,
    s.entry != Gone,
    1 <= noted and noted <= s.visits,
    s.undisturbed iff noted == s.visits,
    noted == s.visits implies (s.first == Away and s.second == Away),
  }

  // fraktor-added: every rule that a step relies on.
  pure def isConsistent(s: State): bool = and {
    match s.entry {
      | Gone => s.queued == 0
      | Registered(e) => and {
        e.instance == s.made,
        e.lastVisit == s.visits,
        e.visitors == isHeld(s.first) + isHeld(s.second),
        1 <= s.made,
      }
    },
    holdsTheEntry(s, s.first),
    holdsTheEntry(s, s.second),
    0 <= s.visits and s.visits <= MAX_SENDS,
    isHeld(s.first) + isHeld(s.second) <= s.visits,
    s.seen.accepted == s.visits - isPlacing(s.first) - isPlacing(s.second),
    0 <= s.queued and s.queued <= s.seen.accepted,
    0 <= s.made and s.made <= s.visits,
    match s.sweep {
      | Resting => not(s.undisturbed)
      | Looking(noted) => sweepKnows(s, noted)
      | Looked(found) => sweepKnows(s, found.noted) and (found.drained and s.undisturbed implies s.queued == 0)
    },
  }

  // fraktor-added: the first state of a replay.
  action start: bool = state' = initial

  // fraktor-added: any state that keeps the invariant. The choices are cut to fit each other, so
  // that every one gives such a state, and each such state comes from its own values.
  action anywhere: bool = {
    nondet visits = 0.to(MAX_SENDS).oneOf()
    nondet isRegistered = Bool.oneOf()
    nondet instance = 1.to(MAX_SENDS).oneOf()
    nondet earlier = 0.to(MAX_SENDS).oneOf()
    nondet waiting = 0.to(MAX_SENDS).oneOf()
    nondet one = Set(Away, Inside(0), Placed(0)).oneOf()
    nondet other = Set(Away, Inside(0), Placed(0)).oneOf()
    nondet hasDeparted = Bool.oneOf()
    nondet stage = Set(Resting, Looking(0), Looked({ noted: 0, drained: false })).oneOf()
    nondet noted = 1.to(MAX_SENDS).oneOf()
    nondet foundDrained = Bool.oneOf()
    val here = isRegistered and visits > 0
    val made = if (here and instance <= visits) instance else if (earlier <= visits and not(here)) earlier else visits
    val first = if (here) heldAs(one, made) else Away
    val second = if (here and isHeld(first) < visits) heldAs(other, made) else Away
    val accepted = visits - isPlacing(first) - isPlacing(second)
    val queued = if (not(here)) 0 else if (waiting <= accepted) waiting else accepted
    val sweeps = and {
      here,
      hasDeparted,
      noted <= visits,
      noted == visits implies (first == Away and second == Away),
      stage != Resting,
    }
    val drained = foundDrained and (noted == visits implies queued == 0)
    state' = {
      entry: if (here) Registered({ instance: made, lastVisit: visits, visitors: isHeld(first) + isHeld(second) })
        else Gone,
      first: first,
      second: second,
      departed: hasDeparted,
      sweep: if (not(sweeps)) Resting
        else if (stage == Looking(0)) Looking(noted)
        else Looked({ noted: noted, drained: drained }),
      queued: queued,
      made: made,
      visits: visits,
      undisturbed: sweeps and noted == visits,
      seen: { accepted: accepted, handedOver: accepted - queued, keptUnused: false, forgotLive: false },
    }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  action enter: bool = all {
    state.first == Away,
    state.visits < MAX_SENDS,
    state' = { ...entered(state), first: Inside(entered(state).made) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  action enterSecond: bool = all {
    state.second == Away,
    state.visits < MAX_SENDS,
    state' = { ...entered(state), second: Inside(entered(state).made) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:370
  action place: bool =
    match state.first {
      | Away => all { false, state' = state }
      | Placed(_) => all { false, state' = state }
      | Inside(held) => state' = { ...placed(state, held), first: Placed(held) }
    }

  // fraktor-added: the visit ends.
  action leave: bool =
    match state.first {
      | Away => all { false, state' = state }
      | Inside(_) => all { false, state' = state }
      | Placed(_) => state' = { ...left(state), first: Away }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:370
  action placeSecond: bool =
    match state.second {
      | Away => all { false, state' = state }
      | Placed(_) => all { false, state' = state }
      | Inside(held) => state' = { ...placed(state, held), second: Placed(held) }
    }

  // fraktor-added: the visit ends.
  action leaveSecond: bool =
    match state.second {
      | Away => all { false, state' = state }
      | Inside(_) => all { false, state' = state }
      | Placed(_) => state' = { ...left(state), second: Away }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:125-130
  action take: bool = all {
    state.queued > 0,
    state' = { ...state, queued: state.queued - 1, seen: contract::handsOver(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-88
  action depart: bool = all {
    not(state.departed),
    state.visits > 0,
    state.first == Away and state.second == Away,
    state' = { ...state, departed: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:101-105
  action startSweep: bool = all {
    state.sweep == Resting,
    maySweep(state),
    state' = { ...state, sweep: Looking(state.visits), undisturbed: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:88
  action passSweep: bool = all {
    state.sweep == Resting,
    not(maySweep(state)),
    state' = state,
  }

  // fraktor-added: the sweep asks the queue whether it holds messages.
  action look: bool =
    match state.sweep {
      | Resting => all { false, state' = state }
      | Looked(_) => all { false, state' = state }
      | Looking(noted) => state' = { ...state, sweep: Looked({ noted: noted, drained: state.queued == 0 }) }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:89
  action finish: bool =
    match state.sweep {
      | Resting => all { false, state' = state }
      | Looking(_) => all { false, state' = state }
      | Looked(found) => state' = finished(state, found.drained, found.drained and isUnchanged(state, found.noted))
    }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    enter, place, leave, enterSecond, placeSecond, leaveSecond, take, depart, startSweep, passSweep, look, finish,
  }

  // fraktor-added: negative control, a sweep forgets a queue that was visited while it looked.
  action mutantFinishIgnoresVisits: bool =
    match state.sweep {
      | Resting => all { false, state' = state }
      | Looking(_) => all { false, state' = state }
      | Looked(found) => state' = finished(state, found.drained, found.drained and visitorsOf(state.entry) == 0)
    }

  // fraktor-added: negative control, a sweep forgets a queue with messages.
  action mutantFinishIgnoresMessages: bool =
    match state.sweep {
      | Resting => all { false, state' = state }
      | Looking(_) => all { false, state' = state }
      | Looked(found) => state' = finished(state, found.drained, isUnchanged(state, found.noted))
    }

  // fraktor-added: negative control, a sweep forgets nothing, as before #2882.
  action mutantFinishKeepsAll: bool =
    match state.sweep {
      | Resting => all { false, state' = state }
      | Looking(_) => all { false, state' = state }
      | Looked(found) => state' = finished(state, found.drained, false)
    }

  // fraktor-added: negative control, a sweep takes up a queue whose visitor has not left.
  action mutantStartSweepIgnoresVisitor: bool = all {
    state.sweep == Resting,
    state.departed and state.entry != Gone,
    state' = { ...state, sweep: Looking(state.visits), undisturbed: true },
  }

  // fraktor-added: negative control, a sweep takes up the queue of a live context.
  action mutantStartSweepIgnoresLife: bool = all {
    state.sweep == Resting,
    state.entry != Gone and visitorsOf(state.entry) == 0,
    state' = { ...state, sweep: Looking(state.visits), undisturbed: true },
  }

  // fraktor-added: negative control, a flag instead of a count, which the first to leave clears.
  action mutantLeaveClearsTheCount: bool =
    match state.first {
      | Away => all { false, state' = state }
      | Inside(_) => all { false, state' = state }
      | Placed(_) => state' = { ...counting(state, 0), first: Away }
    }

  // fraktor-added: the walks of `mutantFinishIgnoresVisits`, with one visit at a time.
  action mutantStepIgnoresVisits: bool =
    any { enter, place, leave, take, depart, startSweep, look, mutantFinishIgnoresVisits }

  // fraktor-added: the walks of `mutantFinishIgnoresMessages`.
  action mutantStepIgnoresMessages: bool = any {
    enter, place, enterSecond, placeSecond, leaveSecond, take, depart, look, leave, startSweep, passSweep, mutantFinishIgnoresMessages,
  }

  // fraktor-added: the walks of `mutantFinishKeepsAll`.
  action mutantStepKeepsAll: bool = any {
    enter, place, enterSecond, placeSecond, leaveSecond, take, depart, look, leave, startSweep, passSweep, mutantFinishKeepsAll,
  }

  // fraktor-added: the walks of `mutantStartSweepIgnoresVisitor`.
  action mutantStepIgnoresVisitor: bool = any {
    enter, place, enterSecond, placeSecond, leaveSecond, take, depart, look, leave, mutantStartSweepIgnoresVisitor, finish,
  }

  // fraktor-added: the walks of `mutantStartSweepIgnoresLife`.
  action mutantStepIgnoresLife: bool = any {
    enter, place, enterSecond, placeSecond, leaveSecond, take, depart, look, leave, mutantStartSweepIgnoresLife, finish,
  }

  // fraktor-added: the walks of `mutantLeaveClearsTheCount`.
  action mutantStepClearsTheCount: bool = any {
    enter, place, enterSecond, placeSecond, leaveSecond, take, depart, look, mutantLeaveClearsTheCount, startSweep, finish,
  }

  // fraktor-added: the rules that the induction needs.
  val consistent: bool = isConsistent(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-133
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.queued),
    consistent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:84-92
  run drainedQueueOfADepartedContextIsForgottenTest = start
    .then(enter).then(place).then(leave).then(take).then(depart)
    .then(startSweep).then(look).then(finish)
    .expect(state.entry == Gone and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  run liveContextKeepsItsQueueTest = start
    .then(enter).then(place).then(leave).then(take).then(passSweep)
    .then(enter).then(place).expect(state.made == 1 and state.queued == 1 and invariant)

  // fraktor-added: the messages of a departed context wait for somebody who takes them.
  run waitingMessageKeepsTheQueueTest = start
    .then(enter).then(place).then(leave).then(depart)
    .then(startSweep).then(look).then(finish)
    .expect(state.entry != Gone and state.queued == 1 and invariant)
    .then(take).expect(state.seen.handedOver == 1 and invariant)

  // fraktor-added: a last destructor of the thread sends while the sweep looks.
  run visitDuringTheLookKeepsTheQueueTest = start
    .then(enter).then(place).then(leave).then(take).then(depart)
    .then(startSweep).then(look).then(enter).then(place).then(leave).then(finish)
    .expect(state.entry != Gone and state.queued == 1 and invariant)

  // fraktor-added: the first visit has ended, and the second is between its lookup and its enqueue.
  run secondVisitorKeepsTheQueueTest = start
    .then(enter).then(place).then(leave).then(take).then(depart)
    .then(enter).then(enterSecond).then(place).then(leave).then(passSweep)
    .then(placeSecond).expect(state.queued == 2 and invariant)

  // fraktor-added: the negative control loses the message of the visit.
  run mutantFinishIgnoresVisitsTest = start
    .then(enter).then(place).then(leave).then(take).then(depart)
    .then(startSweep).then(look).then(enter).then(place).then(leave).then(mutantFinishIgnoresVisits)
    .expect(state.entry == Gone and state.seen.accepted == 2 and state.seen.handedOver == 1 and not(invariant))

  // fraktor-added: the negative control loses the waiting message.
  run mutantFinishIgnoresMessagesTest = start
    .then(enter).then(place).then(leave).then(depart)
    .then(startSweep).then(look).then(mutantFinishIgnoresMessages)
    .expect(state.entry == Gone and state.seen.handedOver == 0 and not(invariant))

  // fraktor-added: the negative control keeps the queue of a context that is gone.
  run mutantFinishKeepsAllTest = start
    .then(enter).then(place).then(leave).then(take).then(depart)
    .then(startSweep).then(look).then(mutantFinishKeepsAll)
    .expect(state.seen.keptUnused and not(invariant))

  // fraktor-added: the negative control forgets the queue that the sender holds.
  run mutantStartSweepIgnoresVisitorTest = start
    .then(enter).then(place).then(leave).then(depart)
    .then(enter).then(mutantStartSweepIgnoresVisitor)
    .expect(state.first == Inside(1) and state.sweep == Looking(2) and not(invariant))

  // fraktor-added: the negative control takes the queue of a live context away.
  run mutantStartSweepIgnoresLifeTest = start
    .then(enter).then(place).then(leave).then(take)
    .then(mutantStartSweepIgnoresLife).then(look).then(finish)
    .expect(state.entry == Gone and state.seen.forgotLive and not(invariant))

  // fraktor-added: the negative control loses the message of the second visitor.
  run mutantLeaveClearsTheCountTest = start
    .then(enter).then(place).then(leave).then(depart)
    .then(enter).then(place).then(enterSecond).then(mutantLeaveClearsTheCount).then(take).then(take)
    .then(startSweep).then(look).then(finish).then(placeSecond)
    .expect(state.entry == Gone and state.seen.accepted == 3 and state.seen.handedOver == 2 and not(invariant))
}

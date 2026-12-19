// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `CondvarQueueCondition`
// (`crates/fraktor-actor-adaptor-std/src/condvar/queue_condition.rs`), the
// standard library's `QueueCondition` (#2176).
//
// Contract (from the port `QueueCondition`):
//   - `enroll` puts the caller among the waiters, in the order they enroll,
//     and returns its ticket; the caller then waits with it.
//   - `signal` reaches the waiter that enrolled first; `signalAll` reaches
//     every waiter enrolled at that moment and no later one.
//   - A signal that reaches a ticket before its wait starts is kept: the wait
//     returns at once.
//   - A timed wait that runs out leaves the waiters, so a later signal goes
//     to the next waiter.
//
// Rust-specific transitions:
//   (1) in-flight / deferred : a signal between `enroll` and the wait stays
//       pending on the ticket (`signalled`).
//   (2) abandoned before completion : a timed wait that expires drops its
//       ticket from the queue before any signal reaches it.
//   (3) re-entry : a woken waiter enrolls again; the earlier broadcast must
//       not reach the new ticket.
//
// Broken modes (negative controls):
//   LoseEarlySignal          : (1) a signal to a ticket not yet waiting is lost
//   WakeNewestFirst          : signal reaches the newest waiter (LIFO)
//   KeepTimedOutTicket       : (2) an expired ticket stays enrolled and swallows a signal
//   BroadcastReachesReEnroll : (3) `signalAll` also reaches a later `enroll`
module std_condvar_queue {
  type Mode =
    | Fixed
    | LoseEarlySignal
    | WakeNewestFirst
    | KeepTimedOutTicket
    | BroadcastReachesReEnroll

  type Phase =
    | Idle
    | Enrolled
    | Waiting
    | Woken
    | TimedOut

  type State = {
    mode: Mode,
    next: int,
    enrolled: List[int],
    signalled: Set[int],
    delivered: Set[int],
    grants: int,
    broadcast: bool,
    phase: int -> Phase,
  }

  pure val TICKETS = Set(0, 1, 2)

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      next: 0,
      enrolled: List(),
      signalled: Set(),
      delivered: Set(),
      grants: 0,
      broadcast: false,
      phase: TICKETS.mapBy(_ => Idle),
    }

  action init = initWith(Fixed)
  action initLoseEarlySignal = initWith(LoseEarlySignal)
  action initWakeNewestFirst = initWith(WakeNewestFirst)
  action initKeepTimedOutTicket = initWith(KeepTimedOutTicket)
  action initBroadcastReachesReEnroll = initWith(BroadcastReachesReEnroll)

  pure def without(list: List[int], t: int): List[int] =
    list.foldl(List(), (acc, e) => if (e == t) acc else acc.append(e))

  // A signal reaching `t`: a waiting ticket wakes, another keeps it pending.
  def reach(st: State, t: int): State =
    if (st.phase.get(t) == Waiting)
      { ...st, phase: st.phase.set(t, Woken), delivered: st.delivered.union(Set(t)) }
    else if (st.mode == LoseEarlySignal and st.phase.get(t) == Enrolled)
      { ...st, delivered: st.delivered.union(Set(t)) }
    else
      { ...st, signalled: st.signalled.union(Set(t)), delivered: st.delivered.union(Set(t)) }

  action enroll = all {
    s.next < 3,
    val t = s.next
    val base = { ...s, next: t + 1, enrolled: s.enrolled.append(t), phase: s.phase.set(t, Enrolled) }
    if (s.mode == BroadcastReachesReEnroll and s.broadcast)
      s' = reach({ ...base, enrolled: s.enrolled }, t)
    else
      s' = base,
  }

  action awaitSignal(t: int): bool = all {
    s.phase.get(t) == Enrolled,
    if (s.signalled.contains(t))
      s' = { ...s, phase: s.phase.set(t, Woken), signalled: s.signalled.exclude(Set(t)) }
    else
      s' = { ...s, phase: s.phase.set(t, Waiting) },
  }

  action awaitFor(t: int): bool = all {
    s.phase.get(t) == Enrolled,
    if (s.signalled.contains(t))
      s' = { ...s, phase: s.phase.set(t, Woken), signalled: s.signalled.exclude(Set(t)) }
    else if (s.mode == KeepTimedOutTicket)
      s' = { ...s, phase: s.phase.set(t, TimedOut) }
    else
      s' = { ...s, phase: s.phase.set(t, TimedOut), enrolled: without(s.enrolled, t) },
  }

  action signal = all {
    s.enrolled.length() > 0,
    val last = s.enrolled.length() - 1
    val t = if (s.mode == WakeNewestFirst) s.enrolled[last] else s.enrolled[0]
    val rest = if (s.mode == WakeNewestFirst) s.enrolled.slice(0, last) else s.enrolled.tail()
    s' = reach({ ...s, enrolled: rest, grants: s.grants + 1 }, t),
  }

  action signalAll = all {
    s.enrolled.length() > 0,
    val reached = s.enrolled.foldl({ ...s, enrolled: List() }, (st, t) => reach(st, t))
    s' = { ...reached, grants: s.grants + s.enrolled.length(), broadcast: true },
  }

  action idle = s' = s

  action step = any {
    enroll,
    nondet t = oneOf(TICKETS)
    any { awaitSignal(t), awaitFor(t) },
    signal,
    signalAll,
    idle,
  }

  // (1) a signal that reached a ticket is never lost.
  val deliveredIsNotLost =
    s.delivered.forall(t => s.phase.get(t) == Woken or s.signalled.contains(t))
  // Waiters are reached in the order they enrolled.
  val reachedInEnrollOrder =
    s.delivered.forall(d => s.enrolled.foldl(true, (ok, e) => ok and e > d))
  // (2) an expired waiter is never reached afterwards.
  val abandonedIsNeverReached =
    s.delivered.forall(t => s.phase.get(t) != TimedOut)
  // (3) every reached ticket was enrolled when a signal was issued for it.
  val reachedOnlyBySignals =
    s.delivered.size() == s.grants
  val wokenWasReached =
    TICKETS.forall(t => s.phase.get(t) == Woken implies s.delivered.contains(t))

  val invariant =
    deliveredIsNotLost
      and reachedInEnrollOrder
      and abandonedIsNeverReached
      and reachedOnlyBySignals
      and wokenWasReached

  run signalReachesEarliestWaiterTest =
    initWith(Fixed)
      .then(enroll)
      .then(enroll)
      .then(awaitSignal(0))
      .then(awaitSignal(1))
      .then(signal)
      .then(signal)
      .expect(s.phase.get(0) == Woken and s.phase.get(1) == Woken and invariant)

  run signalBeforeWaitIsKeptTest =
    initWith(Fixed)
      .then(enroll)
      .then(signal)
      .then(awaitSignal(0))
      .expect(s.phase.get(0) == Woken and invariant)

  run signalledTimedWaitReturnsTest =
    initWith(Fixed)
      .then(enroll)
      .then(signal)
      .then(awaitFor(0))
      .expect(s.phase.get(0) == Woken and invariant)

  run expiredWaiterLeavesQueueTest =
    initWith(Fixed)
      .then(enroll)
      .then(enroll)
      .then(awaitFor(0))
      .then(awaitSignal(1))
      .then(signal)
      .expect(s.phase.get(0) == TimedOut and s.phase.get(1) == Woken and invariant)

  run broadcastSkipsReEnrolledWaiterTest =
    initWith(Fixed)
      .then(enroll)
      .then(awaitSignal(0))
      .then(signalAll)
      .then(enroll)
      .then(awaitFor(1))
      .expect(s.phase.get(0) == Woken and s.phase.get(1) == TimedOut and invariant)

  // Negative controls
  run loseEarlySignalViolatesInvariantTest =
    initWith(LoseEarlySignal)
      .then(enroll)
      .then(signal)
      .then(awaitSignal(0))
      .expect(s.phase.get(0) == Waiting and not(deliveredIsNotLost) and not(invariant))

  run wakeNewestFirstViolatesInvariantTest =
    initWith(WakeNewestFirst)
      .then(enroll)
      .then(enroll)
      .then(awaitSignal(0))
      .then(awaitSignal(1))
      .then(signal)
      .expect(s.phase.get(0) == Waiting and s.phase.get(1) == Woken and not(reachedInEnrollOrder) and not(invariant))

  run keepTimedOutTicketViolatesInvariantTest =
    initWith(KeepTimedOutTicket)
      .then(enroll)
      .then(enroll)
      .then(awaitFor(0))
      .then(awaitSignal(1))
      .then(signal)
      .expect(s.phase.get(1) == Waiting and not(abandonedIsNeverReached) and not(invariant))

  run broadcastReachesReEnrollViolatesInvariantTest =
    initWith(BroadcastReachesReEnroll)
      .then(enroll)
      .then(awaitSignal(0))
      .then(signalAll)
      .then(enroll)
      .then(awaitFor(1))
      .expect(s.phase.get(1) == Woken and not(reachedOnlyBySignals) and not(invariant))
}

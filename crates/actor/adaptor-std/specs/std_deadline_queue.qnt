// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// The reservations of the standard library's deadline timer, and when its
// thread is woken (`crates/actor/adaptor-std/src/deadline_queue.rs`, #2408).
// `std_deadline_timer.qnt` models what a caller of the timer sees; this spec
// models the queue behind it: what a push, a cancel and the timer thread's
// looks do to it, each as one step, since each holds the queue's one lock.
//
// Pekko v2.0.0 keeps an ask's timeout on LightArrayRevolverScheduler
// (actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala):
//   - a task runs once, at or after its time, or is cancelled, never both
//     (TaskHolder.extractTask, executeTask and cancel, L392-422);
//   - the timer thread wakes on every tick, whether or not a task is due, and a
//     cancelled task stays in the wheel until its tick (nextTick, L331-364).
// Deliberate changes: the thread sleeps until the earliest reservation, so a
// push for an earlier time has to wake it, and a cancel takes the reservation
// out at once. Every ask reserves its deadline and nearly every ask is replied,
// so neither a push nor a cancel may cost a wake of the thread unless the push
// comes before what the thread sleeps for.
//
// Rust-specific transitions: a condition variable may wake with no signal, so
// the thread may look at any time; a cancel may come after the decision ran,
// and then finds nothing.
//
// The clock counts abstract instants. The replay uses one millisecond each.
module std_deadline_queue {
  type Phase = Awake | Timed | Forever
  type Key = { at: int, order: int }
  type QueueState = {
    // How many reservations the queue holds.
    waiting: int,
    // The reservations whose decision ran, in the order they ran.
    ran: List[int],
    // How many pushes told their caller to wake the timer thread.
    wakes: int,
    // Until when the timer thread sleeps: `until` counts only while Timed.
    phase: Phase,
    until: int,
  }

  var s: QueueState
  var now: int
  var queue: Set[Key]
  var pushed: int
  var cancelled: Set[int]
  // Wakes for a push that did not come before what the thread slept for.
  var needless: int
  // Whether a decision ran before its time or before an earlier one.
  var misordered: bool

  pure val PUSHES = 4
  pure val LAST = 3

  pure def before(a: Key, b: Key): bool = a.at < b.at or (a.at == b.at and a.order <= b.order)
  pure def earliest(held: Set[Key]): Set[Key] = held.filter(k => held.forall(other => before(k, other)))
  // Whether a push for `at` has to wake a thread that sleeps as `state` says.
  pure def wakesFor(state: QueueState, at: int): bool = match state.phase {
    | Awake => false
    | Timed => at < state.until
    | Forever => true
  }

  action init: bool = all {
    s' = { waiting: 0, ran: [], wakes: 0, phase: Awake, until: 0 },
    now' = 0,
    queue' = Set(),
    pushed' = 0,
    cancelled' = Set(),
    needless' = 0,
    misordered' = false,
  }

  action pushAt(at: int, wakes: bool): bool = all {
    pushed < PUSHES,
    queue' = queue.union(Set({ at: at, order: pushed })),
    pushed' = pushed + 1,
    s' = {
      ...s,
      waiting: s.waiting + 1,
      wakes: s.wakes + (if (wakes) 1 else 0),
      phase: if (wakes) Awake else s.phase,
      until: if (wakes) 0 else s.until,
    },
    needless' = needless + (if (wakes and not(wakesFor(s, at))) 1 else 0),
    now' = now,
    cancelled' = cancelled,
    misordered' = misordered,
  }

  // An ask starts: reserves its deadline `delay` from now.
  action push: bool = {
    nondet delay = 0.to(LAST).oneOf()
    pushAt(now + delay, wakesFor(s, now + delay))
  }

  action cancelOrder(order: int, taken: Set[Key]): bool = all {
    order < pushed,
    queue' = queue.exclude(taken),
    cancelled' = if (queue.exists(k => k.order == order)) cancelled.union(Set(order)) else cancelled,
    s' = { ...s, waiting: s.waiting - taken.size() },
    now' = now,
    pushed' = pushed,
    needless' = needless,
    misordered' = misordered,
  }

  // An ask ends: cancels its reservation, which may have run already.
  action cancel: bool = {
    nondet order = 0.to(PUSHES - 1).oneOf()
    cancelOrder(order, queue.filter(k => k.order == order))
  }

  action runKey(k: Key): bool = all {
    queue' = queue.exclude(Set(k)),
    s' = { ...s, waiting: s.waiting - 1, ran: s.ran.append(k.order), phase: Awake, until: 0 },
    misordered' = (misordered or k.at > now or not(earliest(queue).contains(k))),
    now' = now,
    pushed' = pushed,
    cancelled' = cancelled,
    needless' = needless,
  }

  // The timer thread looks and finds the earliest decision due: it runs it.
  action runDue: bool = {
    nondet due = earliest(queue).filter(k => k.at <= now).oneOf()
    runKey(due)
  }

  // The timer thread looks, finds nothing due, and sleeps until the earliest
  // reservation, or until a push wakes it.
  action fallAsleep: bool = all {
    queue.forall(k => k.at > now),
    s' = if (queue == Set()) { ...s, phase: Forever, until: 0 }
      else { ...s, phase: Timed, until: earliest(queue).fold(0, (_, k) => k.at) },
    now' = now,
    queue' = queue,
    pushed' = pushed,
    cancelled' = cancelled,
    needless' = needless,
    misordered' = misordered,
  }

  action pass: bool = all {
    now < LAST,
    now' = now + 1,
    s' = s,
    queue' = queue,
    pushed' = pushed,
    cancelled' = cancelled,
    needless' = needless,
    misordered' = misordered,
  }

  action step: bool = any { push, cancel, runDue, fallAsleep, pass }

  // The thread never sleeps past a reservation.
  val neverOversleeps: bool = and {
    s.phase == Forever implies queue == Set(),
    s.phase == Timed implies queue.forall(k => s.until <= k.at),
  }

  // Each reservation waits, ran or was cancelled, and only one of them.
  val eachOnce: bool = and {
    s.waiting == queue.size(),
    s.ran.length() == ranOrders.size(),
    ranOrders.intersect(cancelled) == Set(),
    queue.forall(k => not(ranOrders.contains(k.order)) and not(cancelled.contains(k.order))),
    pushed == s.waiting + s.ran.length() + cancelled.size(),
  }
  val ranOrders: Set[int] = s.ran.indices().map(i => s.ran[i])

  val invariant: bool = neverOversleeps and eachOnce and needless == 0 and not(misordered)

  // Broken versions, not connected to `step`.

  // A push never wakes the thread, which sleeps past an earlier deadline.
  action pushWithoutWake: bool = {
    nondet delay = 0.to(LAST).oneOf()
    pushAt(now + delay, false)
  }
  // Every push wakes a thread that sleeps, as if each ask came first.
  action pushAlwaysWakes: bool = {
    nondet delay = 0.to(LAST).oneOf()
    pushAt(now + delay, s.phase != Awake)
  }
  // A cancel forgets to take the reservation out.
  action cancelLeavesEntry: bool = {
    nondet order = 0.to(PUSHES - 1).oneOf()
    cancelOrder(order, Set())
  }

  action stepWithoutWake: bool = any { pushWithoutWake, cancel, runDue, fallAsleep, pass }
  action stepAlwaysWakes: bool = any { pushAlwaysWakes, cancel, runDue, fallAsleep, pass }
  action stepCancelLeavesEntry: bool = any { push, cancelLeavesEntry, runDue, fallAsleep, pass }

  run repliedAskLeavesNothingTest = init
    .then(fallAsleep)
    .then(pushAt(3, wakesFor(s, 3))).expect(s.wakes == 1 and s.phase == Awake)
    .then(fallAsleep).expect(s.phase == Timed and s.until == 3)
    .then(cancelOrder(0, queue)).expect(s.waiting == 0 and invariant)
    .then(pushAt(3, wakesFor(s, 3))).expect(s.wakes == 1 and s.waiting == 1 and invariant)

  run earlierDeadlineWakesTest = init
    .then(pushAt(3, wakesFor(s, 3)))
    .then(fallAsleep)
    .then(pushAt(1, wakesFor(s, 1))).expect(s.wakes == 1 and s.phase == Awake and invariant)
    .then(fallAsleep).expect(s.until == 1 and invariant)
    .then(pass)
    .then(runDue).expect(s.ran == [1] and invariant)
    .then(cancel).expect(invariant)

  run sameInstantKeepsOrderTest = init
    .then(pushAt(0, false))
    .then(pushAt(0, false))
    .then(runDue).then(runDue).expect(s.ran == [0, 1] and invariant)
    .then(fallAsleep).expect(s.phase == Forever and invariant)

  run pushWithoutWakeViolatesInvariantTest = init
    .then(fallAsleep)
    .then(pushWithoutWake).expect(not(neverOversleeps) and not(invariant))

  run pushAlwaysWakesViolatesInvariantTest = init
    .then(pushAt(1, false))
    .then(fallAsleep)
    .then(pushAt(2, s.phase != Awake)).expect(needless == 1 and not(invariant))

  run cancelLeavesEntryViolatesInvariantTest = init
    .then(pushAt(1, false))
    .then(cancelOrder(0, Set())).expect(s.waiting == 1 and not(eachOnce) and not(invariant))
}

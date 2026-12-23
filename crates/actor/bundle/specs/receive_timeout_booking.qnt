// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// The one task a system holds on its scheduler to look at the receive timeouts
// of the actors that run on threads, in a system that nobody drives (#36).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor:
// - setTimeout, turnOff: dungeon/ReceiveTimeout.scala:56-78 and 95-102. Each
//   actor books its own task with `scheduleOnce` and cancels it.
// - place, taskComes: LightArrayRevolverScheduler.scala:181-186 (`scheduleOnce`),
//   285-305 (`checkQueue`) and 331-363 (`nextTick`), on the timer thread.
// - stopActor: dungeon/FaultHandling.scala:181-182 (`terminate`), where a cell
//   that stops cancels its task. The message that makes it stop is handled
//   first, and the check after it (ActorCell.scala:568-585) books again: also
//   when the timeout was handed over and has not arrived, since only the
//   handler of the `ReceiveTimeout` turns it off here.
// - look, deliver: LightArrayRevolverScheduler.scala:403-414 (`executeTask`)
//   hands the send to the dispatcher of the actor, which runs it later
//   (Scheduler.scala:355-359). `cancel` does nothing from then on, so the
//   message comes though the actor turned its timeout off meanwhile (#2493).
//
// What differs from Pekko on purpose:
// - `at`, `token`, `kept` and the action `look` have no counterpart in Pekko,
//   where every actor has a task of its own. Here the executor holds an index
//   of the deadlines, since a system without threads has no scheduler thread
//   to judge them, and one task for the whole system looks at that index at
//   the earliest deadline. One place judges a deadline in every system.
// - `token` is needed because the booking is changed under the executor's lock
//   and the scheduler is called outside it: a task that was replaced can still
//   come, and a thread can come back late with the task it made.
// - `otherRun` has no counterpart: a run on a thread also sends what is due
//   before it handles a message.
// - `place` files a task at the tick of the deadline itself, where `checkQueue`
//   counts a delay from the next boundary. A look after a boundary could not
//   reach the boundary after it with a delay, so the next actor would get its
//   timeout a tick later than in Pekko, which booked it when the actor set it.
// None of these shows: a timeout comes at the tick it comes at in Pekko.
//
// Time is counted in half ticks, so a reading can fall between two boundaries.
// The order of the messages of one actor is modelled in receive_timeout.qnt,
// and a replaced clock in executor_timer_deadline.qnt.
//
// | spec | Rust |
// |---|---|
// | `setTimeout` | `check_receive_timeout` under the lock, with `request_look_for` |
// | `place` | `book_look` up to the return of `schedule_once` |
// | `keep` | the rest of `book_look`, with `ReceiveTimeoutBooking::keep` |
// | `taskComes` | `LookTask::run`, with `ReceiveTimeoutBooking::come` |
// | `look` | one step of `look_at_receive_timeouts`, up to the hand-over |
// | `deliver` | the task that `send_receive_timeout` hands to the dispatcher |
// | `otherRun` | `fire_due_timers` in `run_ticket` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the
// in-flight states are a thread in `Noted` and in `Placed`, between the lock
// and the scheduler, and a message in `handed`, between the scheduler's thread
// and the mailbox. A task holds the system weakly and a dropped one has no
// effect here. The scheduler wakes its thread inside `place`, outside every
// lock, where the replay holds the thread.
module receive_timeout_booking {
  pure val Actors = Set(0, 1)
  // The scheduler's own thread. The actors run on threads 0 and 1.
  pure val SCHEDULER = 2
  pure val Threads = Set(0, 1, 2)
  pure val TICK = 2
  pure val NONE = -1

  type Phase = Idle | Looking | Noted({ token: int, at: int, replaced: int }) | Placed(int)
  type Task = { token: int, due: int }
  type Action =
    Init | SetTimeout({ actor: int, delay: int }) | TurnOff({ actor: int }) | StopActor({ actor: int })
    | Place | Keep({ thread: int }) | TaskComes | Look | OtherRun | Deliver({ actor: int })
    | Advance({ by: int }) | Rest
  type State = {
    now: int,
    alive: int -> bool,
    // The timeout each actor has set, in ticks. It outlives its deadline.
    setting: int -> int,
    // The actors that stop once their thread is back from a booking.
    stopping: Set[int],
    // The deadline each actor waits for, which is its row in the index.
    deadline: int -> int,
    // The sends that each dispatcher was given and has not run yet.
    handed: int -> int,
    // The `ReceiveTimeout` messages put in each mailbox.
    sent: int -> int,
    // The booking: when it comes, its token, and the token of the kept task.
    at: int,
    token: int,
    kept: int,
    wheel: Set[Task],
    phase: int -> Phase,
    sentEarly: bool,
    sentToStopped: bool,
  }
  var s: State
  var last: Action

  pure def boundary(at: int): int = (at + TICK - 1) / TICK * TICK

  // A task goes to the tick of its deadline, however late it is placed.
  pure def placedAt(at: int, now: int): int = at

  pure def covers(st: State, deadline: int): bool = st.at != NONE and st.at <= deadline

  pure def isDue(st: State, actor: int, reading: int): bool =
    st.deadline.get(actor) != NONE and st.deadline.get(actor) <= reading

  pure def anyDue(st: State, reading: int): bool = Actors.exists(a => isDue(st, a, reading))

  // Books a look at `deadline` from `thread`, unless the booked one covers it.
  pure def note(st: State, thread: int, deadline: int): State =
    if (covers(st, deadline)) { ...st, phase: st.phase.set(thread, Idle) }
    else {
      ...st,
      at: deadline, token: st.token + 1, kept: NONE,
      phase: st.phase.set(thread, Noted({ token: st.token + 1, at: deadline, replaced: st.kept })),
    }

  pure def handOverDue(st: State, reading: int): State = {
    val due = Actors.filter(a => isDue(st, a, reading))
    {
      ...st,
      deadline: Actors.mapBy(a => if (due.contains(a)) NONE else st.deadline.get(a)),
      handed: Actors.mapBy(a => st.handed.get(a) + (if (due.contains(a)) 1 else 0)),
      sentEarly: st.sentEarly or due.exists(a => st.deadline.get(a) > st.now),
      sentToStopped: st.sentToStopped or due.exists(a => not(st.alive.get(a))),
    }
  }

  pure def earliest(st: State): int =
    Actors.fold(NONE, (first, a) => {
      val deadline = st.deadline.get(a)
      if (deadline != NONE and (first == NONE or deadline < first)) deadline else first
    })

  pure def isNoted(st: State, thread: int): bool =
    match st.phase.get(thread) { | Noted(_) => true | _ => false }
  pure def isPlaced(st: State, thread: int): bool =
    match st.phase.get(thread) { | Placed(_) => true | _ => false }

  val taskIsDue = s.wheel.exists(t => t.due <= s.now)
  // An actor handles a message only after its run has sent what is due.
  def canRun(actor: int): bool =
    s.alive.get(actor) and s.phase.get(actor) == Idle and not(anyDue(s, s.now))

  action init = all {
    s' = {
      now: 0,
      alive: Actors.mapBy(_ => true),
      setting: Actors.mapBy(_ => NONE),
      stopping: Set(),
      deadline: Actors.mapBy(_ => NONE),
      handed: Actors.mapBy(_ => 0),
      sent: Actors.mapBy(_ => 0),
      at: NONE, token: 0, kept: NONE,
      wheel: Set(),
      phase: Threads.mapBy(_ => Idle),
      sentEarly: false, sentToStopped: false,
    },
    last' = Init,
  }

  // A handler sets a timeout of `delay` ticks, and the check after it books.
  action setTimeout(actor: int, delay: int): bool = {
    val deadline = boundary(s.now) + delay * TICK
    val moved = { ...s, setting: s.setting.set(actor, delay), deadline: s.deadline.set(actor, deadline) }
    all {
      canRun(actor),
      s' = note(moved, actor, deadline),
      last' = SetTimeout({ actor: actor, delay: delay }),
    }
  }

  // The booked look stays. It finds nothing due and books the next one.
  action turnOff(actor: int): bool = all {
    canRun(actor),
    s' = { ...s, setting: s.setting.set(actor, NONE), deadline: s.deadline.set(actor, NONE) },
    last' = TurnOff({ actor: actor }),
  }

  pure def stopped(st: State, actor: int): State = {
    val left = NONE
    {
      ...st,
      alive: st.alive.set(actor, false), stopping: st.stopping.exclude(Set(actor)),
      setting: st.setting.set(actor, NONE), deadline: st.deadline.set(actor, left),
    }
  }

  // The check after the message that stops the actor books its timeout again.
  // The actor stops once its thread is back from that.
  action stopActor(actor: int): bool = {
    val timeout = s.setting.get(actor)
    val deadline = boundary(s.now) + timeout * TICK
    val checked = if (timeout == NONE) s else note({ ...s, deadline: s.deadline.set(actor, deadline) }, actor, deadline)
    all {
      canRun(actor),
      s' = if (isNoted(checked, actor)) { ...checked, stopping: s.stopping.union(Set(actor)) }
        else stopped(checked, actor),
      last' = StopActor({ actor: actor }),
    }
  }

  // Outside the lock: cancels the replaced task and schedules the new one.
  action place(thread: int): bool = match s.phase.get(thread) {
    | Noted(look) => all {
      s' = {
        ...s,
        wheel: s.wheel.filter(t => t.token != look.replaced)
          .union(Set({ token: look.token, due: placedAt(look.at, s.now) })),
        phase: s.phase.set(thread, Placed(look.token)),
      },
      last' = Place,
    }
    | _ => all { false, s' = s, last' = last }
  }

  // Back under the lock: keeps the task, or cancels it when its look has come
  // or was replaced meanwhile.
  action keep(thread: int): bool = match s.phase.get(thread) {
    | Placed(token) => {
      val back = { ...s, phase: s.phase.set(thread, Idle) }
      val idle = if (s.stopping.contains(thread)) stopped(back, thread) else back
      all {
        s' = if (s.token == token and s.at != NONE) { ...idle, kept: token }
          else { ...idle, wheel: s.wheel.filter(t => t.token != token) },
        last' = Keep({ thread: thread }),
      }
    }
    | _ => all { false, s' = s, last' = last }
  }

  // The scheduler's thread runs the tasks that are due, one after another. A
  // task that was replaced does nothing.
  action taskComes = {
    val due = s.wheel.filter(t => t.due <= s.now)
    val first = due.fold({ token: NONE, due: NONE }, (found, t) =>
      if (found.token == NONE or t.due < found.due or (t.due == found.due and t.token < found.token)) t else found)
    val rest = { ...s, wheel: s.wheel.exclude(Set(first)) }
    all {
      s.phase.get(SCHEDULER) == Idle,
      taskIsDue,
      s' = if (s.at != NONE and first.token == s.token)
          { ...rest, at: NONE, kept: NONE, phase: s.phase.set(SCHEDULER, Looking) }
        else rest,
      last' = TaskComes,
    }
  }

  // Hands over what is due. Another thread can book between that and the look at
  // the next deadline, which is one section with its booking.
  action look = {
    val reading = s.now
    val first = earliest(s)
    all {
      s.phase.get(SCHEDULER) == Looking,
      s' = if (anyDue(s, reading)) handOverDue(s, reading)
        else if (first == NONE) { ...s, phase: s.phase.set(SCHEDULER, Idle) }
        else note(s, SCHEDULER, first),
      last' = Look,
    }
  }

  def canDeliver(actor: int): bool =
    s.handed.get(actor) > 0 and (canRun(actor) or not(s.alive.get(actor)))

  // The dispatcher puts the message in the mailbox, and the actor turns its
  // timeout off as it handles it. A stopped actor has no mailbox any more.
  action deliver(actor: int): bool = {
    val arrives = s.alive.get(actor)
    val rest = { ...s, handed: s.handed.set(actor, s.handed.get(actor) - 1) }
    all {
      canDeliver(actor),
      s' = if (arrives) {
          ...rest,
          setting: s.setting.set(actor, NONE), deadline: s.deadline.set(actor, NONE),
          sent: s.sent.set(actor, s.sent.get(actor) + 1),
        }
        else rest,
      last' = Deliver({ actor: actor }),
    }
  }

  // The run of any other actor hands over what is due before it handles a
  // message.
  action otherRun = all {
    anyDue(s, s.now),
    s' = handOverDue(s, s.now),
    last' = OtherRun,
  }

  // The scheduler's thread does not fall behind while it is free.
  action advance(by: int): bool = all {
    not(taskIsDue) or s.phase.get(SCHEDULER) != Idle,
    s' = { ...s, now: s.now + by },
    last' = Advance({ by: by }),
  }

  action step = {
    nondet actor = Actors.oneOf()
    nondet thread = Threads.oneOf()
    nondet delay = Set(1, 2, 5).oneOf()
    nondet by = Set(1, 3).oneOf()
    any {
      setTimeout(actor, delay),
      turnOff(actor),
      stopActor(actor),
      place(thread),
      keep(thread),
      taskComes,
      look,
      deliver(actor),
      otherRun,
      advance(by),
    }
  }

  // The rest of a step the real system makes in one go, up to the point where
  // the replay holds the thread that booked.
  val isSettled = and {
    not(Threads.exists(t => isNoted(s, t))),
    s.phase.get(SCHEDULER) != Looking,
    not(taskIsDue and s.phase.get(SCHEDULER) == Idle),
  }

  action settle =
    if (isNoted(s, 0)) place(0)
    else if (isNoted(s, 1)) place(1)
    else if (isNoted(s, SCHEDULER)) place(SCHEDULER)
    else if (s.phase.get(SCHEDULER) == Looking) look
    else if (not(isSettled)) taskComes
    else rest

  action rest = all { s' = s, last' = Rest }

  // The interleavings the replay can make on the real system.
  action replayStep =
    if (not(isSettled)) settle
    else if (anyDue(s, s.now)) {
      nondet by = Set(1, 3).oneOf()
      any { otherRun, keep(SCHEDULER), advance(by) }
    } else {
      nondet delay = Set(1, 2, 5).oneOf()
      nondet by = Set(1, 3).oneOf()
      any {
        setTimeout(0, delay),
        setTimeout(1, delay),
        turnOff(0),
        turnOff(1),
        { nondet actor = Actors.oneOf() stopActor(actor) },
        deliver(0),
        deliver(1),
        keep(0),
        keep(1),
        keep(SCHEDULER),
        advance(by),
        advance(by),
      }
    }

  // A deadline is never left without a look that comes by then.
  val everyDeadlineIsCovered = Actors.forall(a => or {
    s.deadline.get(a) == NONE,
    s.phase.get(SCHEDULER) == Looking,
    covers(s, s.deadline.get(a)),
  })

  // A booked look has a task, or a thread that is about to schedule it.
  val everyBookingHasATask = or {
    s.at == NONE,
    s.wheel.exists(t => t.token == s.token),
    Threads.exists(thread => match s.phase.get(thread) {
      | Noted(look) => look.token == s.token
      | _ => false
    }),
  }

  // A replaced task is left only for the thread that is about to cancel it.
  // So the looks do not add up.
  val everyTaskIsCurrentOrLeaves = s.wheel.forall(t => or {
    t.token == s.token,
    Threads.exists(thread => match s.phase.get(thread) {
      | Noted(look) => look.replaced == t.token
      | Placed(token) => token == t.token
      | _ => false
    }),
  })

  // The look at a deadline comes at the tick of the deadline, however long a
  // thread stands between the lock and the scheduler.
  val onTime = Actors.forall(a => {
    val deadline = s.deadline.get(a)
    or {
      deadline == NONE,
      s.phase.get(SCHEDULER) == Looking,
      s.wheel.exists(t => t.token == s.token and t.due <= deadline),
      Threads.exists(thread => match s.phase.get(thread) {
        | Noted(look) => look.token == s.token and look.at <= deadline
        | _ => false
      }),
    }
  })

  val invariant = and {
    everyDeadlineIsCovered,
    everyBookingHasATask,
    everyTaskIsCurrentOrLeaves,
    onTime,
    not(s.sentEarly),
    not(s.sentToStopped),
  }

  action release(thread: int): bool = if (isPlaced(s, thread)) keep(thread) else rest

  // Lets the dispatcher of `actor` run a send, if it was given one.
  action receive(actor: int): bool = if (canDeliver(actor)) deliver(actor) else rest

  // An idle actor gets its timeout, once.
  run idleActorTest =
    init.then(setTimeout(0, 2)).then(settle).then(release(0))
      .then(advance(3)).then(advance(1)).then(4.reps(_ => settle))
      .then(advance(3)).then(4.reps(_ => settle))
      .expect(s.handed == Map(0 -> 1, 1 -> 0) and s.sent == Map(0 -> 0, 1 -> 0))
      .then(receive(0))
      .expect(s.sent == Map(0 -> 1, 1 -> 0) and s.at == NONE and invariant)

  // An earlier deadline does not wait for the look at a later one.
  run earlierDeadlineTest =
    init.then(setTimeout(1, 5)).then(settle).then(release(1))
      .then(setTimeout(0, 1)).then(settle).then(release(0))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(receive(0))
      .expect(s.sent == Map(0 -> 1, 1 -> 0) and invariant)

  // The look at an earlier deadline books the later one.
  run laterDeadlineTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0)).then(setTimeout(1, 2))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(release(SCHEDULER))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(receive(1)).then(receive(0))
      .expect(s.sent == Map(0 -> 1, 1 -> 1) and invariant)

  // An actor sets an earlier deadline while the scheduler's thread is between
  // the lock and the task it books for a later one.
  run earlierDeadlineWhileBookingAgainTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0)).then(setTimeout(1, 5))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(receive(0))
      .then(setTimeout(0, 1)).then(settle).then(release(0)).then(release(SCHEDULER))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(receive(0))
      .expect(s.sent == Map(0 -> 2, 1 -> 0) and invariant)

  // A replaced task comes before its thread is back to cancel it, at the same
  // tick as the present one. One of them looks and books the next look.
  run replacedTaskComesTest =
    init.then(setTimeout(0, 2)).then(settle).then(setTimeout(1, 1)).then(settle).then(release(1))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(release(SCHEDULER))
      .then(receive(1)).then(setTimeout(1, 5)).then(advance(1)).then(advance(1)).then(6.reps(_ => settle))
      .expect(s.handed == Map(0 -> 1, 1 -> 0) and s.sent == Map(0 -> 0, 1 -> 1) and isPlaced(s, SCHEDULER) and invariant)
      .then(release(SCHEDULER)).then(4.reps(_ => settle))
      .expect(not(isPlaced(s, SCHEDULER)) and s.at == 12 and invariant)

  run stoppedActorTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0)).then(stopActor(0))
      .then(advance(3)).then(4.reps(_ => settle))
      .expect(s.handed == Map(0 -> 0, 1 -> 0) and s.sent == Map(0 -> 0, 1 -> 0) and invariant)

  // The look at a deadline that was turned off sends nothing early.
  run earlyLookTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0)).then(setTimeout(1, 5)).then(turnOff(0))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle))
      .expect(s.handed == Map(0 -> 0, 1 -> 0) and s.sent == Map(0 -> 0, 1 -> 0) and invariant)

  // Two deadlines one tick apart, with a look between two boundaries.
  run adjacentDeadlinesTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0)).then(setTimeout(1, 2))
      .then(advance(3)).then(4.reps(_ => settle)).then(release(SCHEDULER)).then(receive(0))
      .expect(s.sent == Map(0 -> 1, 1 -> 0) and invariant)
      .then(advance(1)).then(4.reps(_ => settle)).then(receive(1))
      .expect(s.sent == Map(0 -> 1, 1 -> 1) and invariant)

  // The run of another actor sends a deadline while the scheduler's thread is
  // still booking the look at it. That look then finds nothing.
  run otherRunTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0)).then(setTimeout(1, 2))
      .then(advance(3)).then(5.reps(_ => settle))
      .then(advance(1)).then(otherRun).then(receive(0)).then(receive(1))
      .expect(s.sent == Map(0 -> 1, 1 -> 1) and isPlaced(s, SCHEDULER))
      .then(release(SCHEDULER)).then(4.reps(_ => settle))
      .expect(s.sent == Map(0 -> 1, 1 -> 1) and s.at == NONE and invariant)

  // A send that waits on its dispatcher holds up nothing: the scheduler's
  // thread hands over the next timeout, and that one arrives first.
  run waitingSendTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0)).then(setTimeout(1, 2))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(release(SCHEDULER))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(receive(1))
      .expect(s.handed == Map(0 -> 1, 1 -> 0) and s.sent == Map(0 -> 0, 1 -> 1) and invariant)
      .then(receive(0))
      .expect(s.sent == Map(0 -> 1, 1 -> 1) and invariant)

  // The actor turns its timeout off after the hand-over. The message comes.
  run turnedOffAfterHandOverTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(turnOff(0)).then(receive(0))
      .expect(s.sent == Map(0 -> 1, 1 -> 0) and invariant)

  // The actor stops after the hand-over. The message goes to dead letters.
  run stoppedAfterHandOverTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(stopActor(0))
      .then(settle).then(release(0)).then(receive(0))
      .expect(s.handed == Map(0 -> 0, 1 -> 0) and s.sent == Map(0 -> 0, 1 -> 0) and invariant)

  // The look that a stopping actor booked covers a later deadline of another.
  run stoppedActorLeavesItsLookTest =
    init.then(setTimeout(0, 1)).then(settle).then(release(0))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(stopActor(0))
      .then(settle).then(release(0)).then(setTimeout(1, 2))
      .expect(s.phase.get(1) == Idle and s.at == 4 and invariant)
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(release(SCHEDULER))
      .then(advance(1)).then(advance(1)).then(4.reps(_ => settle)).then(receive(1))
      .expect(s.sent == Map(0 -> 0, 1 -> 1) and invariant)
}

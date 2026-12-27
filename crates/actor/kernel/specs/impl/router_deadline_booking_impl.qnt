// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// The tasks a system holds on its scheduler for the deadlines of its
// scatter-gather and tail-chopping routers: a system whose default dispatcher
// has threads (#2409), and one that its caller drives by hand (#2635).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
// - arm: pattern/AskSupport.scala:727-741 (`PromiseActorRef.apply`, for the ask
//   of each scatter-gather routee) and routing/TailChopping.scala:91-106 (the
//   interval and `within`). Each deadline books its own task.
// - expiry with a deadline of its own: actor/Scheduler.scala:87-91, which books
//   the next interval after each one.
// - reply: AskSupport.scala:615-630 (`!`, the reply wins until the expiry runs)
//   and 742-745, TailChopping.scala:108-112, which cancel the task.
// - place, taskComes: actor/LightArrayRevolverScheduler.scala:181-186
//   (`scheduleOnce`), 285-305 (`checkQueue`) and 331-370 (`nextTick`).
// - the thread of an expiry: AskSupport.scala:727 (`parasitic`, the scheduler's
//   thread) and TailChopping.scala:202-204, 296-298 (the router's dispatcher).
// - refusal: LightArrayRevolverScheduler.scala:403-413 (`executeTask`), which
//   reports a task that its execution context refuses and drops it.
//
// What differs from Pekko:
// - `row` has no counterpart: a deadline of the original is its task. The
//   executor also keeps the expiry under a key, and whoever takes it out of
//   there ends the deadline. The states `Noted` and `Placed` come from it. The
//   differences for the actor code are none.
// - Pekko's wheel always has a thread. In a system driven by hand the wheel
//   waits for `drive`, which runs each expiry on the thread that drives
//   (docs/pekko-differences/1913-no-std-execution-context.yaml).
// - A deadline that the scheduler refuses is never set, so the model has none
//   (docs/pekko-differences/2597-router-deadline-refused.yaml).
//
// Request 0 has one deadline, as the ask of a scatter-gather routee. Request 1
// has those of tail chopping, and its first expiry sets another one, as the
// interval does. Which routee is asked, and who wins, is modelled in
// tail_chopping_router.qnt and temporary_reply.qnt. Time is counted in half
// ticks.
//
// | spec | Rust |
// |---|---|
// | `arm` | `schedule_router_deadline` up to the end of its first section |
// | `place` | `Scheduler::schedule_once` in `schedule_router_deadline` |
// | `keep` | the last section of `schedule_router_deadline` |
// | `taskComes` | `RouterDeadlineTask::run` |
// | `runJob` | `expire_router_deadline` on a thread of the router's dispatcher |
// | `reply` | `cancel_scatter_gather_timeout` |
// | `otherRun` | `fire_due_timers` in `run_ticket` |
// | `armByHand` | all of `schedule_router_deadline` on the caller's thread |
// | `drive` | `ActorSystem::run_until_idle` of a system without threads |
// | `refuse` | a `DispatcherExecutor` that returns `RejectedExecution` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the
// in-flight states are a thread in `Noted` and in `Placed`, and the queued
// `jobs`. An expiry that sets a deadline is the reentrant callback. A job that
// finds its row gone does nothing. The start of the system gives the scheduler
// its thread and has no step here: a task waits for it in the queue. The
// interleavings inside `schedule_router_deadline` are those of the system on
// threads, so that of the caller who drives makes each deadline in one step.
module router_deadline_booking {
  pure val Requests = Set(0, 1)
  // The threads that ask through a router, of the router's dispatcher, and of
  // the scheduler.
  pure val ASKER = 0
  pure val POOL = 1
  pure val SCHEDULER = 2
  pure val Threads = Set(0, 1, 2)
  pure val TICK = 2
  pure val INTERVAL = 2 * TICK
  pure val NONE = -1

  type Phase = Idle | Noted({ id: int, delay: int }) | Placed(int)
  type Task = { id: int, due: int }
  type Row = { id: int, deadline: int }
  type Action =
    Init({ byHand: bool }) | Arm({ request: int, delay: int }) | Reply({ request: int }) | Place | Keep({ thread: int })
    | TaskComes | RunJob | Drive | OtherRun | Refuse({ refuses: bool }) | Advance({ by: int }) | Rest
  type State = {
    // Whether the caller drives the system, which then has no threads.
    byHand: bool,
    now: int,
    // The deadline of each request that has not ended. Without one, NONE.
    row: int -> Row,
    // How many more deadlines the expiries of a request set.
    left: int -> int,
    nextId: int,
    wheel: Set[Task],
    phase: int -> Phase,
    // The tasks the router's dispatcher has not run, and whether it refuses.
    jobs: List[int],
    refuses: bool,
    // How the deadlines of each request ended.
    set: int -> int,
    expired: int -> int,
    answered: int -> int,
    lost: int -> int,
    // Whether time passed while a thread was between the lock and the scheduler.
    delayed: bool,
    expiredEarly: bool,
    expiredElsewhere: bool,
  }
  var s: State
  var last: Action

  // A delay counts from the next tick boundary.
  pure def boundary(at: int): int = (at + TICK - 1) / TICK * TICK

  pure def pending(st: State, request: int): bool = st.row.get(request).id != NONE
  pure def isIdle(st: State, thread: int): bool = st.phase.get(thread) == Idle
  pure def isNoted(st: State, thread: int): bool = match st.phase.get(thread) {
    | Noted(_) => true
    | _ => false
  }
  pure def isPlaced(st: State, thread: int): bool = match st.phase.get(thread) {
    | Placed(_) => true
    | _ => false
  }
  pure def requestsOf(st: State, id: int): Set[int] = Requests.filter(r => st.row.get(r).id == id)

  pure def add(count: int -> int, request: int): int -> int = count.set(request, count.get(request) + 1)

  // Under the lock: keeps the expiry. The thread then schedules its task.
  pure def withDeadline(st: State, request: int, thread: int, delay: int): State = {
    ...st,
    row: st.row.set(request, { id: st.nextId, deadline: st.now + delay }),
    nextId: st.nextId + 1,
    set: st.set.add(request),
    phase: st.phase.set(thread, Noted({ id: st.nextId, delay: delay })),
  }

  // The same with its task on the wheel, as one step of the caller.
  pure def withTask(st: State, request: int, delay: int): State = {
    ...withDeadline(st, request, ASKER, delay),
    phase: st.phase,
    wheel: st.wheel.union(Set({ id: st.nextId, due: boundary(st.now + delay) })),
  }

  pure def withoutRow(st: State, request: int): State =
    { ...st, row: st.row.set(request, { id: NONE, deadline: NONE }) }

  // The caller of a system driven by hand is ASKER.
  pure def threadOf(st: State, request: int): int =
    if (st.byHand) ASKER else if (request == 0) SCHEDULER else POOL

  // Takes the row of `request` and runs its expiry on `thread`.
  pure def expire(st: State, request: int, thread: int): State = {
    val ended = {
      ...withoutRow(st, request),
      expired: st.expired.add(request),
      expiredEarly: st.expiredEarly or st.row.get(request).deadline > st.now,
      expiredElsewhere: st.expiredElsewhere or thread != threadOf(st, request),
    }
    val again = { ...ended, left: st.left.set(request, st.left.get(request) - 1) }
    if (st.left.get(request) == 0) ended
    else if (st.byHand) withTask(again, request, INTERVAL)
    else withDeadline(again, request, thread, INTERVAL)
  }

  // The first task that is due, which has the id NONE when there is none.
  pure def firstDue(st: State): Task =
    st.wheel.filter(t => t.due <= st.now).fold({ id: NONE, due: NONE }, (found, t) =>
      if (found.id == NONE or t.due < found.due or (t.due == found.due and t.id < found.id)) t else found)

  // Runs the first task that is due on the thread that drives the system.
  pure def driveOnce(st: State): State = {
    val first = firstDue(st)
    if (first.id == NONE) st
    else requestsOf(st, first.id).fold({ ...st, wheel: st.wheel.exclude(Set(first)) }, (at, r) => expire(at, r, ASKER))
  }

  // The scheduler's thread has a task to run.
  val taskIsDue = not(s.byHand) and s.wheel.exists(t => t.due <= s.now)

  action start(byHand: bool): bool = all {
    s' = {
      byHand: byHand,
      now: 0,
      row: Requests.mapBy(_ => { id: NONE, deadline: NONE }),
      left: Requests.mapBy(_ => 0),
      nextId: 0,
      wheel: Set(),
      phase: Threads.mapBy(_ => Idle),
      jobs: [], refuses: false,
      set: Requests.mapBy(_ => 0),
      expired: Requests.mapBy(_ => 0),
      answered: Requests.mapBy(_ => 0),
      lost: Requests.mapBy(_ => 0),
      delayed: false, expiredEarly: false, expiredElsewhere: false,
    },
    last' = Init({ byHand: byHand }),
  }

  action onThreads = start(false)
  action driven = start(true)
  action init = any { onThreads, driven }

  // A router asks in a system driven by hand, and has set its deadline when
  // `send` returns.
  action armByHand(request: int, delay: int): bool = all {
    s.byHand,
    not(pending(s, request)),
    s' = withTask({ ...s, left: s.left.set(request, request) }, request, delay * TICK),
    last' = Arm({ request: request, delay: delay }),
  }

  // The caller drives the system: every task that is due runs. Each request has
  // one deadline, and one that an expiry sets is not due yet.
  action drive = all {
    s.byHand,
    s' = driveOnce(driveOnce(s)),
    last' = Drive,
  }

  // A router asks, `delay` ticks before the deadline.
  action arm(request: int, delay: int): bool = all {
    not(s.byHand),
    not(pending(s, request)),
    isIdle(s, ASKER),
    s' = withDeadline({ ...s, left: s.left.set(request, request) }, request, ASKER, delay * TICK),
    last' = Arm({ request: request, delay: delay }),
  }

  // The reply wins until the expiry runs, also after the deadline. The key of
  // the deadline is known once the thread that set it is back.
  action reply(request: int): bool = {
    val id = s.row.get(request).id
    all {
      pending(s, request),
      Threads.forall(t => isIdle(s, t)),
      s' = { ...withoutRow(s, request), answered: s.answered.add(request), wheel: s.wheel.filter(t => t.id != id) },
      last' = Reply({ request: request }),
    }
  }

  // Outside the lock: schedules the task.
  action place(thread: int): bool = match s.phase.get(thread) {
    | Noted(task) => all {
      s' = {
        ...s,
        wheel: s.wheel.union(Set({ id: task.id, due: boundary(s.now + task.delay) })),
        phase: s.phase.set(thread, Placed(task.id)),
      },
      last' = Place,
    }
    | _ => all { false, s' = s, last' = last }
  }

  // Back under the lock: keeps the handle of the task, or cancels it when the
  // deadline has ended meanwhile.
  action keep(thread: int): bool = match s.phase.get(thread) {
    | Placed(id) => all {
      s' = {
        ...s,
        phase: s.phase.set(thread, Idle),
        wheel: s.wheel.filter(t => t.id != id or requestsOf(s, id) != Set()),
      },
      last' = Keep({ thread: thread }),
    }
    | _ => all { false, s' = s, last' = last }
  }

  // The scheduler's thread runs the first task that is due. It runs the expiry
  // of scatter-gather itself and hands that of tail chopping to the router's
  // dispatcher. A deadline whose task is refused is lost.
  action taskComes = {
    val first = firstDue(s)
    val rest = { ...s, wheel: s.wheel.exclude(Set(first)) }
    all {
      taskIsDue,
      s' = requestsOf(s, first.id).fold(rest, (st, r) =>
        if (threadOf(st, r) == SCHEDULER) expire(st, r, SCHEDULER)
        else if (st.refuses) { ...withoutRow(st, r), lost: st.lost.add(r) }
        else { ...st, jobs: st.jobs.append(first.id) }),
      last' = TaskComes,
    }
  }

  // A thread of the router's dispatcher runs the first job.
  action runJob = all {
    isIdle(s, POOL),
    s.jobs.length() > 0,
    val id = s.jobs.head()
    s' = requestsOf(s, id).fold({ ...s, jobs: s.jobs.tail() }, (st, r) => expire(st, r, POOL)),
    last' = RunJob,
  }

  // The run of another actor leaves the deadlines to their tasks.
  action otherRun = all { not(s.byHand), s' = s, last' = OtherRun }

  action refuse(refuses: bool): bool = all {
    not(s.byHand),
    s' = { ...s, refuses: refuses },
    last' = Refuse({ refuses: refuses }),
  }

  // The scheduler's thread does not fall behind. The caller may come late.
  action advance(by: int): bool = all {
    not(taskIsDue),
    s' = { ...s, now: s.now + by, delayed: s.delayed or Threads.exists(t => isNoted(s, t)) },
    last' = Advance({ by: by }),
  }

  action step = {
    nondet request = Requests.oneOf()
    nondet thread = Threads.oneOf()
    nondet delay = Set(1, 2, 5).oneOf()
    nondet by = Set(1, 3).oneOf()
    nondet refuses = Bool.oneOf()
    any {
      arm(request, delay),
      armByHand(request, delay),
      drive,
      reply(request),
      place(thread),
      keep(thread),
      taskComes,
      runJob,
      otherRun,
      refuse(refuses),
      advance(by),
    }
  }

  // The rest of a step the real system makes in one go, up to the point where
  // the replay holds the thread that set a deadline.
  val isSettled = not(Threads.exists(t => isNoted(s, t))) and not(taskIsDue)

  action settle =
    if (isNoted(s, 0)) place(0)
    else if (isNoted(s, 1)) place(1)
    else if (isNoted(s, 2)) place(2)
    else if (taskIsDue) taskComes
    else rest

  action rest = all { s' = s, last' = Rest }

  // The interleavings the replay can make on the real system.
  action replayStep =
    if (not(isSettled)) settle
    else {
      nondet request = Requests.oneOf()
      nondet delay = Set(1, 2, 5).oneOf()
      nondet by = Set(1, 3).oneOf()
      nondet thread = Threads.oneOf()
      nondet refuses = Bool.oneOf()
      any {
        arm(request, delay),
        armByHand(request, delay),
        drive,
        reply(request),
        keep(thread),
        runJob,
        otherRun,
        refuse(refuses),
        advance(by),
        rest,
      }
    }

  // Each deadline that was set waits or has ended in one way.
  val everyDeadlineEndsOnce = Requests.forall(r =>
    s.set.get(r) == s.expired.get(r) + s.answered.get(r) + s.lost.get(r) + (if (pending(s, r)) 1 else 0))

  // A deadline is never left without a task that comes, a job, or a thread that
  // is about to schedule one.
  val everyDeadlineHasATask = Requests.forall(r => {
    val id = s.row.get(r).id
    or {
      id == NONE,
      s.wheel.exists(t => t.id == id),
      s.jobs.indices().exists(i => s.jobs[i] == id),
      Threads.exists(thread => match s.phase.get(thread) {
        | Noted(task) => task.id == id
        | _ => false
      }),
    }
  })

  // The task of a deadline that has ended is left only for the thread that is
  // about to cancel it.
  val everyTaskIsCurrentOrLeaves = s.wheel.forall(t =>
    requestsOf(s, t.id) != Set() or Threads.exists(thread => s.phase.get(thread) == Placed(t.id)))

  // Unless a thread was held up, the task comes at the tick of the deadline.
  val onTime = or {
    s.delayed,
    Requests.forall(r => {
      val row = s.row.get(r)
      s.wheel.forall(t => t.id != row.id or t.due == boundary(row.deadline))
    }),
  }

  // Only a refusal loses a deadline, and only one that goes to a dispatcher.
  val scatterGatherIsNeverLost = s.lost.get(0) == 0

  val invariant = and {
    everyDeadlineEndsOnce,
    everyDeadlineHasATask,
    everyTaskIsCurrentOrLeaves,
    onTime,
    scatterGatherIsNeverLost,
    not(s.expiredEarly),
    not(s.expiredElsewhere),
  }

  // A broken version may have no thread to let go, no job or no deadline here, or
  // still have a deadline where a request asks again. Its run goes on, so that the
  // replay finds the difference.
  action release(thread: int): bool = if (isPlaced(s, thread)) keep(thread) else rest
  action runAnyJob: bool = if (isIdle(s, POOL) and s.jobs.length() > 0) runJob else rest
  action answer(request: int): bool =
    if (pending(s, request) and Threads.forall(t => isIdle(s, t))) reply(request) else rest
  action ask(request: int, delay: int): bool =
    if (pending(s, request) or not(isIdle(s, ASKER))) rest
    else if (s.byHand) armByHand(request, delay)
    else arm(request, delay)
  action booked(request: int, delay: int): bool = ask(request, delay).then(settle).then(release(ASKER))
  // Two half ticks, so that the scheduler's thread keeps up.
  action tick =
    advance(1).then(settle).then(settle).then(settle).then(advance(1)).then(settle).then(settle).then(settle)

  // The deadline of a scatter-gather ask comes while no actor runs, and expires
  // on the scheduler's thread.
  run idleSystemTest =
    onThreads.then(booked(0, 1)).then(advance(1)).then(settle)
      .expect(s.expired.get(0) == 0 and pending(s, 0) and invariant)
      .then(advance(1)).then(settle)
      .expect(s.expired.get(0) == 1 and s.jobs.length() == 0 and invariant)

  // The interval of tail chopping comes on the router's dispatcher, and the next
  // one after it.
  run nextIntervalTest =
    onThreads.then(booked(1, 1)).then(tick)
      .expect(s.expired.get(1) == 0 and s.jobs.length() == 1 and invariant)
      .then(runAnyJob).then(settle).then(release(POOL))
      .expect(s.expired.get(1) == 1 and pending(s, 1) and invariant)
      .then(tick).then(tick).then(runAnyJob)
      .expect(s.expired.get(1) == 2 and not(pending(s, 1)) and invariant)

  // A reply before the deadline leaves nothing to expire.
  run replyBeforeDeadlineTest =
    onThreads.then(booked(0, 1)).then(reply(0)).then(tick)
      .expect(s.expired.get(0) == 0 and s.wheel == Set() and invariant)

  // Two deadlines one tick apart each come at their tick.
  run adjacentDeadlinesTest =
    onThreads.then(booked(0, 1)).then(booked(1, 2)).then(tick)
      .expect(s.expired.get(0) == 1 and s.jobs.length() == 0 and invariant)
      .then(tick)
      .expect(s.jobs.length() == 1 and invariant)

  // A deadline between two boundaries comes at the next one.
  run betweenTicksTest =
    onThreads.then(advance(1)).then(booked(0, 1)).then(advance(1)).then(settle).then(advance(1)).then(settle)
      .expect(s.expired.get(0) == 0 and invariant)
      .then(advance(1)).then(settle)
      .expect(s.expired.get(0) == 1 and invariant)

  // The router's dispatcher is slow. The run of another actor leaves the due
  // deadline alone, and a reply still wins. The job then does nothing, also to a
  // new deadline of the same request.
  run replyBeforeJobTest =
    onThreads.then(booked(1, 1)).then(tick).then(otherRun).then(settle)
      .expect(s.expired.get(1) == 0 and pending(s, 1) and s.jobs.length() == 1 and invariant)
      .then(answer(1)).then(booked(1, 5)).then(runAnyJob).then(settle)
      .expect(s.expired.get(1) == 0 and pending(s, 1) and invariant)

  // The router's dispatcher refuses the task. The deadline is lost, and that of
  // scatter-gather needs no dispatcher.
  run refusedDeadlineTest =
    onThreads.then(refuse(true)).then(booked(1, 1)).then(booked(0, 1)).then(tick)
      .expect(s.lost.get(1) == 1 and not(pending(s, 1)) and s.jobs.length() == 0 and invariant)
      .expect(s.expired == Map(0 -> 1, 1 -> 0))
      .then(refuse(false)).then(otherRun).then(tick)
      .expect(s.expired == Map(0 -> 1, 1 -> 0) and invariant)

  // The task comes before the thread that scheduled it is back with the handle.
  run taskBeforeHandleTest =
    onThreads.then(arm(0, 1)).then(settle).then(tick)
      .expect(s.expired.get(0) == 1 and isPlaced(s, ASKER) and invariant)
      .then(release(ASKER))
      .expect(isIdle(s, ASKER) and s.wheel == Set() and invariant)

  // In a system driven by hand both expiries wait for the drive, and the drive
  // runs them. The interval sets the next deadline, which waits for its own time.
  run drivenDeadlinesTest =
    driven.then(ask(0, 1)).then(ask(1, 1)).then(drive).then(advance(1)).then(drive)
      .expect(s.expired == Map(0 -> 0, 1 -> 0) and invariant)
      .then(advance(1))
      .expect(s.expired == Map(0 -> 0, 1 -> 0) and s.wheel.size() == 2 and invariant)
      .then(drive)
      .expect(s.expired == Map(0 -> 1, 1 -> 1) and s.wheel.size() == 1 and invariant)
      .then(advance(3)).then(drive)
      .expect(s.expired == Map(0 -> 1, 1 -> 1) and invariant)
      .then(advance(1)).then(drive)
      .expect(s.expired == Map(0 -> 1, 1 -> 2) and s.wheel == Set() and invariant)

  // The drive comes long after the deadline, and a reply comes before the drive.
  run lateReplyBeforeDriveTest =
    driven.then(ask(0, 1)).then(advance(3)).then(answer(0))
      .expect(s.expired.get(0) == 0 and s.answered.get(0) == 1 and invariant)
      .then(drive)
      .expect(s.expired.get(0) == 0 and s.wheel == Set() and invariant)
}

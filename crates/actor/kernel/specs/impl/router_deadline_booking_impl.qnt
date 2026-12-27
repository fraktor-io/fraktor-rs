// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// The tasks a system holds on its scheduler for the deadlines of its scatter-gather and tail-chopping
// routers: a system whose default dispatcher has threads (#2409), and one that its caller drives by hand
// (#2635).
//
// Request 0 has one deadline, as the ask of a scatter-gather routee. Request 1 has those of tail chopping,
// and its first expiry sets another one, as the interval does. Which routee is asked, and who wins, is
// modelled in tail_chopping_router_contract.qnt and temporary_reply_contract.qnt. Time is counted in half
// ticks.
//
// | spec | Rust |
// |---|---|
// | `arm` | `schedule_router_deadline` up to the end of its first section, and all of it on the thread that drives |
// | `place` | `Scheduler::schedule_once` in `schedule_router_deadline` |
// | `keep` | the last section of `schedule_router_deadline` |
// | `taskComes` | `RouterDeadlineTask::run` |
// | `runJob` | `expire_router_deadline` on a thread of the router's dispatcher |
// | `reply` | `cancel_scatter_gather_timeout` |
// | `otherRun` | `fire_due_timers` in `run_ticket` |
// | `drive` | `ActorSystem::run_until_idle` of a system without threads |
// | `refuse` | a `DispatcherExecutor` that returns `ExecutionFailure::Rejected` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the in-flight states are a
// thread in `Noted` and in `Placed`, and the queued `jobs`. An expiry that sets a deadline is the reentrant
// callback. A job that finds its row gone does nothing. The start of the system gives the scheduler its
// thread and has no step here: a task waits for it in the queue. The interleavings inside
// `schedule_router_deadline` are those of the system on threads, so the caller who drives makes each
// deadline in one step.
//
// The wheel and the rows are maps with one place for each request, because a request has at most one
// deadline, and a reply waits until no thread is about to schedule a task. `onlyCurrentTasks` checks that
// no second task needs a place. Sets of tasks took `quint verify` beyond its time limit.
//
// `init` is any state that keeps the invariant, so `quint verify` proves it by induction with one step, for
// walks of any length. Times, delays and ids have no bound there. `anywhere` fixes only what `inductive` says,
// so it leaves out no state that keeps the invariant. `step` holds back the next ask of request 1 while
// `MAX_JOBS` jobs wait, so that `anywhere` can name every list of jobs. A replay walks from `begin` with
// `replayStep`, which has no such bound.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630, actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-745, actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91-112, actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:87-91, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-240, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:285-413
// spec: actor-tests/src/test/scala/org/apache/pekko/routing/TailChoppingSpec.scala:90-135
// Differences: none that a user can see from the rows and from the states `Noted` and `Placed`. A deadline
// of Pekko is its task, and the executor also keeps the expiry under a key. A wheel of Pekko always has a
// thread. In a system driven by hand the wheel waits for `drive`, which runs each expiry on the thread that
// drives (docs/pekko-differences/1913-no-std-execution-context.yaml). A deadline that the scheduler refuses
// is never set, so the model has none (docs/pekko-differences/2597-router-deadline-refused.yaml).
module router_deadline_booking_impl {
  import router_deadline_rules as contract from "../boundary/router_deadline_rules"

  // fraktor-added: the thread that asks through a router. In a system driven by hand it also drives.
  pure val ASKER = 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:202-204
  pure val POOL = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727
  pure val SCHEDULER = 2

  // fraktor-added: the threads of the model.
  pure val THREADS = Set(0, 1, 2)

  // fraktor-added: the half ticks of a tick.
  pure val TICK = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91
  pure val INTERVAL = 2 * TICK

  // fraktor-added: bound of the jobs that wait, with the one that a deadline still brings.
  pure val MAX_JOBS = 2

  // fraktor-added: no deadline and no task.
  pure val NONE = -1

  // fraktor-added: a deadline that the executor keeps, with the request it belongs to.
  type Note = { request: int, id: int, delay: int }

  // fraktor-added: where a thread is in `schedule_router_deadline`.
  type Phase = Idle | Noted(Note) | Placed({ request: int, id: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392-401
  type Task = { id: int, due: int }

  // fraktor-added: the expiry that the executor keeps under a key.
  type Row = { id: int, deadline: int }

  // fraktor-added: the step that a replay plays.
  type Action =
    Init({ byHand: bool }) | Arm({ request: int, delay: int }) | Reply({ request: int }) | Place | Keep({ thread: int })
    | TaskComes | RunJob | Drive | OtherRun | Refuse({ refuses: bool }) | Advance({ by: int }) | Rest

  // fraktor-added: the scheduler, the threads, and the contract state that they have to keep.
  type State = {
    // Whether the caller drives the system, which then has no threads.
    byHand: bool,
    now: int,
    // The deadline of each request that has not ended, and its task on the wheel.
    rows: int -> Row,
    wheel: int -> Task,
    // Whether the next expiry of tail chopping sets another deadline.
    interval: bool,
    nextId: int,
    phases: int -> Phase,
    // The tasks the router's dispatcher has not run, and whether it refuses.
    jobs: List[int],
    refuses: bool,
    // Whether time passed while a thread was between the lock and the scheduler.
    delayed: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the free choices that `anywhere` makes. `waits` has the requests with a deadline, and `booked` those
  // with a task. `noted` and `placed` say where a thread is, and `held` has the id of the task it placed.
  type Choices = {
    byHand: bool, now: int, nextId: int, ids: int -> int, deadlines: int -> int, dues: int -> int, waits: Set[int],
    booked: Set[int], noted: Set[int], placed: Set[int], requests: int -> int, delays: int -> int, held: int -> int,
    count: int, first: int, second: int, interval: bool, refuses: bool, delayed: bool, expired: int -> int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:285-305
  pure def boundary(at: int): int = (at + TICK - 1) / TICK * TICK

  // fraktor-added: a system in which no router has asked.
  pure def fresh(byHand: bool): State = {
    byHand: byHand,
    now: 0,
    rows: contract::REQUESTS.mapBy(_ => { id: NONE, deadline: NONE }),
    wheel: contract::REQUESTS.mapBy(_ => { id: NONE, due: NONE }),
    interval: false,
    nextId: 0,
    phases: THREADS.mapBy(_ => Idle),
    jobs: [],
    refuses: false,
    delayed: false,
    seen: contract::initial,
  }

  // fraktor-added: the request has a deadline that has not ended.
  pure def pending(s: State, request: int): bool = s.rows.get(request).id != NONE

  // fraktor-added: the thread is outside `schedule_router_deadline`.
  pure def isIdle(s: State, thread: int): bool = s.phases.get(thread) == Idle

  // fraktor-added: the thread kept an expiry and is about to schedule its task.
  pure def isNoted(s: State, thread: int): bool = match s.phases.get(thread) {
    | Noted(_) => true
    | _ => false
  }

  // fraktor-added: the thread scheduled a task and is about to keep its handle.
  pure def isPlaced(s: State, thread: int): bool = match s.phases.get(thread) {
    | Placed(_) => true
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-728
  pure def withDeadline(s: State, request: int, thread: int, delay: int): State = {
    ...s,
    rows: s.rows.set(request, { id: s.nextId, deadline: s.now + delay }),
    nextId: s.nextId + 1,
    phases: s.phases.set(thread, Noted({ request: request, id: s.nextId, delay: delay })),
    seen: contract::books(s.seen, request),
  }

  // fraktor-added: the same with its task on the wheel, as one step of the caller.
  pure def withTask(s: State, request: int, delay: int): State = {
    ...withDeadline(s, request, ASKER, delay),
    phases: s.phases,
    wheel: s.wheel.set(request, { id: s.nextId, due: boundary(s.now + delay) }),
  }

  // fraktor-added: the executor drops the expiry.
  pure def withoutRow(s: State, request: int): State =
    { ...s, rows: s.rows.set(request, { id: NONE, deadline: NONE }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
  pure def withoutTask(s: State, request: int): State =
    { ...s, wheel: s.wheel.set(request, { id: NONE, due: NONE }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:202-204
  pure def threadOf(s: State, request: int): int =
    if (s.byHand) ASKER else if (request == 0) SCHEDULER else POOL

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91-106
  pure def expire(s: State, request: int, thread: int): State = {
    val ended = {
      ...withoutRow(s, request),
      seen: contract::expires(s.seen, request, s.rows.get(request).deadline > s.now, thread != threadOf(s, request)),
    }
    if (request == 0 or not(s.interval)) ended
    else if (s.byHand) withTask({ ...ended, interval: false }, request, INTERVAL)
    else withDeadline({ ...ended, interval: false }, request, thread, INTERVAL)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-370
  pure def isDue(s: State, request: int): bool =
    s.wheel.get(request).id != NONE and s.wheel.get(request).due <= s.now

  // fraktor-added: how many tasks the scheduler holds.
  pure def tasks(s: State): int = contract::REQUESTS.filter(r => s.wheel.get(r).id != NONE).size()

  // fraktor-added: the scheduler's thread has a task to run.
  pure def taskIsDue(s: State): bool = not(s.byHand) and (isDue(s, 0) or isDue(s, 1))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-370
  pure def firstDue(s: State): int = {
    val one = s.wheel.get(0)
    val other = s.wheel.get(1)
    if (isDue(s, 0) and (not(isDue(s, 1)) or one.due < other.due or (one.due == other.due and one.id < other.id))) 0
    else 1
  }

  // fraktor-added: the thread that drives the system runs the task of the request if it is due.
  pure def driven(s: State, request: int): State =
    if (not(isDue(s, request))) s
    else if (s.rows.get(request).id != s.wheel.get(request).id) withoutTask(s, request)
    else expire(withoutTask(s, request), request, ASKER)

  // fraktor-added: the rest of a step the real system makes in one go, up to the point where the replay holds the thread that set a deadline.
  pure def isSettled(s: State): bool = not(THREADS.exists(t => isNoted(s, t))) and not(taskIsDue(s))

  // fraktor-added: the contract and the rows agree on the deadlines that wait.
  pure def contractIsCurrent(s: State): bool = contract::REQUESTS.forall(r => s.seen.waiting.get(r) == pending(s, r))

  // fraktor-added: a deadline is never left without a task that comes, a job, or a thread that is about to schedule one.
  pure def everyDeadlineHasATask(s: State): bool = contract::REQUESTS.forall(r => {
    val id = s.rows.get(r).id
    or {
      id == NONE,
      s.wheel.get(r).id == id,
      s.jobs.indices().exists(i => s.jobs[i] == id),
      THREADS.exists(thread => match s.phases.get(thread) {
        | Noted(note) => note.id == id
        | _ => false
      }),
    }
  })

  // fraktor-added: the wheel holds no task of a deadline that has ended, so one place for each request is enough.
  pure def onlyCurrentTasks(s: State): bool = contract::REQUESTS.forall(r =>
    s.wheel.get(r).id == NONE or s.wheel.get(r).id == s.rows.get(r).id)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:285-305
  pure def onTime(s: State): bool = or {
    s.delayed,
    contract::REQUESTS.forall(r =>
      s.wheel.get(r).id == NONE or s.wheel.get(r).due == boundary(s.rows.get(r).deadline)),
  }

  // fraktor-added: a row and a place on the wheel are empty as a whole, and an id is given once.
  pure def rowsAreShaped(s: State): bool = and {
    s.nextId >= 0,
    contract::REQUESTS.forall(r => {
      val row = s.rows.get(r)
      val task = s.wheel.get(r)
      and {
        if (row.id == NONE) row.deadline == NONE else 0 <= row.id and row.id < s.nextId,
        task.id == NONE implies task.due == NONE,
      }
    }),
    s.rows.get(0).id == NONE or s.rows.get(0).id != s.rows.get(1).id,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:285-305
  pure def noTaskIsEarly(s: State): bool = contract::REQUESTS.forall(r =>
    s.wheel.get(r).id == NONE or s.rows.get(r).deadline <= s.wheel.get(r).due)

  // fraktor-added: a thread that is about to schedule a task has the only trace of a deadline that waits.
  pure def notesAreCurrent(s: State): bool = and {
    THREADS.forall(thread => match s.phases.get(thread) {
      | Noted(note) => and {
        contract::REQUESTS.contains(note.request),
        note.id != NONE,
        note.id == s.rows.get(note.request).id,
        s.wheel.get(note.request).id == NONE,
        s.jobs.indices().forall(i => s.jobs[i] != note.id),
        s.rows.get(note.request).deadline <= s.now + note.delay,
        s.delayed or s.rows.get(note.request).deadline == s.now + note.delay,
      }
      | Placed(held) => contract::REQUESTS.contains(held.request)
      | Idle => true
    }),
    match s.phases.get(ASKER) {
      | Noted(one) => match s.phases.get(POOL) {
        | Noted(other) => one.request != other.request
        | _ => true
      }
      | _ => true
    },
  }

  // fraktor-added: a job has an old id, or that of a deadline of request 1 whose task came in time.
  pure def jobsAreShaped(s: State): bool = s.jobs.indices().forall(i => {
    val id = s.jobs[i]
    and {
      0 <= id and id < s.nextId,
      id != s.rows.get(0).id,
      id == s.rows.get(1).id implies s.wheel.get(1).id == NONE and s.rows.get(1).deadline <= s.now,
    }
  })

  // fraktor-added: the jobs that wait, and one more that a deadline of request 1 still brings.
  pure def jobsToCome(s: State): int =
    s.jobs.length() + (if (pending(s, 1) and s.jobs.indices().forall(i => s.jobs[i] != s.rows.get(1).id)) 1 else 0)

  // fraktor-added: the scheduler's thread sets no deadline, and a system driven by hand has no threads.
  pure def threadsAreShaped(s: State): bool = and {
    isIdle(s, SCHEDULER),
    s.byHand implies isIdle(s, ASKER) and isIdle(s, POOL) and s.jobs.length() == 0,
  }

  // fraktor-added: what every step keeps, beside the contract.
  pure def inductive(s: State): bool = and {
    contractIsCurrent(s),
    everyDeadlineHasATask(s),
    onlyCurrentTasks(s),
    onTime(s),
    rowsAreShaped(s),
    noTaskIsEarly(s),
    notesAreCurrent(s),
    jobsAreShaped(s),
    jobsToCome(s) <= MAX_JOBS,
    threadsAreShaped(s),
  }

  // fraktor-added: the state of these choices.
  pure def composed(c: Choices): State = {
    val rows = contract::REQUESTS.mapBy(r =>
      if (c.waits.contains(r)) { id: c.ids.get(r), deadline: c.deadlines.get(r) } else { id: NONE, deadline: NONE })
    {
      byHand: c.byHand,
      now: c.now,
      rows: rows,
      wheel: contract::REQUESTS.mapBy(r =>
        if (c.booked.contains(r)) { id: rows.get(r).id, due: c.dues.get(r) } else { id: NONE, due: NONE }),
      interval: c.interval,
      nextId: c.nextId,
      phases: THREADS.mapBy(t =>
        if (t == SCHEDULER) Idle
        else if (c.noted.contains(t))
          Noted({ request: c.requests.get(t), id: rows.get(c.requests.get(t)).id, delay: c.delays.get(t) })
        else if (c.placed.contains(t)) Placed({ request: c.requests.get(t), id: c.held.get(t) })
        else Idle),
      jobs: if (c.count == 0) [] else if (c.count == 1) [c.first] else [c.first, c.second],
      refuses: c.refuses,
      delayed: c.delayed,
      seen: {
        waiting: contract::REQUESTS.mapBy(r => rows.get(r).id != NONE),
        expired: c.expired,
        twice: false, early: false, elsewhere: false, dropped: false,
      },
    }
  }

  // fraktor-added: a system of either kind starts.
  action start(byHand: bool): bool = all {
    state' = fresh(byHand),
    lastAction' = Init({ byHand: byHand }),
  }

  // fraktor-added: the start of a replay.
  action begin: bool = any { start(false), start(true) }

  // fraktor-added: any state that keeps the invariant, reachable or not. The integers are chosen without a bound. A
  // simulation tries an integer once, and every value of a finite set until the rest holds. So `turn` makes it give this
  // up at once and walk from `begin`.
  action anywhere: bool = {
    nondet turn = Int.oneOf()
    all {
      turn == 0,
      {
        nondet byHand = Bool.oneOf()
        nondet now = Int.oneOf()
        nondet nextId = Int.oneOf()
        nondet ids = contract::REQUESTS.setOfMaps(Int).oneOf()
        nondet deadlines = contract::REQUESTS.setOfMaps(Int).oneOf()
        nondet dues = contract::REQUESTS.setOfMaps(Int).oneOf()
        nondet waits = contract::REQUESTS.powerset().oneOf()
        nondet booked = contract::REQUESTS.powerset().oneOf()
        nondet noted = Set(ASKER, POOL).powerset().oneOf()
        nondet placed = Set(ASKER, POOL).powerset().oneOf()
        nondet requests = Set(ASKER, POOL).setOfMaps(contract::REQUESTS).oneOf()
        nondet delays = Set(ASKER, POOL).setOfMaps(Int).oneOf()
        nondet held = Set(ASKER, POOL).setOfMaps(Int).oneOf()
        nondet count = 0.to(MAX_JOBS).oneOf()
        nondet first = Int.oneOf()
        nondet second = Int.oneOf()
        nondet interval = Bool.oneOf()
        nondet refuses = Bool.oneOf()
        nondet delayed = Bool.oneOf()
        nondet expired = contract::REQUESTS.setOfMaps(Int).oneOf()
        val s = composed({
          byHand: byHand, now: now, nextId: nextId, ids: ids, deadlines: deadlines, dues: dues, waits: waits,
          booked: booked, noted: noted, placed: placed, requests: requests, delays: delays, held: held,
          count: count, first: first, second: second, interval: interval, refuses: refuses, delayed: delayed,
          expired: expired,
        })
        all { inductive(s), state' = s, lastAction' = Init({ byHand: byHand }) }
      },
    }
  }

  // fraktor-added: the states that the induction starts from. A simulation walks from `begin`.
  action init: bool = any { begin, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-728
  action arm(request: int, delay: int): bool = all {
    not(pending(state, request)),
    isIdle(state, ASKER),
    val asked = { ...state, interval: request == 1 or state.interval }
    state' = if (state.byHand) withTask(asked, request, delay * TICK)
      else withDeadline(asked, request, ASKER, delay * TICK),
    lastAction' = Arm({ request: request, delay: delay }),
  }

  // fraktor-added: the caller drives the system, and every task that is due runs. The one that an expiry sets is not due yet, so the order does not matter.
  action drive: bool = all {
    state.byHand,
    state' = driven(driven(state, 0), 1),
    lastAction' = Drive,
  }

  // The key of the deadline is known once the thread that set it is back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
  action reply(request: int): bool = all {
    pending(state, request),
    THREADS.forall(t => isIdle(state, t)),
    state' = { ...withoutTask(withoutRow(state, request), request), seen: contract::answers(state.seen, request) },
    lastAction' = Reply({ request: request }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-240
  action place(thread: int): bool = match state.phases.get(thread) {
    | Noted(note) => all {
      state' = {
        ...state,
        wheel: state.wheel.set(note.request, { id: note.id, due: boundary(state.now + note.delay) }),
        phases: state.phases.set(thread, Placed({ request: note.request, id: note.id })),
      },
      lastAction' = Place,
    }
    | _ => all { false, state' = state, lastAction' = lastAction }
  }

  // fraktor-added: back under the lock, the thread keeps the handle of the task, or cancels it when the deadline has ended meanwhile.
  action keep(thread: int): bool = match state.phases.get(thread) {
    | Placed(held) => all {
      val back = { ...state, phases: state.phases.set(thread, Idle) }
      state' = if (state.wheel.get(held.request).id == held.id and state.rows.get(held.request).id != held.id)
        withoutTask(back, held.request) else back,
      lastAction' = Keep({ thread: thread }),
    }
    | _ => all { false, state' = state, lastAction' = lastAction }
  }

  // The scheduler's thread runs the first task that is due. It runs the expiry of scatter-gather itself and
  // hands that of tail chopping to the router's dispatcher. A deadline whose task is refused is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-413
  action taskComes: bool = all {
    taskIsDue(state),
    val request = firstDue(state)
    val id = state.wheel.get(request).id
    val rest = withoutTask(state, request)
    state' = if (state.rows.get(request).id != id) rest
      else if (threadOf(state, request) == SCHEDULER) expire(rest, request, SCHEDULER)
      else if (state.refuses) { ...withoutRow(rest, request), seen: contract::loses(state.seen, request, state.refuses) }
      else { ...rest, jobs: state.jobs.append(id) },
    lastAction' = TaskComes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:296-298
  action runJob: bool = all {
    isIdle(state, POOL),
    state.jobs.length() > 0,
    val left = { ...state, jobs: state.jobs.tail() }
    state' = if (state.rows.get(1).id == state.jobs.head()) expire(left, 1, POOL) else left,
    lastAction' = RunJob,
  }

  // fraktor-added: the run of another actor leaves the deadlines to their tasks.
  action otherRun: bool = all { not(state.byHand), state' = state, lastAction' = OtherRun }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-413
  action refuse(refuses: bool): bool = all {
    not(state.byHand),
    state' = { ...state, refuses: refuses },
    lastAction' = Refuse({ refuses: refuses }),
  }

  // The scheduler's thread does not fall behind. The caller may come late.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-370
  action advance(by: int): bool = all {
    not(taskIsDue(state)),
    state' = { ...state, now: state.now + by, delayed: state.delayed or THREADS.exists(t => isNoted(state, t)) },
    lastAction' = Advance({ by: by }),
  }

  // fraktor-added: nothing happens.
  action rest: bool = all { state' = state, lastAction' = Rest }

  // fraktor-added: next-state relation of the model. `otherRun` and `rest` change no state, so only the replay takes them.
  action step: bool = any {
    { nondet request = contract::REQUESTS.oneOf()
      nondet delay = Set(1, 2, 5).oneOf()
      all { request == 0 or state.jobs.length() < MAX_JOBS, arm(request, delay) } },
    { nondet request = contract::REQUESTS.oneOf()
      reply(request) },
    // The scheduler's thread sets no deadline, because only tail chopping has an interval.
    { nondet thread = Set(ASKER, POOL).oneOf()
      place(thread) },
    { nondet thread = Set(ASKER, POOL).oneOf()
      keep(thread) },
    { nondet by = Set(1, 3).oneOf()
      advance(by) },
    refuse(not(state.refuses)),
    drive,
    taskComes,
    runJob,
  }

  // fraktor-added: the step that the real system takes by itself.
  action settle: bool =
    if (isNoted(state, ASKER)) place(ASKER)
    else if (isNoted(state, POOL)) place(POOL)
    else if (isNoted(state, SCHEDULER)) place(SCHEDULER)
    else if (taskIsDue(state)) taskComes
    else rest

  // fraktor-added: the interleavings the replay can make on the real system.
  action replayStep: bool =
    if (not(isSettled(state))) settle
    else {
      nondet request = contract::REQUESTS.oneOf()
      nondet delay = Set(1, 2, 5).oneOf()
      nondet by = Set(1, 3).oneOf()
      nondet thread = THREADS.oneOf()
      nondet refuses = Bool.oneOf()
      any {
        arm(request, delay),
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

  // A broken version may have no thread to let go, no job or no deadline here, or still have a deadline where
  // a request asks again. Its run goes on, so that the replay finds the difference.
  // fraktor-added: the thread comes back if it is held.
  action release(thread: int): bool = if (isPlaced(state, thread)) keep(thread) else rest

  // fraktor-added: the dispatcher runs a job if it has one.
  action runAnyJob: bool = if (isIdle(state, POOL) and state.jobs.length() > 0) runJob else rest

  // fraktor-added: the request gets its reply if it waits.
  action answer(request: int): bool =
    if (pending(state, request) and THREADS.forall(t => isIdle(state, t))) reply(request) else rest

  // fraktor-added: the request sets its deadline if it has none.
  action ask(request: int, delay: int): bool =
    if (pending(state, request) or not(isIdle(state, ASKER))) rest else arm(request, delay)

  // fraktor-added: a deadline is set, and the thread that set it is back.
  action booked(request: int, delay: int): bool = ask(request, delay).then(settle).then(release(ASKER))

  // fraktor-added: two half ticks, so that the scheduler's thread keeps up.
  action tick: bool =
    advance(1).then(settle).then(settle).then(settle).then(advance(1)).then(settle).then(settle).then(settle)

  // fraktor-added: the contract holds, and no deadline is forgotten.
  val invariant: bool = and { contract::contractHolds(state.seen), inductive(state) }

  // fraktor-added: the induction starts from both kinds of system too, so it holds for every walk from them.
  run bothSystemsKeepTheInvariantTest =
    start(false).expect(not(state.byHand) and invariant).then(start(true)).expect(state.byHand and invariant)

  // The deadline of a scatter-gather ask comes while no actor runs, and expires
  // on the scheduler's thread.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:727-741
  run idleSystemTest =
    start(false).then(booked(0, 1)).then(advance(1)).then(settle)
      .expect(state.seen.expired.get(0) == 0 and pending(state, 0) and invariant)
      .then(advance(1)).then(settle)
      .expect(state.seen.expired.get(0) == 1 and state.jobs.length() == 0 and invariant)

  // The interval of tail chopping comes on the router's dispatcher, and the next
  // one after it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/TailChopping.scala:91-106
  run nextIntervalTest =
    start(false).then(booked(1, 1)).then(tick)
      .expect(state.seen.expired.get(1) == 0 and state.jobs.length() == 1 and invariant)
      .then(runAnyJob).then(settle).then(release(POOL))
      .expect(state.seen.expired.get(1) == 1 and pending(state, 1) and invariant)
      .then(tick).then(tick).then(runAnyJob)
      .expect(state.seen.expired.get(1) == 2 and not(pending(state, 1)) and invariant)

  // A reply before the deadline leaves nothing to expire.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:742-745
  run replyBeforeDeadlineTest =
    start(false).then(booked(0, 1)).then(reply(0)).then(tick)
      .expect(state.seen.expired.get(0) == 0 and tasks(state) == 0 and invariant)

  // Two deadlines one tick apart each come at their tick.
  // fraktor-added: scenario of this model.
  run adjacentDeadlinesTest =
    start(false).then(booked(0, 1)).then(booked(1, 2)).then(tick)
      .expect(state.seen.expired.get(0) == 1 and state.jobs.length() == 0 and invariant)
      .then(tick)
      .expect(state.jobs.length() == 1 and invariant)

  // A deadline between two boundaries comes at the next one.
  // fraktor-added: scenario of this model.
  run betweenTicksTest =
    start(false).then(advance(1)).then(booked(0, 1)).then(advance(1)).then(settle).then(advance(1)).then(settle)
      .expect(state.seen.expired.get(0) == 0 and invariant)
      .then(advance(1)).then(settle)
      .expect(state.seen.expired.get(0) == 1 and invariant)

  // The router's dispatcher is slow. The run of another actor leaves the due
  // deadline alone, and a reply still wins. The job then does nothing, also to a
  // new deadline of the same request.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
  run replyBeforeJobTest =
    start(false).then(booked(1, 1)).then(tick).then(otherRun).then(settle)
      .expect(state.seen.expired.get(1) == 0 and pending(state, 1) and state.jobs.length() == 1 and invariant)
      .then(answer(1)).then(booked(1, 5)).then(runAnyJob).then(settle)
      .expect(state.seen.expired.get(1) == 0 and pending(state, 1) and invariant)

  // The router's dispatcher refuses the task. The deadline is lost, and that of
  // scatter-gather needs no dispatcher.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-413
  run refusedDeadlineTest =
    start(false).then(refuse(true)).then(booked(1, 1)).then(booked(0, 1)).then(tick)
      .expect(not(pending(state, 1)) and state.jobs.length() == 0 and invariant)
      .expect(state.seen.expired == Map(0 -> 1, 1 -> 0))
      .then(refuse(false)).then(otherRun).then(tick)
      .expect(state.seen.expired == Map(0 -> 1, 1 -> 0) and invariant)

  // The task comes before the thread that scheduled it is back with the handle.
  // fraktor-added: scenario of this model.
  run taskBeforeHandleTest =
    start(false).then(arm(0, 1)).then(settle).then(tick)
      .expect(state.seen.expired.get(0) == 1 and isPlaced(state, ASKER) and invariant)
      .then(release(ASKER))
      .expect(isIdle(state, ASKER) and tasks(state) == 0 and invariant)

  // In a system driven by hand both expiries wait for the drive, and the drive
  // runs them. The interval sets the next deadline, which waits for its own time.
  // fraktor-added: scenario of this model.
  run drivenDeadlinesTest =
    start(true).then(ask(0, 1)).then(ask(1, 1)).then(drive).then(advance(1)).then(drive)
      .expect(state.seen.expired == Map(0 -> 0, 1 -> 0) and invariant)
      .then(advance(1))
      .expect(state.seen.expired == Map(0 -> 0, 1 -> 0) and tasks(state) == 2 and invariant)
      .then(drive)
      .expect(state.seen.expired == Map(0 -> 1, 1 -> 1) and tasks(state) == 1 and invariant)
      .then(advance(3)).then(drive)
      .expect(state.seen.expired == Map(0 -> 1, 1 -> 1) and invariant)
      .then(advance(1)).then(drive)
      .expect(state.seen.expired == Map(0 -> 1, 1 -> 2) and tasks(state) == 0 and invariant)

  // The drive comes long after the deadline, and a reply comes before the drive.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630
  run lateReplyBeforeDriveTest =
    start(true).then(ask(0, 1)).then(advance(3)).then(answer(0))
      .expect(state.seen.expired.get(0) == 0 and not(pending(state, 0)) and invariant)
      .then(drive)
      .expect(state.seen.expired.get(0) == 0 and tasks(state) == 0 and invariant)
}

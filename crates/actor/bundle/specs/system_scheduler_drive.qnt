// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// A system that its caller drives. No thread moves the timer wheel of such a
// system, so the calls that run its messages also fire the work whose time has
// come (#938, #36).
//
// Pekko's actor module has no such system. A thread of its own moves the wheel
// at every tick (`LightArrayRevolverScheduler.scala:267`, `nextTick` 331-369),
// and a scheduling call only queues its task for that thread (236, `checkQueue`
// 285-305). The scheduler of Pekko's test kit is driven by hand, and this model
// follows it: a delay counts from the scheduling call
// (`ExplicitlyTriggeredScheduler.scala`, `schedule` 110-134), and a drive runs
// everything that is due, the earliest first (`executeTasks` 93-108).
//
// Deliberate changes from the scheduler of the test kit:
// - A drive hands the messages of the work it fired to the actor in the same
//   call, because its caller is also the one who runs the mailboxes. In Pekko
//   the dispatcher runs them.
// - Tasks due at the same tick run in the order of their calls. That is the
//   order of a bucket of the wheel. The test kit leaves it to a hash map.
// - The clock belongs to the test, so it already shows the time of the drive
//   while the work of earlier ticks runs. The test kit sets its clock to the
//   time of each task.
// - A handler may take time. Then a drive looks for due work again before it
//   hands over the next message. A drive of the test kit runs no handler.
// - The receive timeout is kept in a table of the executor, beside the wheel,
//   until it is a task of the wheel as well (#36). In Pekko it is one more
//   task of the scheduler (`dungeon/ReceiveTimeout.scala:74-78`). Within a tick
//   the timeout runs last, whatever the order of the calls.
// - `awaitWork` has no counterpart. Pekko's test kit waits on the queue of the
//   test actor while the dispatcher threads work (`TestKit.scala:844-863`).
//   Here the caller sleeps until it has something to drive.
//
// Time is counted in ticks and the clock only stands on tick boundaries. One
// actor receives every message. A drive is one call in Rust and several steps
// here: it `fire`s one task at a time, `deliver`s one message at a time and
// `finish`es. In a drive the clock moves only while a handler works. A wait
// `sleep`s a tick at a time, and `endWait` answers whether work came. No other
// thread takes part. The dispatcher runs a mailbox for one message at a time. A
// higher throughput hands over the messages that wait before the next look for
// due work. A budget of ticks for one drive and an actor that runs inside a
// task of the wheel are left out. `executor/deadline_order_test.rs` checks
// their order.
//
// | spec | Rust |
// |---|---|
// | `schedule` | a message put on `ActorSystem::scheduler()` |
// | `tellStartTimer` | a message whose handler calls `ActorContext::timers()` |
// | `tellStartTimeout` | a message whose handler calls `ActorContext::set_receive_timeout` |
// | `tellWork` | a message whose handler takes time |
// | `runOne`, `runUntilIdle` | the same calls of `ActorSystem` (`System`) and `WeakActorSystem` (`Weak`) |
// | `awaitWork` | `await_envelope` of the two |
// | `fire` | a task run by `LightArrayRevolverScheduler::fire_due_tasks`, or a timeout fired before or after it (`executor/timing/wheel_drive.rs`) |
// | `fireTimeout` | a timeout fired by `await_envelope`, or by `run_one` after its message |
// | `deliver` | a message run by `Executor::run_one` |
// | `finish`, `endWait` | the return of the call |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): one
// thread makes all the calls, so nothing is in flight between two of them. No
// value whose drop matters is involved, and a handler does not drive the system.
//
// Broken steps, each the negative control of the invariants it names:
// - `bugSkipsWheel`: a drive only delivers, as before #938 (`drivesFireDueWork`).
// - `bugFiresLast`: a drive fires a due task just before it returns, so the
//   message waits for the next one (`idleLeavesNothing`,
//   `runOneDeliversWhatFired`).
// - `bugFinishesDrain`: a drain fires only what was due when it began and leaves
//   what comes due meanwhile (`drivesFireDueWork`).
// - `bugFiresInCallOrder`: a drive runs due tasks in the order of their calls
//   and not of their deadlines (`firesInOrder`).
// - `bugFiresTickBackwards`: a tick runs the task scheduled last first
//   (`firesInOrder`).
// - `bugFiresWheelFirst`: a drive runs all the due tasks of the wheel before the
//   table, as before the order rule (`firesInOrder`).
// - `bugFiresTableInWait`: a wait fires the table although the wheel has a task
//   due, which only the next drive runs (`firesInOrder`).
// - `bugSleepsOn`, `bugGivesUp`: a wait does not look at the wheel, as before
//   (`waitsEndWhenWorkIsDue`, `waitsTellWhetherWorkWaits`).
module system_scheduler_drive {
  type Driver = System | Weak
  type Call = NoCall | RunOne | RunUntilIdle | AwaitWork(int)
  // Messages are numbered in the order they are asked for, and tasks in the
  // order they are scheduled. An actor schedules the task of its timer when it
  // handles the message that asks for one.
  type Task = { id: int, due: int, call: int }
  type Entry =
    | Payload(int)
    | StartTimer({ id: int, delay: int })
    | StartTimeout(int)
    | Work({ id: int, ticks: int })
  // `since`: when the call began. `returned`: what the last `run_one` or wait
  // answered, which `run_one` knows once it has handed over a message. `ended`:
  // the call that the last step returned from.
  type Caller = { call: Call, since: int, returned: bool, ended: Call }

  pure val Drivers = Set(System, Weak)
  // The receive timeout is no message that a test asked for.
  pure val Timeout = 0
  pure val Ticks = 1.to(3)

  var now: int
  var asked: int
  var wheel: Set[Task]
  // The receive timeout of the actor, while it is set.
  var table: Set[Task]
  var actor: { mailbox: List[Entry], delivered: List[int] }
  var caller: Caller
  // The tasks in the order they were fired.
  var fired: List[Task]

  val dueOnWheel: Set[Task] = wheel.filter(task => task.due <= now)
  val dueInTable: Set[Task] = table.filter(task => task.due <= now)
  val due: Set[Task] = dueOnWheel.union(dueInTable)

  def withTask(id: int, delay: int): Set[Task] =
    wheel.union(Set({ id: id, due: now + delay, call: wheel.size() + fired.length() + 1 }))

  // The order within a tick: the tasks of the wheel by their calls, then the
  // timeout.
  pure def runsBeforeInTick(a: Task, b: Task): bool = a.id != Timeout and (b.id == Timeout or a.call < b.call)
  pure def runsBefore(a: Task, b: Task): bool = a.due < b.due or (a.due == b.due and runsBeforeInTick(a, b))

  action init = all {
    now' = 0,
    asked' = 0,
    wheel' = Set(),
    table' = Set(),
    actor' = { mailbox: List(), delivered: List() },
    caller' = { call: NoCall, since: 0, returned: false, ended: NoCall },
    fired' = List(),
  }

  // What the test does between two calls.
  action betweenCalls = all {
    caller.call == NoCall,
    caller' = { call: NoCall, since: now, returned: false, ended: NoCall },
    fired' = fired,
  }

  action schedule(delay: int): bool = all {
    betweenCalls,
    now' = now,
    asked' = asked + 1,
    wheel' = withTask(asked + 1, delay),
    table' = table,
    actor' = actor,
  }

  action tellEntry(entry: Entry): bool = all {
    betweenCalls,
    now' = now,
    asked' = asked + 1,
    wheel' = wheel,
    table' = table,
    actor' = { ...actor, mailbox: actor.mailbox.append(entry) },
  }

  action tell = tellEntry(Payload(asked + 1))
  action tellStartTimer(delay: int): bool = tellEntry(StartTimer({ id: asked + 1, delay: delay }))
  action tellStartTimeout(delay: int): bool = tellEntry(StartTimeout(delay))
  action tellWork(ticks: int): bool = tellEntry(Work({ id: asked + 1, ticks: ticks }))

  action elapse(ticks: int): bool = all {
    betweenCalls,
    now' = now + ticks,
    asked' = asked,
    wheel' = wheel,
    table' = table,
    actor' = actor,
  }

  // A step of the call itself: only the caller and the clock move.
  action moveCaller(moved: Caller, time: int): bool = all {
    caller' = moved,
    now' = time,
    asked' = asked,
    wheel' = wheel,
    table' = table,
    actor' = actor,
    fired' = fired,
  }

  action begin(call: Call): bool = all {
    caller.call == NoCall,
    moveCaller({ call: call, since: now, returned: false, ended: NoCall }, now),
  }

  action runOne(d: Driver): bool = all { Drivers.contains(d), begin(RunOne) }
  action runUntilIdle(d: Driver): bool = all { Drivers.contains(d), begin(RunUntilIdle) }
  action awaitWork(d: Driver, max: int): bool =
    all { Drivers.contains(d), begin(AwaitWork(now + max)) }

  pure def isDrive(call: Call): bool = call == RunOne or call == RunUntilIdle
  val drives: bool = isDrive(caller.call)
  val waits: bool = caller.call != NoCall and not(drives)

  // The task sends its payload to the actor.
  action runTask(task: Task): bool = all {
    wheel' = wheel.exclude(Set(task)),
    table' = table.exclude(Set(task)),
    actor' = { ...actor, mailbox: actor.mailbox.append(Payload(task.id)) },
    fired' = fired.append(task),
    now' = now,
    asked' = asked,
  }

  // Fires the one of these tasks that no other one `goesBefore`.
  action fireFirstOf(tasks: Set[Task], goesBefore: (Task, Task) => bool): bool = {
    nondet task = tasks.oneOf()
    all {
      drives,
      not(caller.returned),
      not(tasks.exists(other => goesBefore(other, task))),
      runTask(task),
      caller' = caller,
    }
  }

  action fireFirst(goesBefore: (Task, Task) => bool): bool = fireFirstOf(due, goesBefore)

  // A drive fires everything that is due before it hands over a message.
  action fire = fireFirst(runsBefore)

  // Only the timeout itself and a message that starts one change the timeout.
  action handle(entry: Entry): bool = match entry {
    | Payload(id) => all {
        wheel' = wheel,
        table' = if (id == Timeout) Set() else table,
        actor' = { mailbox: actor.mailbox.tail(), delivered: actor.delivered.append(id) },
        now' = now,
      }
    | StartTimer(timer) => all {
        wheel' = withTask(timer.id, timer.delay),
        table' = table,
        actor' = { ...actor, mailbox: actor.mailbox.tail() },
        now' = now,
      }
    | StartTimeout(delay) => all {
        wheel' = wheel,
        table' = Set({ id: Timeout, due: now + delay, call: 0 }),
        actor' = { ...actor, mailbox: actor.mailbox.tail() },
        now' = now,
      }
    | Work(work) => all {
        wheel' = wheel,
        table' = table,
        actor' = { mailbox: actor.mailbox.tail(), delivered: actor.delivered.append(work.id) },
        now' = now + work.ticks,
      }
  }

  // Hands the first message to the actor. `run_one` hands over a single one.
  action deliverFirst = all {
    drives,
    actor.mailbox != List(),
    not(caller.returned),
    handle(actor.mailbox.head()),
    caller' = { ...caller, returned: caller.call == RunOne },
    asked' = asked,
    fired' = fired,
  }

  action deliver = all { due == Set(), deliverFirst }

  val nothingToDeliver: bool = actor.mailbox == List() or caller.returned

  action finishCall = all {
    drives,
    nothingToDeliver,
    moveCaller({ ...caller, call: NoCall, ended: caller.call }, now),
  }

  // A wait fires the timeout itself, and so does `run_one` after its message. A
  // due task of the wheel they leave to the next drive, and then the timeout
  // too, so that the drive keeps their order.
  action fireTimeout = {
    nondet task = dueInTable.oneOf()
    all {
      waits or (drives and caller.returned),
      dueOnWheel == Set(),
      runTask(task),
      caller' = caller,
    }
  }

  val noTimeoutToFire: bool = dueInTable == Set() or dueOnWheel != Set()

  action finish = all {
    due == Set() or (caller.returned and noTimeoutToFire),
    finishCall,
  }

  val workWaits: bool = actor.mailbox != List() or dueOnWheel != Set()

  def timeLeft(call: Call): bool = match call {
    | AwaitWork(until) => now < until
    | _ => false
  }

  action sleepUnless(awake: bool): bool = all {
    waits,
    noTimeoutToFire,
    not(awake),
    timeLeft(caller.call),
    moveCaller(caller, now + 1),
  }

  action answer(came: bool): bool = all {
    waits,
    noTimeoutToFire,
    came or not(timeLeft(caller.call)),
    moveCaller({ ...caller, call: NoCall, returned: came, ended: caller.call }, now),
  }

  action sleep = sleepUnless(workWaits)
  action endWait = answer(workWaits)

  action stepBetweenCalls = {
    nondet ticks = Ticks.oneOf()
    nondet d = Drivers.oneOf()
    any {
      schedule(ticks),
      tell,
      tellStartTimer(ticks),
      tellStartTimeout(ticks),
      tellWork(ticks),
      elapse(ticks),
      runOne(d),
      runUntilIdle(d),
      awaitWork(d, ticks),
    }
  }

  action stepOfDrive = any { fire, deliver, fireTimeout, finish }
  action stepOfWait = any { fireTimeout, sleep, endWait }

  action step = any { stepBetweenCalls, stepOfDrive, stepOfWait }

  // A drive leaves no work whose time had come when it began. `run_until_idle`
  // leaves none that came due in it either.
  val drivesFireDueWork = and {
    isDrive(caller.ended) implies not(due.exists(task => task.due <= caller.since)),
    caller.ended == RunUntilIdle implies due == Set(),
  }
  // `run_until_idle` delivers what the work it fired sent, in the same call.
  val idleLeavesNothing = caller.ended == RunUntilIdle implies actor.mailbox == List()
  // `run_one` delivers when anything was waiting or due.
  val runOneDeliversWhatFired = (caller.ended == RunOne and not(caller.returned)) implies actor.mailbox == List()
  // Work is fired in the order of its deadlines, and of its calls within a tick.
  val firesInOrder = fired.indices().forall(i => i > 0 implies runsBefore(fired[i - 1], fired[i]))

  val endedAWait: bool = caller.ended != NoCall and not(isDrive(caller.ended))
  // A wait sleeps past no deadline: it ends at the tick where work comes due.
  val waitsEndWhenWorkIsDue =
    endedAWait implies not(wheel.union(table).exists(task => caller.since < task.due and task.due < now))
  // Its answer tells the caller whether the next drive has something to do.
  val waitsTellWhetherWorkWaits =
    endedAWait implies caller.returned == (actor.mailbox != List() or due != Set())
  val invariant = and {
    drivesFireDueWork,
    idleLeavesNothing,
    runOneDeliversWhatFired,
    firesInOrder,
    waitsEndWhenWorkIsDue,
    waitsTellWhetherWorkWaits,
  }

  // Witnesses: each must be reachable.
  val sawLateDrive = drives and due.exists(task => task.due + 1 < now)
  val sawOrderUnlikeTheCalls =
    fired.indices().exists(i => i > 0 and fired[i].id != Timeout and fired[i - 1].call > fired[i].call)
  val sawMessageLeftToTheNextDrive = caller.ended == RunOne and actor.mailbox != List()
  val sawTimerStartedInADrive = and {
    drives,
    actor.mailbox != List(),
    match actor.mailbox.head() {
      | StartTimer(_) => true
      | _ => false
    },
  }
  val sawTimeoutBeforeALaterTask =
    drives and dueInTable.exists(timeout => dueOnWheel.exists(task => timeout.due < task.due))
  val sawTimeoutInTheTickOfATask =
    drives and dueInTable.exists(timeout => dueOnWheel.exists(task => timeout.due == task.due))
  val sawTaskEndAWait = endedAWait and caller.since < now and dueOnWheel != Set()
  val sawTimeoutEndAWait = endedAWait and caller.since < now and actor.mailbox != List()
  val sawTimeoutLeftToTheNextDrive = endedAWait and dueInTable != Set()
  val sawWaitGiveUp = endedAWait and not(caller.returned)
  val sawTaskComeDueInADrain =
    caller.call == RunUntilIdle and dueOnWheel.exists(task => task.due > caller.since)
  val sawRunOneLeaveATask = caller.ended == RunOne and dueOnWheel != Set()
  val sawRunOneFireTheTimeout =
    caller.ended == RunOne and actor.mailbox.indices().exists(i => actor.mailbox[i] == Payload(Timeout))

  // A drive delivers the message of the work it fires.
  run scheduledWorkFiresOnRunUntilIdleTest =
    init
      .then(schedule(2))
      .then(elapse(1))
      .then(runUntilIdle(System))
      .then(finish)
      .expect(actor.delivered == List() and wheel.size() == 1 and invariant)
      .then(elapse(1))
      .then(runUntilIdle(System))
      .then(fire)
      .then(deliver)
      .then(finish)
      .expect(actor.delivered == List(1) and wheel == Set() and invariant)

  // The first drive after the call comes later than the deadline.
  run aLateDriveFiresAtOnceTest =
    init
      .then(schedule(1))
      .then(elapse(3))
      .then(runOne(System))
      .then(fire)
      .then(deliver)
      .then(finish)
      .expect(caller.returned and actor.delivered == List(1) and invariant)

  // A timer of the actor counts from the handler that starts it.
  run timerFiresOnRunOneTest =
    init
      .then(tellStartTimer(1))
      .then(elapse(2))
      .then(runOne(System))
      .then(deliver)
      .then(finish)
      .expect(caller.returned and wheel == Set({ id: 1, due: 3, call: 1 }) and invariant)
      .then(runOne(System))
      .then(finish)
      .expect(not(caller.returned) and actor.delivered == List() and invariant)
      .then(elapse(1))
      .then(runOne(System))
      .then(fire)
      .then(deliver)
      .then(finish)
      .expect(caller.returned and actor.delivered == List(1) and invariant)

  // The drives of `WeakActorSystem` fire the due work the same way.
  run weakDriverFiresTest =
    init
      .then(schedule(1))
      .then(elapse(1))
      .then(runOne(Weak))
      .then(fire)
      .then(deliver)
      .then(finish)
      .expect(caller.returned and actor.delivered == List(1) and invariant)
      .then(tellStartTimer(1))
      .then(runUntilIdle(Weak))
      .then(deliver)
      .then(finish)
      .then(elapse(1))
      .then(runUntilIdle(Weak))
      .then(fire)
      .then(deliver)
      .then(finish)
      .expect(actor.delivered == List(1, 2) and invariant)

  // A message already waiting goes first; the message of the fired work follows.
  run waitingMessageGoesBeforeFiredWorkTest =
    init
      .then(schedule(1))
      .then(tell)
      .then(elapse(1))
      .then(runOne(System))
      .then(fire)
      .then(deliver)
      .then(finish)
      .expect(caller.returned and actor.delivered == List(2) and actor.mailbox == List(Payload(1)) and invariant)
      .then(runOne(System))
      .then(deliver)
      .then(finish)
      .expect(caller.returned and actor.delivered == List(2, 1) and invariant)

  // One drive finds work of several ticks due.
  run oneDriveFiresInTheOrderOfDeadlinesTest =
    init
      .then(schedule(3))
      .then(schedule(1))
      .then(schedule(3))
      .then(elapse(3))
      .then(runUntilIdle(System))
      .then(3.reps(_ => fire))
      .then(3.reps(_ => deliver))
      .then(finish)
      .expect(actor.delivered == List(2, 1, 3) and invariant)

  // Tasks due at one tick run in the order they were scheduled in, which is not
  // the order their messages were asked for in.
  run aTickFiresInTheOrderOfTheCallsTest =
    init
      .then(tellStartTimer(2))
      .then(schedule(2))
      .then(runOne(System))
      .then(deliver)
      .then(finish)
      .then(elapse(2))
      .then(runUntilIdle(System))
      .then(2.reps(_ => fire))
      .then(2.reps(_ => deliver))
      .then(finish)
      .expect(actor.delivered == List(2, 1) and invariant)

  // A task that comes due while the system drains fires in the same drain. Its
  // message goes behind those that wait.
  run aTaskThatComesDueInADrainFiresInItTest =
    init
      .then(schedule(2))
      .then(tellWork(2))
      .then(tell)
      .then(runUntilIdle(System))
      .then(deliver)
      .then(fire)
      .then(2.reps(_ => deliver))
      .then(finish)
      .expect(now == 2 and actor.delivered == List(2, 3, 1) and invariant)

  // The actor sets its receive timeout to `ticks`.
  action timeoutIn(ticks: int): bool =
    tellStartTimeout(ticks).then(runOne(System)).then(deliver).then(finish)

  // A late drive runs the timeout before a task that came due after it.
  run theTimeoutGoesBeforeALaterTaskTest =
    init
      .then(timeoutIn(1))
      .then(schedule(2))
      .then(elapse(2))
      .then(runUntilIdle(System))
      .then(2.reps(_ => fire))
      .then(2.reps(_ => deliver))
      .then(finish)
      .expect(actor.delivered == List(Timeout, 2) and invariant)

  // `run_one` runs a single message. It fires the timeout that came due in it,
  // unless a task of the wheel goes before the timeout.
  run aTimeoutComesDueInRunOneTest =
    init
      .then(timeoutIn(1))
      .then(tellWork(1))
      .then(runOne(System))
      .then(deliver)
      .then(fireTimeout)
      .then(finish)
      .expect(actor.mailbox == List(Payload(Timeout)) and invariant)
      .then(runOne(System))
      .then(deliver)
      .then(finish)
      .then(timeoutIn(1))
      .then(schedule(1))
      .then(tellWork(1))
      .then(runOne(Weak))
      .then(deliver)
      .then(finish)
      .expect(actor.mailbox == List() and due.size() == 2 and invariant)

  run theTimeoutRunsLastInItsTickTest =
    init
      .then(timeoutIn(2))
      .then(schedule(2))
      .then(elapse(2))
      .then(runUntilIdle(Weak))
      .then(2.reps(_ => fire))
      .then(2.reps(_ => deliver))
      .then(finish)
      .expect(actor.delivered == List(2, Timeout) and invariant)

  // A wait ends at the tick of a task and leaves the task to the next drive.
  run aTaskEndsAWaitTest =
    init
      .then(schedule(2))
      .then(awaitWork(System, 3))
      .then(2.reps(_ => sleep))
      .then(endWait)
      .expect(caller.returned and now == 2 and wheel.size() == 1 and invariant)
      .then(runOne(System))
      .then(fire)
      .then(deliver)
      .then(finish)
      .expect(caller.returned and actor.delivered == List(1) and invariant)

  run theTimeoutEndsAWaitTest =
    init
      .then(timeoutIn(1))
      .then(awaitWork(Weak, 3))
      .then(sleep)
      .then(fireTimeout)
      .then(endWait)
      .expect(caller.returned and now == 1 and actor.mailbox == List(Payload(Timeout)) and invariant)

  // The timeout stays behind a due task, so the next drive has both in order.
  run aWaitLeavesTheTimeoutBehindATaskTest =
    init
      .then(timeoutIn(2))
      .then(schedule(1))
      .then(elapse(2))
      .then(awaitWork(System, 1))
      .then(endWait)
      .expect(caller.returned and now == 2 and table.size() == 1 and invariant)
      .then(runUntilIdle(System))
      .then(2.reps(_ => fire))
      .then(2.reps(_ => deliver))
      .then(finish)
      .expect(actor.delivered == List(2, Timeout) and invariant)

  run aWaitWithoutWorkGivesUpTest =
    init
      .then(schedule(3))
      .then(awaitWork(Weak, 2))
      .then(2.reps(_ => sleep))
      .then(endWait)
      .expect(not(caller.returned) and now == 2 and invariant)

  // Negative controls.

  action bugSkipsWheel = finishCall
  action stepBugSkipsWheel = any { stepBetweenCalls, deliverFirst, bugSkipsWheel, stepOfWait }

  run bugSkipsWheelTest =
    init
      .then(schedule(1))
      .then(elapse(1))
      .then(runUntilIdle(System))
      .then(bugSkipsWheel)
      .expect(not(drivesFireDueWork) and actor.delivered == List())

  action bugFiresLast = {
    nondet task = due.oneOf()
    all {
      drives,
      nothingToDeliver,
      runTask(task),
      caller' = { ...caller, call: NoCall, ended: caller.call },
    }
  }
  action stepBugFiresLast = any { stepBetweenCalls, deliverFirst, bugFiresLast, finish, stepOfWait }

  run bugFiresLastTest =
    init
      .then(schedule(1))
      .then(elapse(1))
      .then(runOne(System))
      .then(bugFiresLast)
      .expect(not(runOneDeliversWhatFired) and actor.delivered == List())
      .then(schedule(1))
      .then(elapse(1))
      .then(runUntilIdle(System))
      .then(deliverFirst)
      .then(bugFiresLast)
      .expect(not(idleLeavesNothing) and actor.delivered == List(1))

  val dueAtTheStart: Set[Task] = due.filter(task => task.due <= caller.since)
  action bugFiresWhatWasDue = fireFirstOf(dueAtTheStart, runsBefore)
  action bugDeliversOn = all { dueAtTheStart == Set(), deliverFirst }
  action bugFinishesDrain = all { caller.call == RunUntilIdle, dueAtTheStart == Set(), finishCall }
  action stepBugFiresOnce = any {
    stepBetweenCalls,
    bugFiresWhatWasDue,
    bugDeliversOn,
    bugFinishesDrain,
    all { caller.call == RunOne, finish },
    stepOfWait,
  }

  run bugFiresOnceTest =
    init
      .then(schedule(1))
      .then(tellWork(1))
      .then(runUntilIdle(System))
      .then(bugDeliversOn)
      .then(bugFinishesDrain)
      .expect(not(drivesFireDueWork) and actor.delivered == List(2))

  action bugFiresInCallOrder = fireFirst((a, b) => a.call < b.call)
  action stepBugFiresInCallOrder = any { stepBetweenCalls, bugFiresInCallOrder, deliver, finish, stepOfWait }

  run bugFiresInCallOrderTest =
    init
      .then(schedule(2))
      .then(schedule(1))
      .then(elapse(2))
      .then(runUntilIdle(System))
      .then(2.reps(_ => bugFiresInCallOrder))
      .expect(not(firesInOrder))

  action bugFiresTickBackwards = fireFirst((a, b) => a.due < b.due or (a.due == b.due and a.call > b.call))
  action stepBugFiresTickBackwards = any { stepBetweenCalls, bugFiresTickBackwards, deliver, finish, stepOfWait }

  run bugFiresTickBackwardsTest =
    init
      .then(schedule(1))
      .then(schedule(1))
      .then(elapse(1))
      .then(runUntilIdle(System))
      .then(2.reps(_ => bugFiresTickBackwards))
      .expect(not(firesInOrder))

  action bugFiresWheelFirst = fireFirst((a, b) => a.id != Timeout and (b.id == Timeout or runsBefore(a, b)))
  action stepBugFiresWheelFirst = any { stepBetweenCalls, bugFiresWheelFirst, deliver, finish, stepOfWait }

  run bugFiresWheelFirstTest =
    init
      .then(timeoutIn(1))
      .then(schedule(2))
      .then(elapse(2))
      .then(runUntilIdle(System))
      .then(2.reps(_ => bugFiresWheelFirst))
      .expect(not(firesInOrder))

  action bugFiresTableInWait = {
    nondet task = dueInTable.oneOf()
    all {
      waits,
      runTask(task),
      caller' = caller,
    }
  }
  action stepBugFiresTableInWait = any { stepBetweenCalls, stepOfDrive, bugFiresTableInWait, sleep, endWait }

  run bugFiresTableInWaitTest =
    init
      .then(timeoutIn(2))
      .then(schedule(1))
      .then(elapse(2))
      .then(awaitWork(System, 1))
      .then(bugFiresTableInWait)
      .then(endWait)
      .then(runUntilIdle(System))
      .then(fire)
      .expect(not(firesInOrder))

  action bugSleepsOn = sleepUnless(actor.mailbox != List())
  action bugGivesUp = answer(actor.mailbox != List())
  action stepBugIgnoresWheel = any { stepBetweenCalls, stepOfDrive, fireTimeout, bugSleepsOn, bugGivesUp }

  run bugIgnoresWheelTest =
    init
      .then(schedule(1))
      .then(awaitWork(System, 2))
      .then(2.reps(_ => bugSleepsOn))
      .then(bugGivesUp)
      .expect(not(waitsEndWhenWorkIsDue) and not(waitsTellWhetherWorkWaits))
}

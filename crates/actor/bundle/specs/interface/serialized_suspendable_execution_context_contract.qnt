// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/util/SerializedSuspendableExecutionContext.scala:46-117
// and actor-tests/src/test/scala/org/apache/pekko/dispatch/ExecutionContextSpec.scala:259-338.
// A sweep is one run of the context on its underlying context: it runs tasks while the state is On,
// at most `throughput` of them, then clears On and submits itself again if tasks wait and it is not
// suspended. A task that suspends the context ends its sweep. The model takes a sweep as one step, so a
// resume that lands between a task and the sweep's next state check, which lets that sweep go on, is
// outside it.
module serialized_suspendable_execution_context {
  type Task = { id: int, suspends: bool }
  type Sweep = { tasks: List[Task], suspended: bool, ran: List[Task] }

  val MAX_TASKS = 6
  val MAX_THROUGHPUT = 5

  var throughput: int
  var queued: List[Task]
  var on: bool
  var suspended: bool
  // Sweeps submitted to the underlying context that have not run yet.
  var pending: int
  var submissions: int
  var ran: List[int]
  var lastSweep: List[Task]
  var sweptSuspended: bool
  var nextId: int

  // Pekko's `attach`: submit a sweep when tasks wait and the state is Off.
  pure def attaches(tasks: List[Task], isOn: bool, isSuspended: bool): bool =
    tasks.length() > 0 and not(isOn) and not(isSuspended)

  pure def sweepOf(t: int, tasks: List[Task], isSuspended: bool): Sweep =
    range(0, MAX_THROUGHPUT).foldl({ tasks: tasks, suspended: isSuspended, ran: [] }, (s, i) =>
      if (i >= t or s.suspended or s.tasks.length() == 0) s
      else {
        tasks: s.tasks.tail(),
        suspended: s.suspended or s.tasks.head().suspends,
        ran: s.ran.append(s.tasks.head()),
      })

  action initWith(t: int): bool = all {
    throughput' = t,
    queued' = [],
    on' = false,
    suspended' = false,
    pending' = 0,
    submissions' = 0,
    ran' = [],
    lastSweep' = [],
    sweptSuspended' = false,
    nextId' = 0,
  }

  action execute(suspends: bool): bool = {
    val tasks = queued.append({ id: nextId, suspends: suspends })
    val submit = attaches(tasks, on, suspended)
    all {
      nextId < MAX_TASKS,
      queued' = tasks,
      nextId' = nextId + 1,
      on' = (on or submit),
      pending' = if (submit) pending + 1 else pending,
      submissions' = if (submit) submissions + 1 else submissions,
      suspended' = suspended,
      throughput' = throughput,
      ran' = ran,
      lastSweep' = lastSweep,
      sweptSuspended' = sweptSuspended,
    }
  }

  action suspend: bool = all {
    suspended' = true,
    throughput' = throughput,
    queued' = queued,
    on' = on,
    pending' = pending,
    submissions' = submissions,
    ran' = ran,
    lastSweep' = lastSweep,
    sweptSuspended' = sweptSuspended,
    nextId' = nextId,
  }

  action resume: bool = {
    val submit = attaches(queued, on, false)
    all {
      suspended' = false,
      on' = (on or submit),
      pending' = if (submit) pending + 1 else pending,
      submissions' = if (submit) submissions + 1 else submissions,
      throughput' = throughput,
      queued' = queued,
      ran' = ran,
      lastSweep' = lastSweep,
      sweptSuspended' = sweptSuspended,
      nextId' = nextId,
    }
  }

  action sweep: bool = {
    val s = sweepOf(throughput, queued, suspended)
    val submit = attaches(s.tasks, false, s.suspended)
    all {
      pending > 0,
      queued' = s.tasks,
      suspended' = s.suspended,
      on' = submit,
      pending' = if (submit) pending else pending - 1,
      submissions' = if (submit) submissions + 1 else submissions,
      ran' = ran.concat(s.ran.foldl([], (ids, task) => ids.append(task.id))),
      lastSweep' = s.ran,
      sweptSuspended' = suspended,
      throughput' = throughput,
      nextId' = nextId,
    }
  }

  action init = {
    nondet t = 1.to(3).oneOf()
    initWith(t)
  }

  action step = any {
    {
      nondet suspends = Set(true, false).oneOf()
      execute(suspends)
    },
    suspend,
    resume,
    sweep,
  }

  // One sweep at a time: a sweep is pending exactly while the state is On.
  val serialSweeps = pending <= 1 and (pending == 1) == on
  val sweepWithinThroughput = lastSweep.length() <= throughput
  // A sweep that starts suspended runs nothing, and a suspending task is the last of its sweep.
  val suspensionEndsSweep = and {
    sweptSuspended implies lastSweep.length() == 0,
    lastSweep.indices().forall(i => i == lastSweep.length() - 1 or not(lastSweep[i].suspends)),
  }
  val runsInOrder = ran.indices().forall(i => ran[i] == i)
  val keepsEveryTask = ran.length() + queued.length() == nextId
  // Off and not suspended leaves no task behind: the context submits itself again for them.
  val noTaskLeftBehind = (not(on) and not(suspended)) implies queued.length() == 0
  val invariant = and {
    serialSweeps,
    sweepWithinThroughput,
    suspensionEndsSweep,
    runsInOrder,
    keepsEveryTask,
    noTaskLeftBehind,
  }

  run beSuspendableAndResumableTest = initWith(1)
    .then(execute(false))
    .then(execute(true))
    .then(sweep)
    .then(sweep)
    .then(execute(false))
    .then(execute(false))
    .then(resume)
    .then(sweep)
    .then(sweep)
    .then(execute(false))
    .then(sweep)
    .expect(ran == [0, 1, 2, 3, 4] and queued == [] and pending == 0 and submissions == 5)

  run executeThroughputPerSweepTest = initWith(3)
    .then(suspend)
    .then(execute(false))
    .then(execute(false))
    .then(execute(false))
    .then(execute(false))
    .then(execute(false))
    .then(execute(false))
    .then(resume)
    .then(sweep)
    .then(sweep)
    .expect(ran == [0, 1, 2, 3, 4, 5] and queued == [] and submissions == 2)

  run executeInSerialTest = initWith(1)
    .then(execute(false))
    .then(execute(false))
    .then(execute(false))
    .then(execute(false))
    .then(sweep)
    .then(sweep)
    .then(sweep)
    .then(sweep)
    .expect(ran == [0, 1, 2, 3] and queued == [] and submissions == 4)

  run relinquishWhenSuspendedTest = initWith(5)
    .then(suspend)
    .then(execute(false))
    .then(execute(false))
    .then(execute(true))
    .then(execute(false))
    .then(resume)
    .then(sweep)
    .then(resume)
    .then(sweep)
    .expect(ran == [0, 1, 2, 3] and queued == [] and submissions == 2)

  run suspendBeforeSweepTest = initWith(2)
    .then(execute(false))
    .then(suspend)
    .then(sweep)
    .then(resume)
    .then(sweep)
    .expect(ran == [0] and sweptSuspended == false and submissions == 2)

  run resubmitsForTasksLeftTest = initWith(1)
    .then(execute(false))
    .then(execute(false))
    .then(sweep)
    .expect(ran == [0] and pending == 1 and submissions == 2)
}

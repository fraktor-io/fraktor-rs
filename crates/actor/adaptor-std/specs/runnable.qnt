// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Who holds a task between a dispatcher and its executor (#2480). A task runs
// at most once, and what it holds is released exactly once.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/dispatch:
// - `Dispatcher.scala:103-118` and `:146-171` hand a `Runnable` to the
//   `ExecutorService`. When it is refused, they hand the same one over once more.
// - `Mailbox.scala:62-78`: the mailbox is such a `Runnable`. One object is handed
//   over for every run of the actor.
// - `ForkJoinExecutorConfigurator.scala:61-70` wraps it for every hand-over.
// - `ThreadPoolBuilder.scala:316-321`: a pool that is shut down refuses.
//
// Changed on purpose:
// - A task is one run. Its run uses it up, and the next run of the same mailbox is
//   another task. A `Runnable` of Pekko can run any number of times, and the
//   caller keeps a reference while the executor has it. Here the task moves.
// - A refusal therefore carries the task. Pekko's exception does not.
// - A task that nobody runs is dropped, and what it holds is released then.
//   Pekko leaves it to the garbage collector.
//
// docs/pekko-differences/2480-runnable-one-run.yaml records the three with the
// reason. Two related differences are temporary and not in this model:
// - Every run of a mailbox is a ticket of its own (2480-executor-ticket.yaml).
// - A dropped task leaves the count of its dispatcher, as if it had run
//   (2630-dropped-task-inhabitant.yaml).
//
// Pekko has no counterpart for:
// - `takeApart`, `putTogether` and the place `Apart`. A reference of the JVM
//   cannot be taken apart.
// - `offer`, which gives the task back when the queue is full. Pekko's pool runs
//   such a task on the calling thread (`ThreadPoolBuilder.scala:316-321`), and the
//   dispatcher does not learn that the queue was full.
// - `left`. It is a note of the model, not a state of the code.
//
// Not here: the order in which a pool runs its tasks (`std_thread_pool.qnt`,
// `std_fork_join_executor.qnt`), and a full queue. No executor of the workspace has
// a bounded queue yet, so `offer` is the same step as `execute`.
//
// | spec | Rust |
// |---|---|
// | `make` | `Runnable::new`, `from_boxed`, `from_raw` |
// | `execute`, `offer` | `DispatcherExecutor::execute`, `offer` |
// | `takeBack` | `RejectedExecution::into_task` |
// | `work` | the thread of the pool runs the first task that waits |
// | `runHere` | `Runnable::run` on the thread that holds the task |
// | `leave` | the drop of a `Runnable` or of a `RejectedExecution` |
// | `takeApart`, `putTogether` | `Runnable::into_raw`, `from_raw` |
// | `close` | `DispatcherExecutor::shutdown` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
// - in flight: a task that waits in the pool while the pool is closed.
// - a drop that never runs: a task taken apart. Nobody releases it until it is
//   put together again.
// - unwinding: a task that panics is used up all the same (`panics`).
//
// Broken steps, each the negative control of one invariant:
// - `bugRunsTwice`: the run leaves the task usable, and it runs again
//   (`runsAtMostOnce`).
// - `bugReleasesAgain`: the task is dropped after it has run (`releasedOnce`).
// - `bugRefusesWithoutTask`: the executor drops the task it refuses, and the
//   refusal carries another one (`refusalCarriesTheTask`).
// - `bugLeaveRuns`: the drop of a task runs it (`leftNeverRuns`).
module runnable {
  // A task is in one place at a time.
  type Place = Unmade | Held | Queued | Refused | Apart | Gone
  type Task = { place: Place, runs: int, releases: int }

  pure val TASKS = 1.to(3)

  var tasks: int -> Task
  // The tasks the pool has taken and not run, the oldest first.
  var queue: List[int]
  var closed: bool
  // The tasks that were dropped before they ran.
  var left: Set[int]

  def at(t: int, place: Place): bool = tasks.get(t).place == place

  action init = all {
    tasks' = TASKS.mapBy(_ => { place: Unmade, runs: 0, releases: 0 }),
    queue' = [],
    closed' = false,
    left' = Set(),
  }

  // `t` goes to `place`. It has run `runs` more times and was released
  // `releases` more times on the way.
  action move(t: int, place: Place, runs: int, releases: int): bool =
    tasks' = tasks.setBy(t, old => { place: place, runs: old.runs + runs, releases: old.releases + releases })

  action make(t: int): bool = all {
    at(t, Unmade),
    move(t, Held, 0, 0),
    queue' = queue,
    closed' = closed,
    left' = left,
  }

  // `loses`: the refusal does not carry the task.
  action handOver(t: int, loses: bool): bool = all {
    at(t, Held),
    if (closed) move(t, Refused, 0, if (loses) 1 else 0) else move(t, Queued, 0, 0),
    queue' = if (closed) queue else queue.append(t),
    closed' = closed,
    left' = left,
  }

  action execute(t: int): bool = handOver(t, false)
  action offer(t: int): bool = handOver(t, false)
  action bugRefusesWithoutTask(t: int): bool = handOver(t, true)

  action takeBack(t: int): bool = all {
    at(t, Refused),
    move(t, Held, 0, 0),
    queue' = queue,
    closed' = closed,
    left' = left,
  }

  action workWith(runs: int, releases: int): bool = all {
    queue.length() > 0,
    move(queue.head(), Gone, runs, releases),
    queue' = queue.tail(),
    closed' = closed,
    left' = left,
  }

  // `panics`: the task unwinds. It is used up in the same way.
  action work(panics: bool): bool = workWith(1, 1)
  action bugRunsTwice(panics: bool): bool = workWith(2, 1)
  action bugReleasesAgain(panics: bool): bool = workWith(1, 2)

  action runHere(t: int, panics: bool): bool = all {
    at(t, Held),
    move(t, Gone, 1, 1),
    queue' = queue,
    closed' = closed,
    left' = left,
  }

  action leaveWith(t: int, runs: int): bool = all {
    or { at(t, Held), at(t, Refused) },
    move(t, Gone, runs, 1),
    queue' = queue,
    closed' = closed,
    left' = left.union(Set(t)),
  }

  action leave(t: int): bool = leaveWith(t, 0)
  action bugLeaveRuns(t: int): bool = leaveWith(t, 1)

  action takeApart(t: int): bool = all {
    at(t, Held),
    move(t, Apart, 0, 0),
    queue' = queue,
    closed' = closed,
    left' = left,
  }

  action putTogether(t: int): bool = all {
    at(t, Apart),
    move(t, Held, 0, 0),
    queue' = queue,
    closed' = closed,
    left' = left,
  }

  action close: bool = all {
    not(closed),
    tasks' = tasks,
    queue' = queue,
    closed' = true,
    left' = left,
  }

  action step = {
    nondet t = TASKS.oneOf()
    nondet panics = Set(false, true).oneOf()
    any {
      make(t), execute(t), offer(t), takeBack(t), work(panics), runHere(t, panics), leave(t),
      takeApart(t), putTogether(t), close,
    }
  }

  action stepBugRunsTwice = {
    nondet t = TASKS.oneOf()
    nondet panics = Set(false, true).oneOf()
    any {
      make(t), execute(t), offer(t), takeBack(t), bugRunsTwice(panics), runHere(t, panics), leave(t),
      takeApart(t), putTogether(t), close,
    }
  }

  action stepBugReleasesAgain = {
    nondet t = TASKS.oneOf()
    nondet panics = Set(false, true).oneOf()
    any {
      make(t), execute(t), offer(t), takeBack(t), bugReleasesAgain(panics), runHere(t, panics), leave(t),
      takeApart(t), putTogether(t), close,
    }
  }

  action stepBugRefusesWithoutTask = {
    nondet t = TASKS.oneOf()
    nondet panics = Set(false, true).oneOf()
    any {
      make(t), bugRefusesWithoutTask(t), takeBack(t), work(panics), runHere(t, panics), leave(t),
      takeApart(t), putTogether(t), close,
    }
  }

  action stepBugLeaveRuns = {
    nondet t = TASKS.oneOf()
    nondet panics = Set(false, true).oneOf()
    any {
      make(t), execute(t), offer(t), takeBack(t), work(panics), runHere(t, panics), bugLeaveRuns(t),
      takeApart(t), putTogether(t), close,
    }
  }

  val runsAtMostOnce = TASKS.forall(t => tasks.get(t).runs <= 1)
  val releasedOnce = TASKS.forall(t => at(t, Gone) iff tasks.get(t).releases == 1)
    and TASKS.forall(t => tasks.get(t).releases <= 1)
  val refusalCarriesTheTask = TASKS.forall(t => at(t, Refused) implies tasks.get(t).releases == 0)
  val leftNeverRuns = left.forall(t => tasks.get(t).runs == 0)
  // Nothing is lost: what the pool took and has not run still waits.
  val queueHoldsTheQueued = TASKS.filter(t => at(t, Queued)) == queue.foldl(Set(), (waiting, t) => waiting.union(Set(t)))
  val invariant = runsAtMostOnce and releasedOnce and refusalCarriesTheTask and leftNeverRuns and queueHoldsTheQueued

  run aRefusedTaskComesBackAndRunsTest =
    init
      .then(make(1))
      .then(close)
      .then(execute(1))
      .expect(at(1, Refused) and invariant)
      .then(takeBack(1))
      .then(offer(1))
      .expect(at(1, Refused) and invariant)
      .then(takeBack(1))
      .then(runHere(1, false))
      .expect(tasks.get(1) == { place: Gone, runs: 1, releases: 1 } and invariant)

  run aClosedPoolRunsWhatItTookTest =
    init
      .then(make(1))
      .then(make(2))
      .then(execute(1))
      .then(offer(2))
      .then(close)
      .then(work(true))
      .expect(at(1, Gone) and at(2, Queued) and invariant)
      .then(work(false))
      .expect(at(2, Gone) and queue == [] and invariant)

  run aTaskTakenApartIsStillOneTaskTest =
    init
      .then(make(3))
      .then(takeApart(3))
      .expect(tasks.get(3).releases == 0 and invariant)
      .then(putTogether(3))
      .then(leave(3))
      .expect(tasks.get(3) == { place: Gone, runs: 0, releases: 1 } and invariant)

  run bugRunsTwiceTest =
    init.then(make(1)).then(execute(1)).then(bugRunsTwice(false)).expect(not(runsAtMostOnce))

  run bugReleasesAgainTest =
    init.then(make(1)).then(execute(1)).then(bugReleasesAgain(false)).expect(not(releasedOnce))

  run bugRefusesWithoutTaskTest =
    init.then(make(1)).then(close).then(bugRefusesWithoutTask(1)).expect(not(refusalCarriesTheTask))

  run bugLeaveRunsTest =
    init.then(make(1)).then(bugLeaveRuns(1)).expect(not(leftNeverRuns))
}

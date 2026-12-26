// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the handover of a `ForkJoinExecutor` promises to those who submit tasks, whatever its locks are.
// Every accepted task runs once, and none is accepted after the close. A worker passes over other work at
// most three times in a row, and serves workers whose tasks are equally old in turn. Once the threads rest,
// no task waits beside a worker that could take it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:50-72
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/ForkJoinPoolStarvationSpec.scala:60-80
// Differences: Pekko gives its tasks to the pool of the Java runtime. It asks that tasks from outside do not
// starve, and says nothing about a cap, a wakeup, or the tasks that wait at the close.
module std_fork_join_handover_rules {
  // fraktor-added: how many tasks of its own a worker takes in a row while other work waits.
  pure val LOCAL_CLAIM_CAP = 3

  // fraktor-added: the accepted tasks that have not run, and the promises that were broken.
  type Contract = {
    open: Set[int],
    // A task was accepted after the close.
    late: bool,
    // A task ran that was not open: nobody had submitted it, or it had run before.
    repeated: bool,
    // A worker passed over other work more often than the cap allows.
    starved: bool,
    // A worker served the same other one twice in a row, while a third one's task was as old.
    unfair: bool,
  }

  // fraktor-added: what one state of the pool shows.
  type Sight = {
    // No thread is on its way. Each worker runs a callback, sleeps, or has no thread.
    resting: bool,
    // The tasks in the queues.
    waiting: Set[int],
    // The workers that sleep, and those the pool could still start.
    free: int,
  }

  // fraktor-added: no task yet.
  pure val initial: Contract = { open: Set(), late: false, repeated: false, starved: false, unfair: false }

  // fraktor-added: the pool takes `task`. `closed`: it was closed before.
  pure def accepts(c: Contract, task: int, closed: bool): Contract =
    { ...c, open: c.open.union(Set(task)), late: c.late or closed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ForkJoinPoolStarvationSpec.scala:64-80
  pure def runs(c: Contract, task: int, passedOver: int, again: bool): Contract = {
    ...c,
    open: c.open.exclude(Set(task)),
    repeated: c.repeated or not(c.open.contains(task)),
    starved: c.starved or passedOver > LOCAL_CLAIM_CAP,
    unfair: c.unfair or again,
  }

  // fraktor-added: every promise is kept. A task that is open is in a queue, so none is lost.
  pure def contractHolds(c: Contract, sight: Sight): bool = and {
    not(c.late),
    not(c.repeated),
    not(c.starved),
    not(c.unfair),
    sight.waiting == c.open,
    sight.resting implies (sight.waiting == Set() or sight.free == 0),
  }
}

// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a dispatcher can rely on when it hands the runs of its mailboxes to the
// executor on Tokio (`TokioDispatcherExecutorFactory`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171, actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:60-72
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:332-345, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:480-495
// Differences: a runtime that ends before the system takes its workers with it. One thread takes their place, and the tasks that wait are dropped only when the system starts no thread.
module tokio_dispatcher_rules {
  // fraktor-added: counts of tasks, and a flag for each promise that a step breaks.
  type Contract = {
    taken: int,
    refused: int,
    started: int,
    dropped: int,
    takenAfterClose: bool,
    refusedWhileOpen: bool,
    droppedBesideThread: bool,
  }

  // fraktor-added: nothing has been handed over.
  pure val initial: Contract = {
    taken: 0,
    refused: 0,
    started: 0,
    dropped: 0,
    takenAfterClose: false,
    refusedWhileOpen: false,
    droppedBesideThread: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-155
  pure def take(c: Contract, closed: bool): Contract =
    { ...c, taken: c.taken + 1, takenAfterClose: c.takenAfterClose or closed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:156-168
  pure def refuse(c: Contract, closed: bool): Contract =
    { ...c, refused: c.refused + 1, refusedWhileOpen: c.refusedWhileOpen or not(closed) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:60-70
  pure def start(c: Contract): Contract = { ...c, started: c.started + 1 }

  // `threads` says whether the system can start a thread for them.
  // fraktor-added: the executor gives up `tasks` that wait, though it has `workers` or could have a thread.
  pure def abandon(c: Contract, tasks: int, workers: int, threads: bool): Contract =
    { ...c, dropped: c.dropped + tasks, droppedBesideThread: c.droppedBesideThread or (tasks > 0 and (workers > 0 or threads)) }

  // `waiting` tasks are in the queue, `asleep` workers do nothing until somebody
  // wakes them, and `coming` ones will look at the queue without that.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:332-345
  pure def contractHolds(c: Contract, waiting: int, asleep: int, coming: int): bool = and {
    c.taken == c.started + c.dropped + waiting,
    not(c.takenAfterClose),
    not(c.refusedWhileOpen),
    not(c.droppedBesideThread),
    asleep > 0 implies waiting <= coming,
  }
}

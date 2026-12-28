// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Where and when a task runs that an actor hands to its execution context.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed`:
// - `scaladsl/ActorContext.scala:234-241` and
//   `internal/adapter/ActorContextAdapter.scala:138`: `context.executionContext`
//   is the dispatcher of the actor.
// - `actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala
//   :208-218`: a dispatcher takes a task for itself. The task does not belong to
//   the actor that hands it over.
//
// Its tests, `actor-typed-tests/src/test/scala`:
// - `docs/org/apache/pekko/typed/DispatchersDocSpec.scala:97-116`: actors on the
//   default dispatcher, on the one for blocking work, and on one of the
//   configuration each give their own dispatcher.
// - `org/apache/pekko/actor/typed/scaladsl/ActorThreadSpec.scala:70-89`: a task
//   runs while the actor is still in the turn that has handed it over.
// - `:91-117` of the same file: a task runs after its actor has stopped.
//
// Nothing differs from Pekko on purpose. The test kit without a system has a
// contract of its own (`behavior_test_kit_tasks.qnt`).
//
// `rule` is "pekko" for the model. The other values break it; the runs that
// start with their `init*` action show that `invariant` rejects them.
module context_execution_context {
  var rule: str
  // The dispatcher of the actor.
  var dispatcher: str
  var alive: bool
  // The dispatcher that ran the task of the last step, or "none".
  var ranOn: str
  // What happened in the last step, in this order.
  var seen: List[str]

  pure val dispatchers = Set("default", "blocking", "own")

  action initWith(broken: str): bool = all {
    rule' = broken, dispatcher' = "none", alive' = false, ranOn' = "none", seen' = [],
  }

  action init = initWith("pekko")
  // The execution context of the system stands in for that of the actor.
  action initSystemContext = initWith("systemContext")
  // The actor runs its tasks itself, once its turn is over.
  action initAfterTheTurn = initWith("afterTheTurn")
  // The tasks go with their actor.
  action initGoWithTheActor = initWith("goWithTheActor")

  // An actor starts on `d`.
  action startsOn(d: str): bool = all {
    not(alive),
    dispatcher' = d, alive' = true, ranOn' = "none", seen' = [], rule' = rule,
  }

  // The actor hands a task over, and what happened is `events`.
  action handsOver(events: List[str], alive_: bool): bool = all {
    alive,
    alive' = alive_,
    seen' = events,
    ranOn' =
      if (events.select(e => e == "task").length() == 0) "none"
      else if (rule == "systemContext") "default"
      else dispatcher,
    dispatcher' = dispatcher, rule' = rule,
  }

  action start = {
    nondet d = oneOf(dispatchers)
    startsOn(d)
  }

  // The actor hands over a task, which runs.
  action handOver = handsOver(["task"], true)

  // The actor hands over a task, and stays in its turn until the task has run.
  action waitForTheTask =
    handsOver(if (rule == "afterTheTurn") ["turn ends", "task"] else ["task", "turn ends"], true)

  // The actor hands over a task that waits for the end of the actor, and stops.
  action stopBeforeTheTask =
    handsOver(if (rule == "goWithTheActor") ["stopped"] else ["stopped", "task"], false)

  action step = any { start, handOver, waitForTheTask, stopBeforeTheTask }

  // A task runs on the dispatcher of the actor that has handed it over.
  val tasksRunOnTheDispatcherOfTheActor = Set("none", dispatcher).contains(ranOn)
  // A task runs, also when its actor has stopped.
  val everyTaskRuns = seen == [] or seen.select(e => e == "task").length() == 1
  // A task does not wait for the turn that has handed it over.
  val tasksRunBesideTheTurn = seen.length() < 2 or seen[0] != "turn ends"
  val invariant = all { tasksRunOnTheDispatcherOfTheActor, everyTaskRuns, tasksRunBesideTheTurn }

  run eachActorGivesItsOwnDispatcherTest =
    init.then(startsOn("default")).then(handOver).expect(all { ranOn == "default", invariant })
      .then(stopBeforeTheTask)
      .then(startsOn("blocking")).then(handOver).expect(all { ranOn == "blocking", invariant })
      .then(stopBeforeTheTask)
      .then(startsOn("own")).then(handOver).expect(all { ranOn == "own", invariant })

  run aTaskRunsWhileTheActorIsInItsTurnTest =
    init.then(startsOn("default")).then(waitForTheTask).expect(all { seen == ["task", "turn ends"], invariant })

  run aTaskRunsAfterItsActorHasStoppedTest =
    init.then(startsOn("own")).then(stopBeforeTheTask).expect(all {
      not(alive), seen == ["stopped", "task"], ranOn == "own", invariant,
    })

  // Negative controls: `invariant` rejects each broken rule.
  run brokenSystemContextTest =
    initSystemContext.then(startsOn("own")).then(handOver)
      .expect(all { ranOn == "default", not(tasksRunOnTheDispatcherOfTheActor) })

  run brokenAfterTheTurnTest =
    initAfterTheTurn.then(startsOn("own")).then(waitForTheTask)
      .expect(all { seen == ["turn ends", "task"], not(tasksRunBesideTheTurn) })

  run brokenGoWithTheActorTest =
    initGoWithTheActor.then(startsOn("own")).then(stopBeforeTheTask)
      .expect(all { seen == ["stopped"], not(everyTaskRuns) })
}

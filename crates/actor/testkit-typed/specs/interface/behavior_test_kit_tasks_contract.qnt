// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// When the synchronous test kit runs the tasks that a behavior hands to its
// execution context.
//
// Apache Pekko v2.0.0, `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/
// testkit/typed/internal`:
// - `ControlledExecutor.scala:26-44`: the executor keeps its tasks. They run in
//   the order they came, and a task of a task comes behind the others.
// - `ActorSystemStub.scala:99-100` and `StubbedActorContext.scala:114-133, 170,
//   175-179`: an actor and its children share the executor of their system.
// - `BehaviorTestKitImpl.scala:52-65`: the tasks run once a behavior has started.
//   The kit of a child starts in the turn of the parent, so what the parent has
//   handed over in this turn runs there.
// - `:153-185` of the same file: the tasks run after a message. What a task
//   throws ends the call as a failure of the behavior does, with `PostStop`. The
//   tasks behind it stay.
// - `:153-161, 189-204` of the same file: neither a signal nor a message that
//   fails runs tasks.
// Pekko has no test for this.
//
// Nothing differs from Pekko on purpose.
//
// `rule` is "pekko" for the model. The other values break it; the runs that
// start with their `init*` action show that `invariant` rejects them.
module behavior_test_kit_tasks {
  var rule: str
  // The tasks that the executor keeps after the last call, the oldest first.
  var waiting: List[str]
  // What happened in the last call, in this order: a task ran, a turn ended, or
  // the behavior got `PostStop`.
  var did: List[str]
  // Whether the last call threw.
  var threw: bool
  // The last call, and the tasks that were there or came in it, in this order.
  var call: str
  var came: List[str]

  // The tasks among the things that happened.
  pure def tasksOf(happened: List[str]): List[str] = happened.select(e => e != "turn" and e != "postStop")

  // A behavior starts and hands over a task.
  action initWith(broken: str): bool = all {
    rule' = broken, waiting' = [], did' = ["turn", "start"], threw' = false, call' = "new", came' = ["start"],
  }

  action init = initWith("pekko")
  // The tasks of a message run where the behavior hands them over.
  action initInPlace = initWith("inPlace")
  // A task of a task runs before the ones that came earlier.
  action initNestedFirst = initWith("nestedFirst")
  // The tasks of a message wait for the next one.
  action initWaitForTheNext = initWith("waitForTheNext")
  // A signal runs the tasks as a message does.
  action initAfterSignals = initWith("afterSignals")
  // The start of a child leaves the tasks to the end of the turn.
  action initChildWaits = initWith("childWaits")
  // What a task throws is lost.
  action initSwallows = initWith("swallows")
  // The tasks behind one that throws are dropped.
  action initForgetsTheRest = initWith("forgetsTheRest")

  // The behavior hands over `tasks` in the call `name`.
  action calls(name: str, tasks: List[str], happened: List[str], left: List[str], failed: bool): bool = all {
    call' = name, came' = waiting.concat(tasks), did' = happened, waiting' = left, threw' = failed, rule' = rule,
  }

  // The behavior handles a message and hands over "one" and "two". Then "one"
  // hands over "nested".
  action message = all {
    rule != "waitForTheNext",
    calls("message", ["one", "two", "nested"],
      if (rule == "inPlace") waiting.concat(["one", "nested", "two", "turn"])
      else ["turn"].concat(waiting)
        .concat(if (rule == "nestedFirst") ["one", "nested", "two"] else ["one", "two", "nested"]),
      [], false),
  }

  // The same where the tasks of a message wait for the next one.
  action messageBeforeItsTasks = all {
    rule == "waitForTheNext",
    calls("message", ["one", "two"], waiting.concat(["turn"]), ["one", "two"], false),
  }

  // The behavior handles a signal and hands over "late".
  action signal = all {
    waiting.length() < 2,
    if (rule == "afterSignals") calls("signal", ["late"], ["turn"].concat(waiting).append("late"), [], false)
    else calls("signal", ["late"], ["turn"], waiting.append("late"), false),
  }

  // The behavior hands over "late" and fails.
  action failMessage = all {
    waiting.length() < 2,
    calls("failMessage", ["late"], ["postStop"], waiting.append("late"), true),
  }

  // The behavior handles a message and hands over "boom", which throws, and
  // "late".
  action failTask =
    if (rule == "swallows")
      calls("failTask", ["boom", "late"], ["turn"].concat(waiting).concat(["boom", "late"]), [], false)
    else
      calls("failTask", ["boom", "late"], ["turn"].concat(waiting).concat(["boom", "postStop"]),
        if (rule == "forgetsTheRest") [] else ["late"], true)

  // The behavior hands over "parent" and spawns a child, which hands over
  // "child" while it starts. The turn goes on after that.
  action spawnChild =
    calls("spawnChild", ["parent", "child"],
      if (rule == "childWaits") ["turn"].concat(waiting).concat(["parent", "child"])
      else waiting.concat(["parent", "child", "turn"]),
      [], false)

  // The behavior hands over "parent" and spawns a message adapter, which is a
  // child too. The turn goes on after that.
  action spawnAdapter =
    calls("spawnAdapter", ["parent"],
      if (rule == "childWaits") ["turn"].concat(waiting).append("parent") else waiting.concat(["parent", "turn"]),
      [], false)

  action step = any { message, messageBeforeItsTasks, signal, failMessage, failTask, spawnChild, spawnAdapter }

  // The tasks run in the order they came, and those that have not run stay.
  val tasksKeepTheirOrder = tasksOf(did).concat(waiting) == came
  // A message, a start, and a child leave no task behind.
  val callsLeaveNoTask = Set("signal", "failMessage", "failTask").contains(call) or waiting == []
  // The tasks of a message run after the turn.
  val tasksFollowTheTurn = not(Set("new", "message", "failTask").contains(call)) or did[0] == "turn"
  // A signal and a message that fails run no task.
  val noTasksAfterSignalsAndFailures = not(Set("signal", "failMessage").contains(call)) or tasksOf(did) == []
  // The start of a child runs the tasks within the turn of the parent.
  val childrenRunTheTasks =
    not(Set("spawnChild", "spawnAdapter").contains(call)) or did[did.length() - 1] == "turn"
  // A task that throws fails the call and the behavior.
  val failedTasksFailTheCall = call != "failTask" or (threw and did[did.length() - 1] == "postStop")
  val invariant = all {
    tasksKeepTheirOrder, callsLeaveNoTask, tasksFollowTheTurn, noTasksAfterSignalsAndFailures, childrenRunTheTasks,
    failedTasksFailTheCall,
  }

  run tasksRunAfterTheMessageInTheirOrderTest =
    init.then(message).expect(all { did == ["turn", "one", "two", "nested"], waiting == [], invariant })

  run tasksOfASignalWaitForTheNextMessageTest =
    init.then(signal).expect(all { did == ["turn"], waiting == ["late"], invariant })
      .then(message).expect(all { did == ["turn", "late", "one", "two", "nested"], waiting == [], invariant })

  run aMessageThatFailsRunsNoTaskTest =
    init.then(failMessage).expect(all { did == ["postStop"], waiting == ["late"], threw, invariant })
      .then(message).expect(all { did == ["turn", "late", "one", "two", "nested"], not(threw), invariant })

  run aTaskThatThrowsFailsTheBehaviorTest =
    init.then(failTask).expect(all { did == ["turn", "boom", "postStop"], waiting == ["late"], threw, invariant })

  run aChildRunsTheTasksOfItsParentTest =
    init.then(signal).then(spawnChild).expect(all { did == ["late", "parent", "child", "turn"], invariant })
      .then(spawnAdapter).expect(all { did == ["parent", "turn"], invariant })

  // Negative controls: `invariant` rejects each broken rule.
  run brokenInPlaceTest =
    initInPlace.then(message)
      .expect(all { did == ["one", "nested", "two", "turn"], not(tasksFollowTheTurn) })

  run brokenNestedFirstTest =
    initNestedFirst.then(message)
      .expect(all { did == ["turn", "one", "nested", "two"], not(tasksKeepTheirOrder) })

  run brokenWaitForTheNextTest =
    initWaitForTheNext.then(messageBeforeItsTasks)
      .expect(all { did == ["turn"], waiting == ["one", "two"], not(callsLeaveNoTask) })

  run brokenAfterSignalsTest =
    initAfterSignals.then(signal).expect(all { did == ["turn", "late"], not(noTasksAfterSignalsAndFailures) })

  run brokenChildWaitsTest =
    initChildWaits.then(spawnChild)
      .expect(all { did == ["turn", "parent", "child"], not(childrenRunTheTasks) })

  run brokenSwallowsTest =
    initSwallows.then(failTask)
      .expect(all { did == ["turn", "boom", "late"], not(threw), not(failedTasksFailTheCall) })

  run brokenForgetsTheRestTest =
    initForgetsTheRest.then(failTask).expect(all { waiting == [], not(tasksKeepTheirOrder) })
}

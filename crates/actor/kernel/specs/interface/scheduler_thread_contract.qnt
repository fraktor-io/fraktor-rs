// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// What the thread of the default scheduler does while its system starts, and what becomes of it when
// that start fails or somebody ends the system.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// actor/src/main/scala/org/apache/pekko/ unless they name another module.
//
// The start of a system, as far as others take part in it:
//
// 1. The system makes the scheduler, which starts its thread at once: actor/ActorSystem.scala:996,
//    actor/LightArrayRevolverScheduler.scala:267 and 373.
// 2. It starts the loggers and waits for their answers: actor/ActorSystem.scala:1095,
//    actor/ActorRefProvider.scala:626, event/Logging.scala:223-226.
// 3. It makes the extensions of the libraries: actor/ActorSystem.scala:1103-1104.
// 4. The one who started the system gets it, or an error: actor/ActorSystem.scala:1106-1111.
//
// Loggers and extensions have the system before the start is over. They can book tasks and end it.
//
// The promises:
//
// - `dueTasksRun`. A task that is due runs when the thread is free, while the system still starts as well as
//   later. It follows from the place of step 1.
// - `aFailureIsHeard`. When an extension of a library fails, so does the start, though a task still runs on
//   the thread. `terminate()` waits for nothing: actor/ActorSystem.scala:1107-1111. Test in Pekko, for the
//   failure alone: "fail the actor system if a library-extension fails to start",
//   actor-tests/src/test/scala/org/apache/pekko/actor/ExtensionSpec.scala:154-163.
// - `noThreadIsLeft`. Once the start is over, and has failed or somebody has told the system to end, the
//   thread goes as soon as the task on it has returned: actor/ActorSystem.scala:1093 and 1107-1111,
//   actor/LightArrayRevolverScheduler.scala:188-205 and 361-366. The system that goes on keeps the thread.
// - `whatWaitsIsDropped`. A task that is not due yet does not run when the system ends:
//   actor/LightArrayRevolverScheduler.scala:200-204.
// - `noExtensionInAnEndingSystem`. The start makes the extensions of the libraries, once each, unless somebody
//   has told the system to end before: actor/ActorSystem.scala:1103-1104.
//
// Only the failure has a test in Pekko. The others follow from the lines above.
//
// Where Pekko promises less than one might expect:
//
// - A start that goes on after somebody has told the system to end returns the system, or throws
//   IllegalStateException, because an ending system takes no more actors: actor/ActorSystem.scala:1099-1101,
//   actor/dungeon/Children.scala:314. Here the start is over in both cases, and the model does not say how.
// - The start looks once whether the system has been told to end. One who tells it right after that look does
//   not stop the extensions. So `systemIsTold` counts for the extensions in the first stage only.
// - The thread goes when it next looks, not at once.
//
// What users do here comes one at a time, and the system comes to rest in between.
//
// The model leaves out:
//
// - a task that is due but has not begun when the system is told to end. The thread may still run it;
// - tasks that ask to run on close: `Scheduler.TaskRunOnClose`;
// - how long the end of the system waits for the task on the thread: `pekko.scheduler.shutdown-timeout`;
// - a logger that fails or does not answer in time. The start then fails as it does for an extension;
// - the scheduler that a user has given to the system, and the refusal of the thread: thread_names.qnt;
// - a thread that fails: actor/LightArrayRevolverScheduler.scala:307-329.
//
// The replay is crates/actor/bundle/tests/scheduler_thread_mbt_test.rs. It starts real systems.

module scheduler_thread {
  // Where the start is. The holder of the system is the logger, then the one who makes the extension, then
  // the one who started the system.
  type Stage = str
  pure val AtTheLogger: Stage = "AtTheLogger"
  pure val AtTheExtension: Stage = "AtTheExtension"
  pure val Over: Stage = "Over"
  pure val Stages = Set(AtTheLogger, AtTheExtension, Over)
  pure val Never: Stage = "Never"

  // The nth task that is booked has the place `n`.
  pure val MaxTasks = 3
  pure val Tasks = 1.to(MaxTasks)

  type Contract = {
    stage: Stage,
    // Whether the extension has failed.
    hasFailed: bool,
    // The stage in which somebody told the system to end.
    toldAt: Stage,
    // How often the start has begun to make the extension.
    extensions: int,
    booked: int,
    due: Set[int],
    begun: Set[int],
    returned: Set[int],
    // Nobody looks for the thread before the start is over. Until then it counts as there.
    hasThread: bool,
  }

  pure val Fresh: Contract = {
    stage: AtTheLogger, hasFailed: false, toldAt: Never, extensions: 0,
    booked: 0, due: Set(), begun: Set(), returned: Set(), hasThread: true,
  }

  pure def isEnding(c: Contract): bool = c.hasFailed or c.toldAt != Never
  // At most one, because the tasks run on the thread of the scheduler.
  pure def running(c: Contract): Set[int] = c.begun.exclude(c.returned)
  pure def waiting(c: Contract): Set[int] = c.due.exclude(c.begun)

  // The promises, for a system at rest.
  pure def dueTasksRun(c: Contract): bool = not(isEnding(c)) and running(c) == Set() implies waiting(c) == Set()
  pure def aFailureIsHeard(c: Contract): bool = c.hasFailed implies c.stage == Over
  pure def noThreadIsLeft(c: Contract): bool =
    c.hasThread != (c.stage == Over and isEnding(c) and running(c) == Set())
  pure def whatWaitsIsDropped(c: Contract): bool = c.begun.subseteq(c.due)
  pure def noExtensionInAnEndingSystem(c: Contract): bool =
    c.extensions == (if (c.stage == AtTheLogger or c.toldAt == AtTheLogger) 0 else 1)
  pure def contractHolds(c: Contract): bool = and {
    dueTasksRun(c), aFailureIsHeard(c), noThreadIsLeft(c), whatWaitsIsDropped(c), noExtensionInAnEndingSystem(c),
  }

  var s: Contract

  // What the system does by itself: a free thread takes the task that waits, or goes.
  pure def atRest(c: Contract): Contract = {
    ...c,
    begun: if (running(c) == Set() and not(isEnding(c))) c.begun.union(waiting(c)) else c.begun,
    hasThread: not(c.stage == Over and isEnding(c) and running(c) == Set()),
  }
  action go(c: Contract): bool = s' = atRest(c)
  action init = go(Fresh)

  pure def withTask(c: Contract, isDue: bool): Contract =
    { ...c, booked: c.booked + 1, due: if (isDue) c.due.union(Set(c.booked + 1)) else c.due }

  // The holder of the system books a task. One that is not due stays so.
  action bookOf(isDue: bool): bool =
    all { s.booked < MaxTasks, not(isEnding(s)), waiting(s) == Set(), go(withTask(s, isDue)) }
  action taskIsBooked = { nondet isDue = Bool.oneOf() bookOf(isDue) }
  action taskReturns = all { running(s) != Set(), go({ ...s, returned: s.begun }) }

  action loggerAnswers = all {
    s.stage == AtTheLogger,
    go(if (isEnding(s)) { ...s, stage: Over } else { ...s, stage: AtTheExtension, extensions: s.extensions + 1 }),
  }
  action extensionIsMade = all { s.stage == AtTheExtension, go({ ...s, stage: Over }) }

  // The one who makes the extension returns an error or panics.
  pure val Failures = Set("Error", "Panic")
  action extensionFails = {
    nondet how = Failures.oneOf()
    all { s.stage == AtTheExtension, waiting(s) == Set(), go({ ...s, stage: Over, hasFailed: true }) }
  }

  // The holder of the system tells it to end, or the task on the thread of the scheduler does.
  pure val Tellers = Set("Holder", "Task")
  action tellOf(teller: str): bool = all {
    not(isEnding(s)), waiting(s) == Set(), teller == "Task" implies running(s) != Set(),
    go({ ...s, toldAt: s.stage }),
  }
  action systemIsTold = { nondet teller = Tellers.oneOf() tellOf(teller) }

  // No walk has more than nine steps: three tasks that begin and return, and three others.
  action step = any { taskIsBooked, taskReturns, loggerAnswers, extensionIsMade, extensionFails, systemIsTold }

  val invariant = contractHolds(s)

  // The proof by induction starts from every state in which the promises hold and the records look like
  // this. `anyRecords` below gives each of these states.
  pure def looksRight(c: Contract): bool = and {
    c.due.subseteq(1.to(c.booked)),
    c.returned.subseteq(c.begun),
    Tasks.forall(n => Tasks.forall(m => n.in(running(c)) and m.in(running(c)) implies n == m)),
    Tasks.forall(n => Tasks.forall(m => n.in(waiting(c)) and m.in(waiting(c)) implies n == m)),
    isEnding(c) implies waiting(c) == Set(),
    c.toldAt == AtTheExtension implies c.stage != AtTheLogger,
    c.toldAt == Over implies c.stage == Over and not(c.hasFailed),
    c.toldAt == AtTheLogger implies c.stage != AtTheExtension and not(c.hasFailed),
  }
  val isGood = invariant and looksRight(s)

  action anyRecords = {
    nondet stage = Stages.oneOf()
    nondet hasFailed = Bool.oneOf()
    nondet toldAt = Stages.union(Set(Never)).oneOf()
    nondet booked = 0.to(MaxTasks).oneOf()
    nondet due = Tasks.powerset().oneOf()
    nondet begun = Tasks.powerset().oneOf()
    nondet returned = Tasks.powerset().oneOf()
    nondet hasThread = Bool.oneOf()
    s' = {
      stage: stage, hasFailed: hasFailed, toldAt: toldAt,
      // `noExtensionInAnEndingSystem` leaves no other number.
      extensions: if (stage == AtTheLogger or toldAt == AtTheLogger) 0 else 1,
      booked: booked, due: due, begun: begun, returned: returned, hasThread: hasThread,
    }
  }

  // Broken versions. None is part of `step`; each run below names what catches it.

  // The scheduler starts last, so nothing runs before the start is over.
  action bookBugWaitsForTheStart = all {
    s.booked < MaxTasks, not(isEnding(s)), waiting(s) == Set(), running(s) == Set(), s.stage != Over,
    s' = withTask(s, true),
  }
  action answerBugMakesTheExtension = all {
    s.stage == AtTheLogger, isEnding(s), go({ ...s, stage: AtTheExtension, extensions: 1 }),
  }
  pure def failed(c: Contract): Contract = { ...c, stage: Over, hasFailed: true }
  val mayFail = s.stage == AtTheExtension and waiting(s) == Set()
  action failBugLeavesTheThread = {
    nondet how = Failures.oneOf()
    all { mayFail, running(s) == Set(), s' = failed(s) }
  }
  // The start waits for the task, however long it runs.
  action failBugWaitsForTheTask = {
    nondet how = Failures.oneOf()
    all { mayFail, running(s) != Set(), s' = { ...s, hasFailed: true } }
  }
  // The scheduler runs all that it still has when it closes.
  action failBugRunsWhatWaits = {
    nondet how = Failures.oneOf()
    val booked = 1.to(s.booked)
    all { mayFail, running(s) == Set(), booked != s.begun, go({ ...failed(s), begun: booked, returned: booked }) }
  }
  action returnBugLeavesTheThread =
    all { s.stage == Over, isEnding(s), running(s) != Set(), s' = { ...s, returned: s.begun } }

  run aTaskOfALoggerRunsDuringTheStartTest =
    init.then(bookOf(true)).expect(invariant and s.stage == AtTheLogger and s.begun == Set(1))
      .then(bookOf(true)).expect(invariant and s.begun == Set(1))
      .then(taskReturns).expect(invariant and s.stage == AtTheLogger and s.begun == Set(1, 2))

  run aTaskOfAnExtensionRunsDuringTheStartTest =
    init.then(loggerAnswers).then(bookOf(true))
      .expect(invariant and s.stage == AtTheExtension and s.begun == Set(1))
      .then(extensionIsMade).expect(invariant and s.stage == Over and s.hasThread)

  run aFailedStartLeavesNoThreadTest =
    init.then(bookOf(false)).then(loggerAnswers).then(extensionFails)
      .expect(invariant and s.stage == Over and not(s.hasThread) and s.begun == Set())

  run aTaskHoldsTheThreadOfAFailedStartTest =
    init.then(bookOf(true)).then(loggerAnswers).then(extensionFails)
      .expect(invariant and s.stage == Over and s.hasThread)
      .then(taskReturns).expect(invariant and not(s.hasThread))

  run anEndingSystemMakesNoExtensionTest =
    init.then(tellOf("Holder")).then(loggerAnswers)
      .expect(invariant and s.stage == Over and s.extensions == 0 and not(s.hasThread))

  run aTaskEndsTheSystemDuringTheStartTest =
    init.then(bookOf(true)).then(tellOf("Task")).then(loggerAnswers)
      .expect(invariant and s.extensions == 0 and s.hasThread)
      .then(taskReturns).expect(invariant and not(s.hasThread))

  run oneWhoTellsTheSystemLaterGetsTheExtensionTest =
    init.then(loggerAnswers).then(tellOf("Holder")).then(extensionIsMade)
      .expect(invariant and s.extensions == 1 and not(s.hasThread))

  run theUserEndsTheSystemTest =
    init.then(loggerAnswers).then(extensionIsMade).then(bookOf(false)).then(bookOf(true))
      .expect(invariant and s.begun == Set(2))
      .then(tellOf("Task")).expect(invariant and s.hasThread)
      .then(taskReturns).expect(invariant and not(s.hasThread) and s.begun == Set(2))

  run bookBugWaitsForTheStartTest = init.then(bookBugWaitsForTheStart).expect(not(dueTasksRun(s)))

  run answerBugMakesTheExtensionTest =
    init.then(tellOf("Holder")).then(answerBugMakesTheExtension).expect(not(noExtensionInAnEndingSystem(s)))

  run failBugLeavesTheThreadTest =
    init.then(loggerAnswers).then(failBugLeavesTheThread).expect(aFailureIsHeard(s) and not(noThreadIsLeft(s)))

  run failBugWaitsForTheTaskTest =
    init.then(bookOf(true)).then(loggerAnswers).then(failBugWaitsForTheTask)
      .expect(noThreadIsLeft(s) and not(aFailureIsHeard(s)))

  run failBugRunsWhatWaitsTest =
    init.then(bookOf(false)).then(loggerAnswers).then(failBugRunsWhatWaits)
      .expect(noThreadIsLeft(s) and not(whatWaitsIsDropped(s)))

  run returnBugLeavesTheThreadTest =
    init.then(bookOf(true)).then(loggerAnswers).then(extensionFails).then(returnBugLeavesTheThread)
      .expect(whatWaitsIsDropped(s) and not(noThreadIsLeft(s)))
}

// The proof: `isGood` holds at the start, and each step from any state in which it holds keeps it.
module scheduler_thread_induction {
  import scheduler_thread as scheduler

  // Whether this is the free start of a step.
  var isAnywhere: bool
  action init = any {
    all { isAnywhere' = false, scheduler::init },
    all { isAnywhere' = true, scheduler::anyRecords },
  }
  action step = all { isAnywhere, scheduler::isGood, isAnywhere' = false, scheduler::step }
  // The checker takes the parts of a `forall` one by one.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => scheduler::isGood)
}

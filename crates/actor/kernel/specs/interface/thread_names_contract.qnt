// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// How the threads that an actor system asks for are named and numbered, what the one who asks hears,
// and what the log says when a task fails.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// actor/src/main/scala/org/apache/pekko/ unless they name another module.
//
// What another model imports: the module `thread_names_rules`, and nothing else. It carries one more
// variable, `var s: Contract`, tells it what happens with the functions under "What users and the
// system do", "What the platform does" and "What can be seen", and checks `contractHolds(s, quiet)`.
// `quiet` says that the system has no step left, whatever users have still to do. `thread_names`
// below uses the rules in this way.
//
// The promises:
//
// - `runsOnce`. A thread that has started runs the task that it was asked for, once. A task whose
//   thread was refused never runs. Test in Pekko: "have a working thread factory",
//   actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/ActorSystemSpec.scala:155-163.
// - `answersAreTrue`. The one who asks hears whether the thread has started, and hears it whatever the
//   task does: `Thread.start` returns, or throws when the platform has no thread to give.
// - `numberedInTurn`. The nth thread that a system is asked for has the number n, whoever asks and
//   whichever copy of the factory is asked. The number is taken before the thread starts, so a refused
//   thread keeps its number: dispatch/ThreadPoolBuilder.scala:251. A copy with another name counts with
//   the counter of the original: dispatch/ThreadPoolBuilder.scala:240 and 253.
// - `namedAfterTheFactory`. A thread is called `<name of the factory>-<number>`:
//   dispatch/ThreadPoolBuilder.scala:251. The factory of the system has the name of the system:
//   actor/ActorSystem.scala:926-927. A pool has a copy called `<system>-<dispatcher id>`:
//   dispatch/AbstractDispatcher.scala:517-520, dispatch/ForkJoinExecutorConfigurator.scala:155-161.
//   Tests in Pekko, for the pools only:
//   actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:237-271.
// - `theSchedulerIsFirst`. The default scheduler asks for its thread when the system makes it, before
//   anybody else has the factory, through a copy called `<system>-scheduler`: actor/ActorSystem.scala:996
//   and 1177-1185, actor/LightArrayRevolverScheduler.scala:267 and 373. A system whose user has given it
//   another scheduler has no thread of the default one.
// - `noSystemWithoutItsScheduler`. When the platform refuses the thread of the default scheduler, the start
//   of the system fails with that error, so the user gets no system, and nobody asks for another thread.
//   The scheduler starts its thread in its constructor (actor/LightArrayRevolverScheduler.scala:373), and
//   the constructor of the system calls that one (actor/ActorSystem.scala:996).
// - `theExitThreadIsNotOfTheFactory`. A system that ends the process after itself starts one thread more
//   when it ends, for the case that its end takes too long. It does not ask its factory for this thread,
//   which is called `CoordinatedShutdown-exit` and has no number: actor/CoordinatedShutdown.scala:248-263.
// - `oneLinePerFailure`. When a task fails, its thread writes one line to the log of the system and ends:
//   `Uncaught error from thread [<name>]`, actor/ActorSystem.scala:875-880. A task that returns leaves no
//   line. The factory of the system gives this handler to each thread, and so does every copy:
//   actor/ActorSystem.scala:926-927, dispatch/ThreadPoolBuilder.scala:253 and 255-260.
//
// Only the first promise, and the names of the pools, have a test in Pekko. The others follow from the
// lines above.
//
// Where Pekko promises less than one might expect:
//
// - A task may begin before the one who asked for its thread has heard of the start.
// - Users who ask at the same time do not know which of them gets the lower number. Here a request gets
//   its place at the moment at which it takes its number.
// - A pool may ask at any time, so the threads of a user need not have numbers next to each other.
// - The scheduler that a user has given to the system gets the copy called `<system>-scheduler` as well
//   (actor/ActorSystem.scala:1184). What it does with it is up to that user.
// - The factory does not know whether its system still runs. It works after the end of the system, and so
//   does the log.
//
// A request here is two calls in Pekko: `newThread`, and the `start` that follows it. It gets its place
// and its number with the first. What the platform does with it comes later, and others may ask in
// between.
//
// The model leaves out:
//
// - a thread that is made and never started. It keeps its number, as a refused one does:
//   dispatch/ThreadPoolBuilder.scala:251;
// - a failure that is fatal, which ends the process or the system: actor/ActorSystem.scala:881-899,
//   docs/pekko-differences/1397-fatal-error.yaml and 2399-refused-thread.yaml;
// - the level of the log and its filter, which may drop the line: actor/ActorSystem.scala:987-994;
// - a start of the system that fails for another reason than a refused thread;
// - a system that does not end the process after itself, as is the default. It starts no thread for that:
//   actor/CoordinatedShutdown.scala:248;
// - the exit of the process, and a refused thread for it: docs/pekko-differences/2399-refused-thread.yaml;
// - whether a thread keeps the process alive: docs/pekko-differences/2399-process-ends-with-main.yaml;
// - when the scheduler starts during the start of the system: scheduler_thread.qnt;
// - a failure on the thread of the default scheduler, which another thread replaces:
//   actor/LightArrayRevolverScheduler.scala:307-329;
// - virtual threads: dispatch/AbstractDispatcher.scala:456-466.
//
// CAUTION (2026-12-12, #1397): a fatal failure of a task, such as a stack overflow, is a `Throwable` that a
// JVM thread can still log (actor/ActorSystem.scala:881-899). In Rust a stack overflow, and every panic under
// `panic = "abort"`, ends the process at once, so its thread writes no line. `oneLinePerFailure` speaks of
// panics that unwind. Recorded in docs/pekko-differences/1397-fatal-error.yaml.
//
// CAUTION (2026-12-24, #2399): the threads of a Pekko system are not daemon threads (`pekko.daemonic = off`,
// reference.conf:85-86), so they keep the JVM alive after `main` has returned. A Rust process ends when `main`
// returns, whatever these threads do. A program waits for `ActorSystem::when_terminated` to live as long as
// its system. Recorded in docs/pekko-differences/2399-process-ends-with-main.yaml.
//
// The replay is crates/actor/bundle/tests/thread_names_mbt_test.rs. It runs the walks on real systems
// whose platform starts, refuses and holds back each thread as the walk says. The pools of fraktor start
// their threads without that platform, so the thread of `poolAsks` starts at once, as it does here. The
// replay uses one kind of pool. crates/actor/bundle/tests/system_thread_numbers_test.rs checks the numbers
// of the other kinds.

// The contract as pure functions. This is the module to import.
module thread_names_rules {
  // The system is called `sys`. Quint cannot join strings, so the names made from it are written out.
  pure val SystemName = "sys"
  pure val SchedulerName = "sys-scheduler"

  // The thread called `<factory>-<number>`.
  type ThreadName = { factory: str, number: int }
  pure val Nowhere: ThreadName = { factory: "", number: 0 }

  // The thread that ends the process when the end of the system takes too long.
  pure val ExitThread = "CoordinatedShutdown-exit"
  pure val NoThread = ""

  // Which scheduler the system has.
  type Scheduler = str
  pure val DefaultScheduler: Scheduler = "DefaultScheduler"
  pure val UsersScheduler: Scheduler = "UsersScheduler"

  // Who asks for a thread. A scheduler that a user has given to the system asks as a user.
  type Asker = str
  pure val User: Asker = "User"
  pure val TheScheduler: Asker = "TheScheduler"
  pure val Pool: Asker = "Pool"

  type Outcome = str
  pure val Open: Outcome = "Open"
  pure val Started: Outcome = "Started"
  pure val Refused: Outcome = "Refused"

  // The nth request has the place `n` in each table.
  pure val MaxRequests = 4
  pure val Places = 1.to(MaxRequests)

  type Contract = {
    scheduler: Scheduler,
    // Whether the user has the system. Its start hands it over as the last thing.
    isUp: bool,
    // How many threads have been asked for.
    asked: int,
    // Who asked, and the name of the factory that was asked.
    by: int -> Asker,
    factory: int -> str,
    // What the platform has done, and what the one who asked has heard.
    platform: int -> Outcome,
    answer: int -> Outcome,
    // How often the task has begun, and the name of the thread on which it began last.
    runs: int -> int,
    ranOn: int -> ThreadName,
    // The thread that the system has started when it ended.
    exitThread: str,
    // The requests whose task has failed, and how many lines of the log say so of their threads.
    failed: Set[int],
    lines: int -> int,
  }

  pure def fresh(scheduler: Scheduler): Contract = {
    scheduler: scheduler, isUp: false,
    asked: 0, by: Places.mapBy(_ => User), factory: Places.mapBy(_ => ""),
    platform: Places.mapBy(_ => Open), answer: Places.mapBy(_ => Open),
    runs: Places.mapBy(_ => 0), ranOn: Places.mapBy(_ => Nowhere), exitThread: NoThread,
    failed: Set(), lines: Places.mapBy(_ => 0),
  }

  // What users and the system do. The request gets its place when it takes its number.
  pure def ask(c: Contract, by: Asker, factory: str): Contract =
    { ...c, asked: c.asked + 1, by: c.by.set(c.asked + 1, by), factory: c.factory.set(c.asked + 1, factory) }
  pure def endInFailure(c: Contract, n: int): Contract = { ...c, failed: c.failed.union(Set(n)) }

  // What the platform does.
  pure def decide(c: Contract, n: int, outcome: Outcome): Contract =
    { ...c, platform: c.platform.set(n, outcome) }

  // What can be seen.
  pure def answer(c: Contract, n: int, outcome: Outcome): Contract =
    { ...c, answer: c.answer.set(n, outcome) }
  pure def begin(c: Contract, n: int, thread: ThreadName): Contract =
    { ...c, runs: c.runs.setBy(n, times => times + 1), ranOn: c.ranOn.set(n, thread) }
  pure def handOver(c: Contract): Contract = { ...c, isUp: true }
  pure def endWith(c: Contract, thread: str): Contract = { ...c, exitThread: thread }
  pure def addLine(c: Contract, n: int): Contract = { ...c, lines: c.lines.setBy(n, lines => lines + 1) }

  // The promises.
  pure def everyRequest(c: Contract, holds: int => bool): bool =
    Places.forall(n => n <= c.asked implies holds(n))
  pure def everyThread(c: Contract, holds: (int, ThreadName) => bool): bool =
    everyRequest(c, n => c.runs.get(n) > 0 implies holds(n, c.ranOn.get(n)))

  pure def runsOnce(c: Contract, quiet: bool): bool = everyRequest(c, n => and {
    c.runs.get(n) <= 1,
    c.runs.get(n) > 0 implies c.platform.get(n) == Started,
    quiet and c.answer.get(n) == Started implies c.runs.get(n) > 0,
  })

  pure def answersAreTrue(c: Contract, quiet: bool): bool = everyRequest(c, n =>
    if (c.answer.get(n) == Open) not(quiet) else c.answer.get(n) == c.platform.get(n))

  pure def numberedInTurn(c: Contract): bool = everyThread(c, (n, thread) => thread.number == n)

  pure def namedAfterTheFactory(c: Contract): bool =
    everyThread(c, (n, thread) => thread.factory == c.factory.get(n))

  pure def theSchedulerIsFirst(c: Contract): bool = and {
    everyRequest(c, n => c.by.get(n) == TheScheduler implies n == 1 and c.scheduler == DefaultScheduler),
    c.scheduler == DefaultScheduler implies and {
      c.asked > 0,
      c.by.get(1) == TheScheduler and c.factory.get(1) == SchedulerName,
    },
  }

  pure def startIsRefused(c: Contract): bool = c.scheduler == DefaultScheduler and c.platform.get(1) == Refused
  pure def noSystemWithoutItsScheduler(c: Contract, quiet: bool): bool = and {
    c.isUp implies c.scheduler == UsersScheduler or c.platform.get(1) == Started,
    startIsRefused(c) implies c.asked == 1,
    quiet implies c.isUp != startIsRefused(c),
  }

  // That it takes no number follows from `numberedInTurn`.
  pure def theExitThreadIsNotOfTheFactory(c: Contract): bool = c.exitThread.in(Set(NoThread, ExitThread))

  pure def oneLinePerFailure(c: Contract): bool =
    everyRequest(c, n => c.lines.get(n) == (if (n.in(c.failed)) 1 else 0))

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    runsOnce(c, quiet),
    answersAreTrue(c, quiet),
    numberedInTurn(c),
    namedAfterTheFactory(c),
    theSchedulerIsFirst(c),
    noSystemWithoutItsScheduler(c, quiet),
    theExitThreadIsNotOfTheFactory(c),
    oneLinePerFailure(c),
  }
}

// The simplest system that keeps the contract: factories that share one counter.
module thread_names {
  import thread_names_rules.*

  pure val NewNames = Set("sys-a", "b")
  pure val PoolName = "sys-pool"
  pure val NoTask = 0

  type System = {
    // The last number that the counter gave.
    given: int,
    // The names of the factories in the hands of users outside of the tasks. Each task has the factory
    // that started it.
    held: Set[str],
    // Of the nth request: the number of its thread, and the request whose task asked.
    number: int -> int,
    askedBy: int -> int,
    // The requests whose task runs.
    running: Set[int],
    hasEnded: bool,
    // The requests that are left as they are. Only a broken version leaves one.
    abandoned: Set[int],
  }

  var s: Contract
  var system: System

  pure def withNumber(sys: System, n: int, number: int, askedBy: int): System =
    { ...sys, number: sys.number.set(n, number), askedBy: sys.askedBy.set(n, askedBy) }
  // The request `n` gets the next number, whichever factory is asked.
  pure def takeNumber(sys: System, n: int, askedBy: int): System =
    { ...withNumber(sys, n, sys.given + 1, askedBy), given: sys.given + 1 }

  // A new system whose counter has given `last`.
  pure def newSystem(last: int): System = {
    given: last, held: Set(SystemName), number: Places.mapBy(_ => 0), askedBy: Places.mapBy(_ => NoTask),
    running: Set(), hasEnded: false, abandoned: Set(),
  }

  // Requests that have gone all their way: a thread runs the task, or there is none.
  pure def askAndBegin(c: Contract, by: Asker, thread: ThreadName): Contract = {
    val n = c.asked + 1
    ask(c, by, thread.factory).decide(n, Started).answer(n, Started).begin(n, thread)
  }
  pure val WithoutThread: Contract =
    fresh(DefaultScheduler).ask(TheScheduler, SchedulerName).decide(1, Refused).answer(1, Refused)

  action start(c: Contract, sys: System): bool = all { s' = c, system' = sys }

  // The scheduler of the system has its thread before users can do anything.
  action initWithThread(scheduler: Scheduler, last: int, factory: str): bool = {
    val thread = { factory: factory, number: last + 1 }
    start(fresh(scheduler).askAndBegin(TheScheduler, thread).handOver(), takeNumber(newSystem(last), 1, NoTask))
  }
  action initWith(scheduler: Scheduler, last: int): bool =
    if (scheduler == DefaultScheduler) initWithThread(scheduler, last, SchedulerName)
    else start(fresh(scheduler).handOver(), newSystem(last))
  action initUp = {
    nondet scheduler = Set(DefaultScheduler, UsersScheduler).oneOf()
    initWith(scheduler, 0)
  }
  // The start has failed, and the user has nothing in hand.
  action initRefused = {
    val sys = takeNumber(newSystem(0), 1, NoTask)
    start(WithoutThread, { ...sys, held: Set(), hasEnded: true })
  }
  action init = any { initUp, initRefused }

  // Every step gives the contract and the system their next values.
  action go(c: Contract, sys: System): bool = all { s' = c, system' = sys }

  val open = Places.filter(n => n <= s.asked and not(n.in(system.abandoned)))
  val undecided = open.filter(n => s.platform.get(n) == Open)
  val unanswered = open.filter(n => s.platform.get(n) != Open and s.answer.get(n) == Open)
  val notBegun = open.filter(n => s.platform.get(n) == Started and s.runs.get(n) == 0)
  val quiet = undecided == Set() and unanswered == Set() and notBegun == Set()

  // A task that waits for the answer to its own request does nothing else.
  def waits(task: int): bool =
    Places.exists(n => n <= s.asked and system.askedBy.get(n) == task and s.answer.get(n) == Open)
  val active = system.running.filter(n => not(waits(n)))
  val mayAsk = s.asked < MaxRequests

  // What users do.
  action askOf(factory: str, askedBy: int): bool =
    all { mayAsk, go(ask(s, User, factory), takeNumber(system, s.asked + 1, askedBy)) }
  action userAsks = { nondet factory = system.held.oneOf() askOf(factory, NoTask) }
  action askFrom(n: int): bool = all { n.in(active), askOf(s.factory.get(n), n) }
  action taskAsks = { nondet n = active.oneOf() askFrom(n) }

  action endTask(n: int, c: Contract): bool =
    all { n.in(active), go(c, { ...system, running: system.running.exclude(Set(n)) }) }
  action taskReturns = { nondet n = active.oneOf() endTask(n, s) }
  // The thread writes the line before it ends.
  action failureOf(n: int): bool = endTask(n, s.endInFailure(n).addLine(n))
  action taskFails = { nondet n = active.oneOf() failureOf(n) }

  // The user gets a copy of `factory` with another name.
  action renameOf(factory: str, name: str): bool = all {
    factory.in(system.held), not(name.in(system.held)),
    go(s, { ...system, held: system.held.union(Set(name)) }),
  }
  action userRenames = {
    nondet factory = system.held.oneOf()
    nondet name = NewNames.oneOf()
    renameOf(factory, name)
  }

  // The system has given a copy to the user's scheduler when it made it. The user takes it from there.
  action userTakesTheSchedulersFactory = all {
    s.scheduler == UsersScheduler, system.held != Set(), not(SchedulerName.in(system.held)),
    go(s, { ...system, held: system.held.union(Set(SchedulerName)) }),
  }

  // The user ends the system and keeps the factories.
  action userEndsSystem = all { not(system.hasEnded), go(endWith(s, ExitThread), { ...system, hasEnded: true }) }
  // The user ends the system, and drops it and the factories, while something is under way. Otherwise
  // nothing is left to see.
  action userLetsGo = all {
    system.held != Set(), not(quiet) or active != Set(),
    go(endWith(s, ExitThread), { ...system, held: Set(), hasEnded: true }),
  }

  // What the platform does.
  action startOf(n: int): bool = all { n.in(undecided), go(decide(s, n, Started), system) }
  action platformStarts = { nondet n = undecided.oneOf() startOf(n) }
  action refusalOf(n: int): bool = all { n.in(undecided), go(decide(s, n, Refused), system) }
  action platformRefuses = { nondet n = undecided.oneOf() refusalOf(n) }

  // What the system does by itself.
  action answerOf(n: int): bool = all { n.in(unanswered), go(answer(s, n, s.platform.get(n)), system) }
  action askReturns = { nondet n = unanswered.oneOf() answerOf(n) }
  def threadOf(n: int): ThreadName = { factory: s.factory.get(n), number: system.number.get(n) }
  action beginAs(n: int, thread: ThreadName): bool = all {
    n.in(notBegun), go(begin(s, n, thread), { ...system, running: system.running.union(Set(n)) }),
  }
  action beginOf(n: int): bool = beginAs(n, threadOf(n))
  action taskBegins = { nondet n = notBegun.oneOf() beginOf(n) }

  // A pool gets a thread for itself.
  action poolAsks = all {
    mayAsk, not(system.hasEnded),
    go(
      askAndBegin(s, Pool, { factory: PoolName, number: system.given + 1 }),
      takeNumber(system, s.asked + 1, NoTask),
    ),
  }

  action stepWithoutPools = any {
    userAsks, taskAsks, taskReturns, userRenames, userEndsSystem, userLetsGo,
    platformStarts, platformRefuses, askReturns, taskBegins,
  }
  action step = any { stepWithoutPools, taskFails, userTakesTheSchedulersFactory, poolAsks }

  val invariant = contractHolds(s, quiet)

  // The proof by induction starts from every state in which the promises hold and the records look like
  // this. `anyRecords` below gives each of these states.
  pure val Names = NewNames.union(Set("", SystemName, SchedulerName, PoolName))
  pure def looksRight(c: Contract, sys: System): bool = and {
    c.asked.in(0.to(MaxRequests)),
    sys.given == c.asked,
    sys.held.subseteq(Names),
    sys.running.subseteq(Places),
    sys.running.forall(n => c.runs.get(n) > 0),
    c.failed.subseteq(Places),
    c.failed.forall(n => c.runs.get(n) > 0 and not(n.in(sys.running))),
    sys.abandoned == Set(),
    // The start is one step here.
    c.scheduler == DefaultScheduler implies c.platform.get(1) != Open,
    if (startIsRefused(c)) not(c.isUp) and sys.held == Set() and sys.hasEnded else c.isUp,
    c.exitThread == (if (c.isUp and sys.hasEnded) ExitThread else NoThread),
    Places.forall(n => and {
      c.by.get(n).in(Set(User, TheScheduler, Pool)),
      c.factory.get(n).in(Names),
      c.runs.get(n) >= 0,
      if (c.runs.get(n) == 0) c.ranOn.get(n) == Nowhere else n <= c.asked,
      if (n <= c.asked) sys.number.get(n) == n
      else sys.number.get(n) == 0 and c.platform.get(n) == Open and c.answer.get(n) == Open and c.lines.get(n) == 0,
      c.platform.get(n).in(Set(Open, Started, Refused)),
      sys.askedBy.get(n).in(NoTask.to(MaxRequests)),
    }),
  }
  val isGood = invariant and looksRight(s, system)

  pure def isQuiet(c: Contract, sys: System): bool =
    Places.forall(n => n <= c.asked and not(n.in(sys.abandoned)) implies and {
      c.platform.get(n) != Open,
      c.answer.get(n) != Open,
      c.platform.get(n) == Started implies c.runs.get(n) != 0,
    })

  action anyRecords = {
    nondet scheduler = Set(DefaultScheduler, UsersScheduler).oneOf()
    nondet asked = 0.to(MaxRequests).oneOf()
    nondet by = Places.setOfMaps(Set(User, TheScheduler, Pool)).oneOf()
    nondet factory = Places.setOfMaps(Names).oneOf()
    nondet platform = Places.setOfMaps(Set(Open, Started, Refused)).oneOf()
    nondet heard = Places.setOfMaps(Set(Open, Started, Refused)).oneOf()
    nondet begun = Places.powerset().oneOf()
    nondet running = Places.powerset().oneOf()
    nondet askedBy = Places.setOfMaps(NoTask.to(MaxRequests)).oneOf()
    nondet held = Names.powerset().oneOf()
    nondet hasEnded = Bool.oneOf()
    nondet failed = Places.powerset().oneOf()
    // `looksRight` leaves no other value.
    val isUp = scheduler == UsersScheduler or platform.get(1) != Refused
    val c = {
      scheduler: scheduler, isUp: isUp, exitThread: if (isUp and hasEnded) ExitThread else NoThread,
      asked: asked, by: by, factory: factory, platform: platform, answer: heard,
      runs: Places.mapBy(n => if (n.in(begun)) 1 else 0),
      ranOn: Places.mapBy(n => if (n.in(begun)) { factory: factory.get(n), number: n } else Nowhere),
      failed: failed, lines: Places.mapBy(n => if (n.in(failed)) 1 else 0),
    }
    val sys = {
      given: asked, held: held, number: Places.mapBy(n => if (n <= asked) n else 0), askedBy: askedBy,
      running: running, hasEnded: hasEnded, abandoned: Set(),
    }
    all { contractHolds(c, isQuiet(c, sys)), looksRight(c, sys), start(c, sys) }
  }

  // Broken versions. None is part of `step`; each run below names what catches it.
  action initBugCountsFromZero = {
    nondet scheduler = Set(DefaultScheduler, UsersScheduler).oneOf()
    initWith(scheduler, -1)
  }
  action initBugSchedulerHasTheSystemsName = initWithThread(DefaultScheduler, 0, SystemName)
  action initBugThreadBesideTheUsersScheduler = initWithThread(UsersScheduler, 0, SchedulerName)
  action initBugGoesOnWithoutItsScheduler = start(WithoutThread.handOver(), takeNumber(newSystem(0), 1, NoTask))

  // A copy with another name counts the threads that it starts.
  action askBugCountsAgain = {
    nondet factory = system.held.exclude(Set(SystemName)).oneOf()
    val number = Places.filter(n => n <= s.asked and s.factory.get(n) == factory).size() + 1
    all { mayAsk, go(ask(s, User, factory), withNumber(system, s.asked + 1, number, NoTask)) }
  }

  // A pool numbers its threads with a counter of its own. The guard leaves out the walks in which that
  // counter happens to agree with the one of the system.
  action poolBugCountsForItself = {
    val ofPool = Places.filter(n => n <= s.asked and s.by.get(n) == Pool).size()
    all {
      mayAsk, not(system.hasEnded), ofPool < s.asked,
      go(
        askAndBegin(s, Pool, { factory: PoolName, number: ofPool + 1 }),
        withNumber(system, s.asked + 1, ofPool + 1, NoTask),
      ),
    }
  }

  pure def abandon(sys: System, n: int): System = { ...sys, abandoned: sys.abandoned.union(Set(n)) }

  // The factory refuses by itself and does not ask the platform.
  action askBugNeedsTheSystem = {
    nondet factory = system.held.oneOf()
    val n = s.asked + 1
    all {
      mayAsk, system.hasEnded,
      go(ask(s, User, factory).answer(n, Refused), takeNumber(system, n, NoTask).abandon(n)),
    }
  }

  action refuseBugGivesTheNumberBack = {
    nondet n = undecided.oneOf()
    go(decide(s, n, Refused), { ...system, given: system.given - 1 })
  }

  // The one who asked fails and hears nothing.
  action refuseBugIsNotTold = {
    nondet n = undecided.oneOf()
    go(decide(s, n, Refused), system.abandon(n))
  }

  // The factory runs the task itself, on the thread of the one who asked.
  action refuseBugRunsTheTask = {
    nondet n = undecided.oneOf()
    go(decide(s, n, Refused).begin(n, threadOf(n)), system)
  }

  action answerBugSaysStarted = {
    nondet n = unanswered.filter(k => s.platform.get(k) == Refused).oneOf()
    go(answer(s, n, Started), system)
  }

  // The system asks its factory for the thread that ends the process.
  action endBugAsksTheFactory = all {
    not(system.hasEnded),
    go(endWith(s, SystemName), { ...system, given: system.given + 1, hasEnded: true }),
  }

  // The thread that a renamed factory starts still has the old name.
  action beginBugIgnoresTheNewName = {
    nondet n = notBegun.filter(k => s.factory.get(k) != SystemName).oneOf()
    beginAs(n, { ...threadOf(n), factory: SystemName })
  }

  // Only the standard error stream of the process hears of the failure.
  action failBugIsNotLogged = { nondet n = active.oneOf() endTask(n, s.endInFailure(n)) }
  // The one who catches the failure logs it, and so does the handler of the thread.
  action failBugIsLoggedTwice = { nondet n = active.oneOf() endTask(n, s.endInFailure(n).addLine(n).addLine(n)) }
  // The handler takes the end of every thread for a failure.
  action returnBugIsLogged = { nondet n = active.oneOf() endTask(n, s.addLine(n)) }

  def ranAs(n: int, factory: str, number: int): bool =
    s.runs.get(n) == 1 and s.ranOn.get(n) == { factory: factory, number: number }

  run theDefaultSchedulerIsFirstTest =
    initWith(DefaultScheduler, 0)
      .expect(invariant and quiet and ranAs(1, "sys-scheduler", 1))
      .then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .expect(invariant and quiet and ranAs(2, "sys", 2))

  run aUsersSchedulerLeavesTheNumberOneTest =
    initWith(UsersScheduler, 0).then(askOf("sys", NoTask)).then(startOf(1)).then(answerOf(1)).then(beginOf(1))
      .expect(invariant and quiet and ranAs(1, "sys", 1))

  run aSystemNeedsTheThreadOfItsSchedulerTest =
    initRefused.expect(invariant and quiet and s.answer.get(1) == Refused and not(s.isUp))

  run copiesShareTheCounterTest =
    initWith(UsersScheduler, 0)
      .then(askOf("sys", NoTask)).then(startOf(1)).then(answerOf(1)).then(beginOf(1))
      .then(renameOf("sys", "sys-a"))
      .then(askOf("sys-a", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .then(askOf("sys", NoTask)).then(startOf(3)).then(answerOf(3)).then(beginOf(3))
      .then(renameOf("sys-a", "b"))
      .then(askOf("b", NoTask)).then(startOf(4)).then(answerOf(4)).then(beginOf(4))
      .expect(invariant and ranAs(2, "sys-a", 2) and ranAs(3, "sys", 3) and ranAs(4, "b", 4))

  run aRefusedNumberDoesNotComeBackTest =
    initWith(UsersScheduler, 0).then(askOf("sys", NoTask)).then(refusalOf(1)).then(answerOf(1))
      .expect(invariant and quiet and s.answer.get(1) == Refused)
      .then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .expect(invariant and s.runs.get(1) == 0 and ranAs(2, "sys", 2))

  run aTaskMayBeginBeforeTheAnswerTest =
    initWith(UsersScheduler, 0).then(askOf("sys", NoTask)).then(startOf(1)).then(beginOf(1))
      .expect(invariant and not(quiet) and s.answer.get(1) == Open)
      .then(answerOf(1))
      .expect(invariant and quiet)

  run requestsMayOverlapTest =
    initWith(UsersScheduler, 0).then(askOf("sys", NoTask)).then(askOf("sys", NoTask))
      .then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .expect(invariant and s.platform.get(1) == Open and ranAs(2, "sys", 2))
      .then(refusalOf(1)).then(answerOf(1))
      .expect(invariant and quiet)

  run aTaskAsksThroughItsOwnFactoryTest =
    initWith(UsersScheduler, 0).then(renameOf("sys", "sys-a"))
      .then(askOf("sys-a", NoTask)).then(startOf(1)).then(answerOf(1)).then(beginOf(1))
      .then(askFrom(1)).expect(not(1.in(active)))
      .then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .expect(invariant and 1.in(active) and ranAs(2, "sys-a", 2))

  run theFactoryOutlivesItsSystemTest =
    initWith(DefaultScheduler, 0).then(userEndsSystem)
      .expect(invariant and s.exitThread == "CoordinatedShutdown-exit")
      .then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .expect(invariant and quiet and ranAs(2, "sys", 2))

  run threadsOutliveWhatUsersHoldTest =
    initWith(UsersScheduler, 0).then(askOf("sys", NoTask)).then(startOf(1))
      .then(userLetsGo)
      .then(beginOf(1)).then(answerOf(1)).then(askFrom(1))
      .then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .expect(invariant and quiet and ranAs(2, "sys", 2))

  run aFailureLeavesOneLineTest =
    initWith(DefaultScheduler, 0)
      .then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2)).then(failureOf(2))
      .expect(invariant and quiet and active == Set() and s.lines.get(1) == 0 and s.lines.get(2) == 1)

  run copiesHaveTheHandlerTooTest =
    initWith(UsersScheduler, 0).then(renameOf("sys", "sys-a"))
      .then(askOf("sys-a", NoTask)).then(startOf(1)).then(beginOf(1)).then(failureOf(1))
      .expect(invariant and s.lines.get(1) == 1 and s.answer.get(1) == Open)

  run aFailureAfterTheEndIsLoggedTest =
    initWith(UsersScheduler, 0).then(askOf("sys", NoTask)).then(startOf(1)).then(answerOf(1)).then(beginOf(1))
      .then(userLetsGo).then(failureOf(1))
      .expect(invariant and quiet and s.lines.get(1) == 1)

  run aUsersSchedulerHasItsOwnNameTest =
    initWith(UsersScheduler, 0).then(userTakesTheSchedulersFactory)
      .then(askOf("sys-scheduler", NoTask)).then(startOf(1)).then(answerOf(1)).then(beginOf(1))
      .then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .expect(invariant and quiet and ranAs(1, "sys-scheduler", 1) and ranAs(2, "sys", 2))

  run poolsTakeNumbersTooTest =
    initWith(DefaultScheduler, 0)
      .then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .then(poolAsks)
      .then(askOf("sys", NoTask)).then(startOf(4)).then(answerOf(4)).then(beginOf(4))
      .expect(invariant and ranAs(3, "sys-pool", 3) and ranAs(4, "sys", 4))

  run initBugCountsFromZeroTest =
    initWith(DefaultScheduler, -1).expect(not(numberedInTurn(s)))

  run initBugSchedulerHasTheSystemsNameTest =
    initBugSchedulerHasTheSystemsName.expect(numberedInTurn(s) and not(theSchedulerIsFirst(s)))

  run initBugThreadBesideTheUsersSchedulerTest =
    initBugThreadBesideTheUsersScheduler.expect(numberedInTurn(s) and not(theSchedulerIsFirst(s)))

  run initBugGoesOnWithoutItsSchedulerTest =
    initBugGoesOnWithoutItsScheduler
      .expect(answersAreTrue(s, quiet) and theSchedulerIsFirst(s) and not(noSystemWithoutItsScheduler(s, quiet)))

  run askBugCountsAgainTest =
    initWith(DefaultScheduler, 0).then(renameOf("sys", "b")).then(askBugCountsAgain)
      .expect(invariant)
      .then(startOf(2)).then(beginOf(2))
      .expect(namedAfterTheFactory(s) and not(numberedInTurn(s)))

  run poolBugCountsForItselfTest =
    initWith(DefaultScheduler, 0).then(poolBugCountsForItself)
      .expect(namedAfterTheFactory(s) and ranAs(2, "sys-pool", 1) and not(numberedInTurn(s)))

  run askBugNeedsTheSystemTest =
    initWith(DefaultScheduler, 0).then(userEndsSystem).then(askBugNeedsTheSystem)
      .expect(runsOnce(s, quiet) and not(answersAreTrue(s, quiet)))

  run refuseBugGivesTheNumberBackTest =
    initWith(DefaultScheduler, 0).then(askOf("sys", NoTask)).then(refuseBugGivesTheNumberBack)
      .expect(invariant)
      .then(answerOf(2)).then(askOf("sys", NoTask)).then(startOf(3)).then(answerOf(3)).then(beginOf(3))
      .expect(ranAs(3, "sys", 2) and not(numberedInTurn(s)))

  run refuseBugIsNotToldTest =
    initWith(DefaultScheduler, 0).then(askOf("sys", NoTask)).then(refuseBugIsNotTold)
      .expect(quiet and not(answersAreTrue(s, quiet)))

  run refuseBugRunsTheTaskTest =
    initWith(DefaultScheduler, 0).then(askOf("sys", NoTask)).then(refuseBugRunsTheTask)
      .expect(answersAreTrue(s, quiet) and not(runsOnce(s, quiet)))

  run answerBugSaysStartedTest =
    initWith(DefaultScheduler, 0).then(askOf("sys", NoTask)).then(refusalOf(2)).then(answerBugSaysStarted)
      .expect(not(answersAreTrue(s, quiet)))

  run endBugAsksTheFactoryTest =
    initWith(DefaultScheduler, 0).then(endBugAsksTheFactory)
      .expect(numberedInTurn(s) and not(theExitThreadIsNotOfTheFactory(s)))
      .then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .expect(ranAs(2, "sys", 3) and not(numberedInTurn(s)))

  run beginBugIgnoresTheNewNameTest =
    initWith(DefaultScheduler, 0).then(renameOf("sys", "sys-a")).then(askOf("sys-a", NoTask)).then(startOf(2))
      .then(beginBugIgnoresTheNewName)
      .expect(numberedInTurn(s) and not(namedAfterTheFactory(s)))

  run failBugIsNotLoggedTest =
    initWith(DefaultScheduler, 0).then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .then(failBugIsNotLogged)
      .expect(runsOnce(s, quiet) and not(oneLinePerFailure(s)))

  run failBugIsLoggedTwiceTest =
    initWith(DefaultScheduler, 0).then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .then(failBugIsLoggedTwice)
      .expect(runsOnce(s, quiet) and not(oneLinePerFailure(s)))

  run returnBugIsLoggedTest =
    initWith(DefaultScheduler, 0).then(askOf("sys", NoTask)).then(startOf(2)).then(answerOf(2)).then(beginOf(2))
      .then(returnBugIsLogged)
      .expect(runsOnce(s, quiet) and not(oneLinePerFailure(s)))
}

// The proof: `isGood` holds at the start, and each step from any state in which it holds keeps it. So the
// promises hold in walks of every length, with up to `MaxRequests` threads.
module thread_names_induction {
  import thread_names as names

  // Whether this is the free start of a step.
  var isAnywhere: bool
  action init = any {
    all { isAnywhere' = false, names::init },
    all { isAnywhere' = true, names::anyRecords },
  }
  action step = all { isAnywhere, isAnywhere' = false, names::step }
  // The checker takes the parts of a `forall` one by one.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => names::isGood)
}

# The guardians and the unsubscriber as actors

English | [日本語](issue-2446-guardians-as-actors.ja.md)

Status: design for
[#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446). The owner has decided
the six points of section 1, and when #2480 is done (section 4.9). No question is open.
The steps of section 8.2 are implemented, and so is its follow-up: the shard boundary carries
no messages any more, and `boundary_turn.qnt` and `pooled_boundary_delivery.qnt` are gone.
The text below describes the state before step 1.

In Pekko the guardians `/`, `/user` and `/system` and the unsubscriber of an event
stream are ordinary actors. Each one has a mailbox. They supervise, stop and end
the system by sending messages to each other. In fraktor they are handles without a
mailbox, and a state machine that any thread may drive does their work. This page
describes how they become actors, how the end of a system follows from their stops,
and in which steps the work is done.

These words are used below:

- **A cell** is what belongs to one running actor: its mailbox, its state, its
  children. An actor that has no cell cannot be scheduled.
- **A handle** is a reference without a cell. The built-in guardians are handles today.
- **A given guardian** is the `/user` that the user passes as `Props`. It is a cell
  already today.
- **A system driven by hand** has no thread of its own. A call such as
  `run_until_idle` runs its actors on the thread of the caller.
- **A mixed system** has threads for some dispatchers and is driven by hand for the
  default one.

The references to Pekko are to Apache Pekko v2.0.0 at
`9fbd2283b1cf701c90a1223bf621942c191db61f`, below
`actor/src/main/scala/org/apache/pekko` unless a longer path is given. The
references to fraktor are to `71791d9549fa`, below `crates/actor/kernel/src/kernel`
unless a longer path is given.

## 1. Decisions of the owner

The owner decided these six points on 2026-12-24, because they keep or remove something
that was decided before, or because users notice them. In all of them fraktor follows
Pekko, except for section 1.1, where a rule of fraktor stays for now. Section 1.7 lists
what Pekko does not have and what stays as it was approved. Everything else on this page
follows Pekko.

### 1.1 The strategy given for one child

Pekko has one place that decides about a failed child: the strategy of its parent
(`actor/dungeon/FaultHandling.scala:305-325`). fraktor has three public functions that take
a strategy for one child: `ActorContext::actor_of_with_strategy`,
`WeakActorSystem::spawn_child` and `WeakActorSystem::try_spawn_child`. Pekko has no such
function. Section 11.13.4 of [the executor design](issue-234-multithread-executor.md) says how
the two strategies work together, and the rule has a Lean proof (`StrategySelection::select`):

| The parent that decides | Who decides about the child |
| --- | --- |
| a built-in guardian, or a top-level actor | the first of these that exists: an all-for-one strategy, the parent's before the given one; the parent's custom decider; the given strategy |
| any other actor | the given strategy, alone |

The code finds out which row applies by two marks: a guardian has no cell, and a
top-level actor has no parent. Both marks disappear when `/user` has a cell. In the
prototype 8 tests got the wrong row for this reason.

- **Decided: keep the rule here, and ask for the two rows directly**: "is this parent a
  built-in guardian, or a child of the built-in `/user`". The proven function and its tests
  stay as they are. A program that does not use the three functions sees what Pekko does.
  Whether they go away is the question of
  [#2735](https://github.com/fraktor-io/fraktor-rs/issues/2735).
- Not chosen: remove the strategy for one child first, so that only the parent decides, as in
  Pekko. The removal breaks three public functions and touches 4 production files and about 70
  test files.

### 1.2 Mixed systems

Pekko runs the built-in guardians on `pekko.actor.internal-dispatcher`, whatever the
default dispatcher is (`actor/ActorRefProvider.scala:541-606`). In a mixed system
that dispatcher has threads. A call to `actor_of` followed by `run_until_idle` then
no longer guarantees that the actor has started, because `/user` handles the new
child on another thread.

- **Decided: follow Pekko, without a rule of our own.** Whoever wants
  everything on one thread uses the setting that Pekko has for this: the alias
  `pekko.actor.internal-dispatcher = "pekko.actor.default-dispatcher"`
  (`ActorSystemDispatcherSpec`, "provide a single place to override the internal
  dispatcher"). fraktor resolves this alias today. In the prototype 16 of 7,647 tests failed
  because they drive a mixed system. With the alias 15 of them pass. The last one replaces
  the threads of the internal dispatcher itself, and has to run the work of `/user` too.
- Not chosen: a rule that drives the internal dispatcher by hand whenever the
  default dispatcher is. Pekko has no such rule, and it would bring back the wait of
  the guardians for the default dispatcher.

### 1.3 A fatal failure

In Pekko a fatal failure is an error that supervision never sees, such as an
`OutOfMemoryError` (`actor/dungeon/FaultHandling.scala:353-359`). In fraktor it is a panic that
no `FailureCatcher` takes. This point is about a process that stays alive after such a failure
(`pekko.jvm-exit-on-fatal-error = off`). In Pekko the thread that fails logs an error and
calls `terminate` (`actor/ActorSystem.scala:875-924`). The system ends in the ordinary way.
`postStop` and the termination callbacks run.

What fraktor does today depends on the platform:

- Where a panic can be caught, the thread that failed carries out the ordinary end, and
  then passes the panic on (`executor/executor_value.rs:6519-6571`).
- Where it cannot, the next call into the system closes it by force
  (`:6131-6145`, `:6239`). No `post_stop` runs, and the callbacks are discarded.

Two entries record the second way as settled differences of the environment:
`480-fatal-unwind-callback.yaml` and `971-983-cell-drop-panic.yaml`. Both were
decided when a forced close was the only way to end a system from outside.

- **Decided: follow Pekko on every platform.** The thread that failed calls
  `terminate` and passes the panic on. With cells for the guardians the ordinary end
  needs nothing else from it. The forced close and both entries go away. Where a panic
  cannot be caught, user code then runs after a fatal failure, as in Pekko.
- Not chosen: keep the forced close where a panic cannot be caught. It would be the
  only part of the old state machine that stays, about 250 lines.

### 1.4 When `when_terminated` completes

In Pekko the future completes when the termination callbacks have run
(`actor/ActorSystem.scala:1335-1364`). Nobody waits for runs that are about to return. An
actor tells its parent that it has stopped, and lets go of its fields only after that
(`actor/dungeon/FaultHandling.scala:261-275`). fraktor also waits for the last run and the
last task, by a count of live work (`2446-count-of-live-work.yaml`).

- **Decided: follow Pekko.** The future completes after the last callback. A user can
  notice one thing: a thread of a pool may still drop the value of an actor at that moment.
  In the prototype this change made 5 of 5,623 tests fail. All five test the count itself or
  the model of it.
- Not chosen: keep the count for the completion. The difference from Pekko would stay where
  a user can notice it.

The count itself stays, because two callers that Pekko does not have read it: the drop of a
system and `terminate_and_run`. They wait until no run is left, so the values of the actors are
gone when they return. So every run still changes one shared word, and the entry stays for this
part (section 4.9).

### 1.5 A bounded default mailbox

The guardians of Pekko use the default mailbox and require an unbounded queue
(`actor/ActorRefProvider.scala:322-324`, `:543-552`, `actor/dungeon/Dispatch.scala:92-102`).
When `pekko.actor.default-mailbox` is bounded, `/` fails, the loggers do not answer, and
`ActorSystem.create` throws. A run of the real Pekko 2.0.0 confirmed it. In fraktor such a
system starts today, because its guardians have no mailbox.

One public preset does this. `EmbassyProfile::dispatch_settings` bounds
`pekko.actor.default-mailbox`
(`crates/actor/adaptor-embassy/src/embassy_profile.rs:108-117`). No system with that
preset would start any more.

- **Decided: follow Pekko, and change the preset first.** Pekko has a setting that
  bounds the actors and leaves the guardians alone: the default dispatcher requires a
  bounded queue (`mailbox-requirement`), and `pekko.actor.mailbox.bounded-queue-based` says
  how long it is. In a run of the real Pekko 2.0.0 with these settings a top-level actor
  had a bounded queue and the three guardians had unbounded ones. The loggers need an
  unbounded queue too, so they move to the internal dispatcher
  (`pekko.loggers-dispatcher`). fraktor has all these settings. A trial changed 12 lines of
  the preset, and all tests of that crate passed. Typed actors name a mailbox of their own,
  `pekko.actor.typed.default-mailbox`. The preset does not bound it today, and has to do so
  then, because the dispatcher would refuse them otherwise.
- Not chosen: the guardians take the queue that their requirement selects, whatever the
  default mailbox is. Every other actor gets its queue that way. Pekko does not do it for the
  guardians, so it would be a new difference.

The runs showed a second difference, which exists today. In Pekko the settings of every
dispatcher fall back to those of the default one (`dispatch/Dispatchers.scala:225-232`). So the
internal dispatcher inherits the requirement, and the default logger starts there only with
`pekko.actor.internal-dispatcher.mailbox-requirement = ""`. fraktor does not inherit it
([#2730](https://github.com/fraktor-io/fraktor-rs/issues/2730)). As soon as it does, the preset
needs that setting too.

### 1.6 A given guardian and the preparation of the typed extensions

A typed system creates its receptionist while it starts. It was approved on 2026-12-13 that this
preparation comes before the configured loggers and before the start of a given guardian, so that
nobody asks for the receptionist while it is being created
(`2598-preparation-before-configured-loggers.yaml`). Pekko has no preparation. It starts a given
guardian together with `/` and `/system`, before everything else
(`actor/ActorRefProvider.scala:620-628`).

The order to a given guardian matters only where a user passes a guardian that is not typed
(`ActorSystem::with_guardian`) and selects the preparation as well (`Receptionist::preparation`).
A typed guardian holds the behavior of the user back until the system has started
([#2720](https://github.com/fraktor-io/fraktor-rs/issues/2720)), so it asks for nothing before that.

- **Decided: follow Pekko, and start a given guardian first.** The preparation stays before
  the configured loggers. If a guardian that is not typed asks for the receptionist while that is
  being created, it waits, as for every extension in Pekko (`actor/ActorSystem.scala:1208-1219`).
  On a host whose threads cannot wait, the request fails.
- Not chosen: keep the approved order, and start a given guardian after the preparation. If the
  preparation fails, the guardian has not started and cannot handle its `Terminate`. That is also
  the cause of #2720. The end of the system would need code of its own for this case.

### 1.7 For information

These points follow Pekko and need no decision. Users may notice them:

- A given guardian starts before the loggers and the extensions.
- `terminate` on a system driven by hand has done nothing yet when it returns. The
  caller drives the system.
- Section 5 lists the rest.

These parts have no counterpart in Pekko. They stay as they were approved, and this work adds
nothing to them:

| What stays | Approval, or reason |
| --- | --- |
| The caller may drive a system. `terminate_and_run` and the drop of a system drive it to its end | `item-2226-terminate-progress.yaml` |
| The drop of a system ends it and waits for the end, because a Rust process ends when `main` returns (section 4.11) | `2399-process-ends-with-main.yaml` |
| Where a caller cannot be made to wait, the start drives the system until the loggers have answered | `1925.yaml` |
| The typed extensions are prepared before the configured loggers | `2598-preparation-before-configured-loggers.yaml` |
| The count of live work, for the drop of a system and `terminate_and_run` (section 1.4) | `2446-count-of-live-work.yaml`, a temporary entry |
| The drop of a system that cannot end releases its actors by force, if the caller drives its default dispatcher (section 4.11) | approved for a system that the caller drives. It takes the place of the garbage collector, which only the JVM has. No entry describes it yet. The entry comes with the part of [#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) about such a drop |

The first and the last row are different cases. `item-2226-terminate-progress.yaml` says who moves
an end on that can be reached: the caller, where the default dispatcher has no executor. The last
row is about an end that nobody can reach. The existing entry does not cover it.

No step of this work adds an entry to `docs/pekko-differences/`. Section 6 lists the entries that
go away or change.

## 2. What Pekko does

### 2.1 The actors

| Path | Actor | Strategy | Dispatcher | Lines |
| --- | --- | --- | --- | --- |
| `/bubble-walker` | none, a reference that takes system messages on the thread of the sender | | | `actor/ActorRefProvider.scala:455-494` |
| `/` | `Guardian` | logs "guardian failed, shutting down system", then stops the child | internal | `:525-529`, `:545-559` |
| `/user` | `Guardian`, or the given one | `pekko.actor.guardian-supervisor-strategy` | internal; a given one runs on the default dispatcher or on the one its `Props` name | `:534`, `:565-591` |
| `/system` | `SystemGuardian` | the default strategy | internal | `:539`, `:593-606` |
| `/system/eventStreamUnsubscriber-N` | `EventStreamUnsubscriber` | the default strategy | internal | `event/EventStreamUnsubscriber.scala:35-95` |

`Guardian` has two cases (`actor/ActorRefProvider.scala:326-329`). `Terminated` stops
the guardian itself. `StopChild` stops the named child. Its `preRestart` does nothing,
so a restarted guardian keeps its children (`:332`).

`SystemGuardian` (`:338-381`) keeps a set of termination hooks. An actor registers
itself with `RegisterTerminationHook`. When `/user` has terminated, the guardian sends
`TerminationHook` to each of them, and waits until each one has answered or has
terminated. Then it stops the default loggers and itself.

The internal dispatcher is a fork-join pool of 4 to 64 threads with a throughput of 5
(`actor/src/main/resources/reference.conf:641-651`).

### 2.2 The start

`ActorSystemImpl._start` (`actor/ActorSystem.scala:1090-1112`) does this in order:

1. It registers the stop of the scheduler as the first termination callback. The
   callbacks run in reverse order, so this one runs last.
2. `provider.init` (`actor/ActorRefProvider.scala:620-628`) creates and starts `/`,
   `/user` and `/system`, in this order. `/system` is told to watch `/user`, and `/`
   to watch `/system`.
3. It starts the configured loggers and waits for their answers.
4. It creates the listener for dead letters, then the unsubscriber.
5. It loads the extensions, unless the system is terminating.

If one of these steps throws, the system is terminated and the exception goes to the
caller.

Each new guardian sends `Supervise` to its parent and gets `Create` in its own
mailbox. A given guardian therefore runs its `preStart` on a thread of its
dispatcher, possibly while the loggers still start.

### 2.3 Top-level actors

`actorOf` works on the thread of the caller up to the point where the child exists:
it reserves the name, makes the child and sends `Supervise` to `/user`
(`actor/dungeon/Children.scala:63-66`, `:313-351`). `/user` starts the child when it
handles that message. A failure of the child reaches `/user` as the system message
`Failed`. `ActorSystem.stop` sends the ordinary message `StopChild`
(`actor/ActorSystem.scala:970-979`).

A mailbox handles all its system messages before the next ordinary one
(`dispatch/Mailbox.scala:262-317`).

### 2.4 The end

1. `terminate` runs the coordinated shutdown, and that calls `finalTerminate`, which
   sends `Terminate` to `/user` (`actor/ActorSystem.scala:1120-1148`).
2. `/user` stops its children, waits for them, and terminates. `/system` watches it
   and gets `Terminated`.
3. `/system` asks its hooks, stops the loggers, then stops itself with its children.
4. `/` watches `/system`, gets `Terminated` and stops itself.
5. The bubble walker, the parent of `/`, gets `DeathWatchNotification` and completes
   the termination (`actor/ActorRefProvider.scala:464-468`, `:490`).
6. The termination callbacks run on the default dispatcher, the last registered first
   (`actor/ActorSystem.scala:1335-1364`). The first registered one closes the
   scheduler.
7. `whenTerminated` completes.
8. Each dispatcher shuts its pool down after its last actor or task has left. It asks the
   scheduler to do that after `shutdown-timeout`. When the scheduler is closed, it does it at
   once (`dispatch/AbstractDispatcher.scala:204-218`, `:226-260`).

Nobody drives this from outside, and nobody counts what is left.

A failure takes the same way. When `/user` or `/system` fails, `/` logs, stops it, and
step 3 or 4 follows. When `/` fails, the walker logs and stops it, but the
termination never completes
([#2688](https://github.com/fraktor-io/fraktor-rs/issues/2688)).

## 3. What fraktor does today

- The three built-in guardians are handles. A message to one of them goes to a list of
  the whole system, or to the shard boundary (`ShardBoundary`) when the system is driven by
  hand. A thread of the default dispatcher takes one entry at a time and runs the code of the
  guardian (`executor/executor_value.rs`, `handle_guardian_message`,
  `handle_system_guardian_message`).
- The failure of a top-level actor and the start of one are tasks of that list
  (`decide_user_failure`, `supervise_attached`).
- The end is a state machine with seven stages (`executor/end_stage.rs`) and 24 fields
  (`executor/guardian/system_lifecycle.rs`). After every call into the system the
  caller looks whether the end can move on, and moves it (`advance_end_once`). A
  system-wide record of runs and a count of live work tell it whether something is
  left.
- The unsubscriber is a handle too. Its watches, notices and debug events have their
  own lists (`executor/executor_value.rs`, `event/event_stream.rs`).

What is already as in Pekko, and shows that the rest works:

- A given guardian is a cell below `/`, and its children send it `Supervise` and
  `Failed` through its mailbox (`install_user_guardian`).
- The listener for dead letters is an actor of `/system`.
- A watch from outside is a message to the watcher.

Three entries in `docs/pekko-differences/` describe what a user notices today
(`2446-guardians-without-mailbox.yaml`, `2446-guardian-turn-dispatcher.yaml`,
`2446-rejected-send-to-guardian.yaml`). A fourth one describes the count
(`2446-count-of-live-work.yaml`).

## 4. Design

### 4.1 The guardians are actors

A new module `actor/actor_ref_provider/` is named after the Pekko source file and holds
one type per file:

| Type | Pekko |
| --- | --- |
| `Guardian` | `LocalActorRefProvider.Guardian` |
| `SystemGuardian` | `LocalActorRefProvider.SystemGuardian` |
| `StopChild` | `StopChild` |
| `BubbleWalker` | `theOneWhoWalksTheBubblesOfSpaceTime`, added by #2688 |

The messages of the termination hooks exist already (`actor/system_guardian/`).

`Guardian` and `SystemGuardian` implement `Actor` and use only what every actor can
use: `context.stop`, `context.watch`, `context.sender`. `pre_restart` is empty, so the
children stay. The guardians get their cells from the code that creates every other
cell. As in Pekko, `/user` and `/system` get their names reserved before their cells are
built, and each starts after others can find it (`actor/ActorRefProvider.scala:567-589`,
`:595-604`). No branch of the executor asks any more whether a recipient is a guardian,
except for the rule of section 4.8.

The set of hooks is a small state machine without references to actors, in
`crates/actor/domain/src/actor/`. It is generic over the key of a hook:

| State | Event | Next state | Action |
| --- | --- | --- | --- |
| running | register a hook | running | watch it |
| running | register a hook, with the dead letters as the sender | running | unhandled (`actor/ActorRefProvider.scala:358`) |
| running | a hook terminated | running | forget it |
| running | `/user` terminated | terminating | ask every hook, then as below |
| terminating | a hook answered or terminated | terminating | forget it, then as below |
| terminating | no hook is left | stopped | stop the loggers, stop itself |
| terminating | register a hook, or `StopChild` | terminating | unhandled |

The proof in Lean says: the guardian stops exactly once, only when no hook is left, and
every hook that is registered when `/user` terminates is asked exactly once. A hook that has
terminated before is not registered any more (`actor/ActorRefProvider.scala:353-356`).

The table leaves out one thing that happens today. While `/system` waits for the hooks, it still stops
a function reference for which `WeakActorSystem::stop_through_guardian` has sent a `StopChild`
(`executor/executor_value.rs:3176-3186`). The function comes from a time when only the thread that
drove the system could stop an actor
([the design for test probes](issue-1191-test-probe-poison-pill-from-another-thread.md)). Every thread
can do that now, and only tests call the function. In step 3 the guardian leaves the message unhandled,
as in Pekko, and the function ends such a reference itself, as `WeakActorSystem::stop` does.

### 4.2 The start

`try_start` (`actor/actor_system/startup.rs`) takes Pekko's order of section 2.2:

1. It builds the value of the system, the event stream and its logger for standard
   output, as today.
2. It registers the stop of the scheduler as the first termination callback.
3. It creates `/`, `/user` and `/system`, starts them, and sends the two `Watch`
   messages.
4. Loggers, listener, unsubscriber and extensions follow as today.

The preparation of the typed extensions stays before the configured loggers, as approved
(`2598-preparation-before-configured-loggers.yaml`). A given guardian starts before it
(section 1.6).

Today the start ends with `run_until_idle`, so that nothing is left to run when the
caller gets the system. In Pekko the caller waits only for the loggers. A guardian that
sends itself a message in every turn would make the call endless. So the start of a
system driven by hand drives only while it waits for the loggers, and leaves the rest to
the first drive of the caller. In the prototype 7 of 7,354 tests noticed that. 6 of them measure
something right after the start, and have to drive the system once before. The other one counts the
allocations of a mixed system.

### 4.3 Supervision

A top-level actor is attached as in section 2.3. This path exists: it is the one of a
child that is created from outside below a given guardian
(`executor/spawn.rs`, `try_spawn_child_from_weak`). `actor_of` uses it for `/user`, and
`system_actor_of` for `/system`.

Three things follow today from the fact that a built-in guardian has no cell, and each gets a
name of its own:

- **What a top-level actor is.** Its reference has the kind `ActorRefKind::TopLevel`, which is
  Pekko's `RepointableActorRef` and appears in log events. The code takes the kind from "it
  has no parent" (`executor/routing.rs:550`). The caller passes the kind instead.
- **When a child starts.** `SpawnOrigin` says two things in one value: whether the start waits
  for the parent, and whether the caller gave a strategy for this child. An attached actor
  waits for its parent and has no strategy of its own, and no value says that. The two become
  two fields.
- **Who creates below a guardian from outside.** A weak handle of the system can create a
  child below any actor. Below a built-in guardian the start has to wait for that guardian.
  The code asks whether the parent is a built-in guardian, and not whether it has a cell.

The strategy of `/` is a decider that logs and stops, as in Pekko. The error event comes
from the log source `LocalActorRefProvider`, before the event that names the failed
guardian. The strategy of `/user` is the configured one. It is asked in a run of `/user`
and nowhere else.

A windowed strategy needs a clock. A platform without one can set it later, so the check
stays where a child is added.

### 4.4 The end follows from the stops

The coordinated shutdown ends with what Pekko's `finalTerminate` does
(`actor/ActorSystem.scala:1143-1148`): it stops the listener for dead letters if
`log-dead-letters-during-shutdown` is off, and sends `Terminate` to `/user`. Everything after
that is the ordinary stop of actors (section 2.4). The state machine, its stages, its order of
branches and its record of who drives it are deleted.

An actor that was created before `terminate` starts before the end stops it. Its `Supervise` and the
`Terminate` are system messages in the mailbox of `/user`, and a mailbox handles these in the order in
which they came (`dispatch/Mailbox.scala:514-520`). Today a task in the list starts the actor. The end
does not wait for that task, which then finds the guardian down and gives the actor up
(`executor/spawn.rs:164-177`). The same holds for an actor below `/system`, from step 3 on.

What the last stage does today moves to the place where Pekko has it:

| Today, in `stop_all` and `finish_termination` | New place |
| --- | --- |
| close the mailboxes, refuse what waits in them | `finish_terminate` of each cell |
| end the function references and timers | `finish_terminate` of the cell that owns them |
| close the scheduler, a step of its own because a fatal end discards the callbacks | the first registered termination callback |
| stop the pools | each dispatcher, after its last actor or task |
| close the boundary | the completion, after the callbacks |
| complete the future | the bubble walker starts it, the callbacks end it |

The callbacks run on the default dispatcher, one after the other, as in section 2.4. In a system
driven by hand they are tasks in the list of the caller, so driving the system is enough to end it.
They do not go to the threads that the execution context of such a system can get from its boundary
(`executor/dispatcher_execution_context.rs:293-314`).

In a system with pools the last actor of the default dispatcher has left before the callbacks run, so
its pool may have stopped already. Pekko is made for that:

- A task is an inhabitant of its dispatcher too, from its hand-over to its end
  (`dispatch/AbstractDispatcher.scala:208-218`, `:262`).
- When the last inhabitant leaves, the dispatcher schedules its stop (`:226-260`, `:287-305`).
- A dispatcher that has stopped makes a new pool for the next actor or task
  (`dispatch/Dispatcher.scala:52-55`, `:135-139`).
- The callbacks get the dispatcher itself, and not its pool (`actor/ActorSystem.scala:1031`,
  `:1335-1364`).

The trait for executors has only `shutdown` besides the hand-over
(`crates/actor/port/src/dispatcher_executor.rs:103`). That is enough, because the dispatcher makes the
pool again. `LazyDispatcherExecutor` does so today (`dispatch/pool/lazy_dispatcher_executor.rs:333-367`).
Since [#2699](https://github.com/fraktor-io/fraktor-rs/issues/2699) the default dispatcher does so when
it is pinned too, and it still takes tasks when the value of its system is gone. Two things around it
differ from Pekko:

| Today | Afterwards |
| --- | --- |
| The end stops every pool itself (`stop_scheduler`, `executor/executor_value.rs:6431-6445`) | Each dispatcher stops its own pool. Only the drop of a system that cannot end stops the pools by force (section 4.11) |
| The system is an inhabitant of the default dispatcher until it ends, because the guardians have no cells (`dispatch/pool/dispatcher_pool.rs:197`) | Gone. The guardians are inhabitants of the internal dispatcher |

So a default dispatcher with an executor of fraktor refuses no callback, and `when_terminated`
completes.

The completion does not wait for `shutdown-timeout`. The last callback closes the scheduler, and the
stops that wait in the scheduler run at that moment (`dispatch/AbstractDispatcher.scala:287`). A
dispatcher that is used after that stops its pool as soon as the task has ended (`:245-259`). A run of
the real Pekko 2.0.0 showed the whole order. A termination hook answered when the pool of the default
dispatcher had stopped already. The callbacks ran on a second pool, and the termination completed right
after them. Step 5 gets a test of the same kind.

An executor that a user registers can refuse a task. In Pekko the first callback is then refused twice,
an error is logged, none of the callbacks runs, and the termination never completes. A run of Pekko
2.0.0 confirmed it. fraktor does the same, and the drop of such a system falls under section 4.11. An
executor that takes the task and drops it without running it has the same effect, but nothing is logged.

A callback that panics is reported, and the next one runs (`actor/ActorSystem.scala:1354`). The code for
that exists (`executor/executor_value.rs:8231-8252`). No step of this work adds a function that runs code
of a user. If one turns out to be necessary where Pekko catches a failure of that code and goes on, the
code returns a `Result`, because a host without `std` cannot catch a panic.

`is_terminating` and `is_aborting` stay as flags of the system, as in Pekko
(`actor/ActorSystem.scala:1118`, `:1150-1154`).

### 4.5 Dispatchers and mailboxes

The built-in guardians and the unsubscriber run on `pekko.actor.internal-dispatcher`. A
given guardian runs on the default dispatcher or on the one its `Props` name, as today.
A system driven by hand has no executor for the internal dispatcher, so the caller drives
that one too.

The `Props` of a built-in guardian name no dispatcher. Pekko gives the internal one next to
them (`actor/ActorRefProvider.scala:545-552`, `:569-587`, `:596-602`). A user can notice the
difference: a top-level actor may ask for the dispatcher of its parent, and that is read from
the `Props` of the parent (`:686-689`). So it gets the default dispatcher and not the internal
one.

A built-in guardian takes the default mailbox itself (`:543`), and not the queue that its
requirement would select. The check of the requirement comes afterwards. It exists for actors
in general (`MailboxRequirement`). A mailbox that does not fit is no error of the call that creates
the guardian. It fails the `Create` of the guardian, and the parent hears of it
(`actor/dungeon/Dispatch.scala:90-102`). That is why such a system does not start (section 1.5). A
given guardian takes the mailbox that its `Props` name (`actor/ActorRefProvider.scala:582-585`).

The internal dispatcher exists on every host (`dispatch/dispatchers.rs:389-394`). Its executor is the
first of these that exists: the one registered for it, the one that the boundary of the host makes for
it, the one registered for the default dispatcher. Without any of them its actors wait in the list of
the caller, with a throughput of 5 (`executor/dispatcher_mailbox/plan.rs:173-194`). The loggers run on
the default dispatcher, unless `pekko.loggers-dispatcher` names another one. The start waits for their
answers (`actor/ActorRefProvider.scala:626`), and a logger starts only when `/system` has handled its
`Supervise`. So `/system` has to run while the start waits, on every host:

| Host and setup | Internal dispatcher | Default dispatcher, and so the loggers | Who runs `/system` | How the start waits for the loggers |
| --- | --- | --- | --- | --- |
| `std` or Tokio, every dispatcher has an executor | a pool of 4 to 64 threads from the boundary | its own pool | a thread of the internal pool | sleeps until they have answered or `logger-startup-timeout` is over |
| `std` or Tokio, mixed | a pool of 4 to 64 threads from the boundary | the list of the caller | a thread of the internal pool | runs the list and sleeps in turns, until the same moment |
| `std` or Tokio, driven by hand | the list of the caller | the same list | the caller | the same |
| Embassy or wasm | the list of the caller | the same list | the caller | runs the list, and gives up as soon as nothing is left to run (`1925.yaml`) |
| another `no_std` host, driven by hand | the list of the caller | the same list | the caller | the same |
| another `no_std` host, mixed | the one from its boundary | the list of the caller | a thread of that executor | runs the list and sleeps in turns, if the kernel has the feature `blocking-api` and the host has a clock and a signal. Otherwise it gives up as soon as the list is empty (`1925.yaml`) |
| another `no_std` host with executors | the one from its boundary, or else the one of the default dispatcher | the registered executor | a thread of that executor | sleeps, if the kernel has the feature `blocking-api` and the host has a clock and a signal. Otherwise it cannot wait, and the start fails (`1925.yaml`) |

On a host with one thread everything waits in one list, and the constructor runs that list itself
before anybody else drives the system. So the start never waits for a `/system` that nobody runs. With
the new preset (section 1.5) the loggers of Embassy run on the internal dispatcher, and that is the
same list.

One case gets worse: a mixed system on a host that cannot wait. Today the caller runs `/system` itself,
and the start succeeds. Afterwards a thread runs it, and the list can be empty before a logger has
started. Then the start fails. With the alias of section 1.2 the caller runs `/system` again.

The wait changes before `/system` gets its cell (step 3). Today the start runs the list of the caller
until it is empty, and only sleeps after that (`event/event_stream.rs:683-720`). After step 3 `/system`
starts a logger of a mixed system on another thread. So the first run of that logger can reach the
list when nobody looks at it any more. The start therefore runs the list and sleeps in turns until
the answer is there, as `ActorSystem::close` does (`actor/actor_system/blocking/deadline.rs:93-113`). A
mixed system can meet this today already (section 9). So the change is a commit of its own
(section 8.1).

### 4.6 The unsubscriber

`EventStreamUnsubscriber` becomes an actor of `/system`, created as
`eventStreamUnsubscriber-N` on the internal dispatcher. It has the three cases of
Pekko (`event/EventStreamUnsubscriber.scala:39-66`): `Register` watches, a check
for subscriptions unwatches, `Terminated` unsubscribes. The listener for dead letters is
the pattern to follow (`event/dead_letter_listener.rs`). From step 3 on `system_actor_of` creates
both, as in Pekko (`actor/ActorSystem.scala:1100`, `event/EventStreamUnsubscriber.scala:88-90`).

The lists for its watches, its notices and its debug events go away. Its debug events are
ordinary publications inside its run. The event stream holds its unsubscriber, and the unsubscriber
holds the table of the stream only weakly (section 4.12).

### 4.7 Systems driven by hand

Nothing is special about them. The mailboxes of the guardians are scheduled in the list
of tasks that the caller drives, like every other mailbox.

- The order of the messages of one actor is the order of its mailbox, as today.
- The order between actors can change. Today the caller runs a decision of `/user`
  between two tasks. Afterwards it is a run of `/user` that waits for its turn.
- `terminate_and_run` calls `terminate` and drives until the system has ended or nothing
  can move.

### 4.8 A strategy given at spawn

The code asks for the first row of the table in section 1.1 by name: is the parent that
decides `/`, `/system` or the built-in `/user`, or an actor right below the built-in
`/user`? Today two marks stand for that. The three guardians have no cell
(`executor/executor_value.rs:6904`, `:7053`), and a top-level actor has no parent in its cell
(`:6972`). An actor right below `/system` has a parent there. So the second row applies to it, and
that stays. A given guardian counts as an ordinary parent, as today. The proven function does not
change.

### 4.9 What is left of the list, the record of runs and the count

| Today | Afterwards |
| --- | --- |
| The list of tasks of the system | Only for dispatchers without an executor. A dispatcher decides that for itself. A dispatcher with a pool hands its mailboxes to the pool. |
| The system-wide record of runs, read to move the end on | Gone. |
| The same record, read to ask "does this caller run inside an actor of this system" | A search through the cells when a caller wants to wait. Each cell knows the thread that runs it (`executor/cell/activity.rs`). |
| The count of live work, read to move the end on | Gone. |
| The same count, read before the future completes | Gone (section 1.4). |
| The same count, read by `terminate_and_run`, which waits until nothing is left | Stays. It is a part of "How a caller waits for the end of a system" ([#2480](issue-2480-end-waits-for-work.md)). |
| The drop of a system, which waits for the completion, and so for the count | Waits until the end is complete or nothing can move it on (section 4.11), and then for the runs that are left. |
| The settle after every call into the system | Gone. |

The count stays, so every run of a system still changes its word.

**[#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) is done after step 6.** Pekko hands the
mailbox itself to the executor. Before #2480 the executor got a ticket that named a mailbox and the number of
its run. This work keeps ticket and number. #2480 removes both, and with
them the one clone of the mailbox handle that a message to an idle actor makes too much. The owner had
accepted that clone on the condition that the next change removes it. On 2026-12-24 the owner decided
that it may stay until #2480 comes after step 6.

The reason for the order is that four rules need ticket and number today, and this work deletes all four:

| Rule today | Goes with |
| --- | --- |
| The end moves waiting runs into the list, so that whoever drives it finds them there | step 5 |
| A close takes a waiting run back, because the end waits until the count is zero | step 5, except for the drop and `terminate_and_run` |
| An actor that is not in the table of the system yet has its runs in the list, because the move of the first row goes through that table | steps 5 and 6 |
| A ticket whose number is gone runs the first entry of the list, which may be work of a guardian or of the unsubscriber | steps 1 to 6 |

To do #2480 first was rejected. It would have to give these rules another form, and steps 5 and 6 would
delete that form again.

Ticket and number are gone since 2026-12-26 ([#105](issue-105-direct-hand-over.md)).

Whether the count can go too is a question of its own, which
[`2480-count-of-live-work.yaml`](../pekko-differences/2480-count-of-live-work.yaml) records. The JVM can wait for the end of an executor
(`dispatch/ThreadPoolBuilder.scala:292`). The trait for executors here has only `shutdown`
(`crates/actor/port/src/dispatcher_executor.rs:103`). The drop of a system that cannot end
([`2778-drop-of-a-system.yaml`](../pekko-differences/2778-drop-of-a-system.yaml)) does not depend on any step.

### 4.10 A fatal failure

A panic that no `FailureCatcher` takes does two things on its way out: it gives the cell
back and lets its mailbox go on, as the `finally` of Pekko's `Mailbox.run` does
(`dispatch/Mailbox.scala:262-272`), and it logs and calls `terminate`. Nobody carries out the
end before the panic goes on to the caller.
[#2610](https://github.com/fraktor-io/fraktor-rs/issues/2610) describes the first part and
belongs to the same step.

### 4.11 The drop of a system

Pekko has no counterpart, because the garbage collector never ends a system. Dropping the
last handle of a system in fraktor terminates it, and a system driven by hand is driven
to its end by the drop. That stays.

The drop also waits for the runs that are left. The JVM stays alive until the threads of the
dispatchers have ended (`pekko.daemonic = off`, `actor/src/main/resources/reference.conf:85-86`).
A Rust process ends when `main` returns, so the drop waits instead
(`2399-process-ends-with-main.yaml`).

The drop returns when the end is complete, or when nothing but an answer from outside can move it on
([how a caller waits](issue-2480-end-waits-for-work.md)). So the system may not have ended then:

1. `/` has failed (#2688).
2. An executor of the user has refused a termination callback (section 4.4).
3. A termination hook has not answered.
4. An actor waits for something that comes from outside.

Today nothing runs the actors of such a system after the drop, whether it has pools or not, and what has
not ended stays in memory. In a trial with a hook that had not answered the drop returned, a later answer
was not handled, and the value of the hook was never dropped (section 9).

Afterwards it depends on who can still run an actor:

| What the drop leaves | What happens |
| --- | --- |
| A system driven by hand | Nobody can drive it any more. The drop releases it by force |
| A mixed system | The same. Its termination callbacks wait in the list of the caller, and nobody drives that list after the drop. So the termination can never complete, whatever answer still comes |
| Every dispatcher has an executor, and no actor is left (cases 1 and 2) | Nothing is left to run. The drop stops the scheduler and the pools. A termination callback that has not run is dropped without running |
| Every dispatcher has an executor, and an actor still waits (cases 3 and 4) | As in Pekko, the threads go on. They run the actor when the answer comes, and the end goes on |

**To release by force** means that the drop closes each mailbox that is still open, lets go of the
cells, and stops the pools and the scheduler. No `post_stop` and no termination callback runs, and
`when_terminated` stays open. No code of the user runs except `Drop`. This takes the place of the garbage
collector, which frees the actors of a system that nobody can reach. The owner has approved it for a
system that the caller drives. A mixed system is one of these here, because the caller drives its default
dispatcher. The entry comes with #2480 (section 1.7).

**Where the threads go on**, the bubble walker holds the system from the drop on, until it has completed
the termination. A system whose answer never comes stays in memory with its threads, as in Pekko. When
`main` returns, the process ends and the threads with it.

To release such a system by force too was rejected. Its memory and its threads would be free at once. But
an actor that would have ended a moment later would never run its `post_stop`.

### 4.12 Who holds whom

On the JVM a cycle of references does no harm, because the garbage collector frees it. In Rust it keeps
its members alive until somebody cuts it. Every running actor is such a cycle on purpose: its mailbox
holds the cell, the cell holds the reference of the actor to itself, and that reference holds the
mailbox. It is cut in one place, when the cell leaves its mailbox at the end of the actor
([the executor design](issue-234-multithread-executor.md), section 11.11.5). So actors may hold
references to each other, as long as each of them ends.

This work adds or changes these references:

| From | To | In Pekko | Here | Until | Step |
| --- | --- | --- | --- | --- | --- |
| event stream | its unsubscriber | `event/EventStreamUnsubscriber.scala:93` | strong, as today | the stream goes | 1 |
| unsubscriber | the table of the stream | `event/EventStreamUnsubscriber.scala:35` | **weak**, as the listener for dead letters has it (`executor/dead_letters/listener.rs:60`). Today it is strong (`event/event_stream.rs:325-347`) | | 1 |
| `/system` | `/user` | `actor/ActorRefProvider.scala:338`, `:598` | strong | the end of `/system` | 3 |
| `/user` | `/system`, which watches it | `actor/ActorRefProvider.scala:624` | strong, as for every watcher | the end of `/user` | 3 |
| `/system` | each termination hook | `actor/ActorRefProvider.scala:343` | strong | the hook answers or terminates | 3 |
| `/` | the bubble walker, its parent | `actor/ActorRefProvider.scala:551` | strong | the end of `/` | 4 |
| bubble walker | `/` | `actor/ActorRefProvider.scala:466` | none. The message that `/` has failed or ended brings the reference | | 4 |
| bubble walker | the system whose termination it completes | `actor/ActorRefProvider.scala:464-468` | **weak**. Strong from the drop of the last handle on, where the threads go on (section 4.11) | the termination is complete | 4, and 5 for the drop |
| termination callbacks | the default dispatcher | `actor/ActorSystem.scala:1031` | strong | the last callback has run, or the drop has given them up (section 4.11) | 5 |

A release by force (section 4.11) cuts every cycle that is left. It closes the mailboxes and lets go of
the cells and of the callbacks.

Nothing of this is dropped while a lock is held, and no code of a user runs under one. A cell, a hook
and a callback leave their table under its lock, and are dropped after it. The bubble walker takes its
state under its lock, lets the lock go, and completes the termination after that, because completing it
wakes whoever waits.

Tests with a `Weak` that can no longer be upgraded show that nothing stays in memory. Step 1 tests the
table of the stream after the end of its system. Steps 3 and 4 test the guardians after the end of a
system. Step 5 tests a system with threads whose termination hook answers after the drop: the end goes
on, the callbacks run, and nothing stays in memory. The release by force gets its tests with the part
of #2480 that brings it, and they stay green in every step.

## 5. What a user can notice

| # | Today | Afterwards, as in Pekko |
| --- | --- | --- |
| 1 | While all threads of the default dispatcher block, failures of top-level actors, `ActorSystem::stop` and the end wait. | They go on. Only the termination callbacks still wait for that dispatcher. |
| 2 | A failure waits for the ordinary messages that reached the guardian before it. | System messages come first. |
| 3 | A send to a guardian that the executor refuses twice logs one error. | It logs two, the second one with the path of the guardian. |
| 4 | `actor_of` right after `terminate` fails. | It is accepted until `/user` has handled `Terminate`. The actor is never constructed. |
| 5 | An actor created right before `terminate` may never start. In a system driven by hand it never does. | It is constructed, started and stopped. |
| 6 | In a system driven by hand the name of a stopped top-level actor is free in the same call. | It is free after the next run of `/user`. |
| 7 | A system with a bounded default mailbox starts. | It does not start. |
| 8 | A given guardian starts after the extensions. | It starts before the loggers. |
| 9 | When `/` stops, the branch of `/system` ends before the branch of `/user` begins. | Both are told at once. In a system driven by hand their stops interleave. |
| 10 | Where a panic cannot be caught, no `post_stop` and no termination callback runs after a fatal failure. | They run (section 1.3). |
| 11 | Where a panic can be caught, the system has ended when the panic of a fatal failure reaches the caller. | `terminate` has been called, and the system ends afterwards in the ordinary way. |
| 12 | `/user` publishes an `UnhandledMessage` for a `Terminated` that somebody has copied and sent as an ordinary message. | It drops the message, as every actor does with a `Terminated` that it does not wait for (`actor/dungeon/DeathWatch.scala:82-94`). |
| 13 | When a given guardian fails, no event says that the system shuts down for this reason ([#2687](https://github.com/fraktor-io/fraktor-rs/issues/2687)). | `/` logs it for every guardian. |
| 14 | The end waits for a callback of `WeakActorSystem::on_termination` that still runs. Pekko has no such function. | The callback may still run when the system has ended, like the drop of an actor's value (section 1.4). The documentation of the function promises the wait today (`actor/actor_system/weak_actor_system.rs:688-695`) and changes. |
| 15 | No executor can refuse a termination callback, because the thread that ends the system runs it. | The callbacks are tasks of the default dispatcher. When its executor refuses the first one twice, an error is logged, none of them runs, and `when_terminated` never completes (section 4.4). |
| 16 | After the drop of a system that cannot end, nothing runs its actors any more, and their values stay in memory. Pekko has no such drop. | If every dispatcher has an executor, the threads go on, and the system ends when the answer comes. If not, the values are dropped (section 4.11). |
| 17 | On a host that cannot wait, the start of a mixed system succeeds, because the caller runs `/system`. Pekko has no such host. | A thread runs `/system`, and the start can fail (section 4.5). The alias of section 1.2 avoids that. |

Points 4 and 5 were checked with a run of the real Pekko 2.0.0 in which the only thread
of the internal dispatcher was blocked, and point 15 with a run in which the executor of the
default dispatcher refused. Section 9 has the numbers for point 5.

## 6. What goes away

In `executor/executor_value.rs`:

- `handle_guardian_message`, `handle_system_guardian_message`, `tell_guardian`,
  `decide_user_failure`, `inline_decide`, `enqueue_user_failure`, `supervise_attached`,
  the watch commands of `/user`, about 600 lines;
- the paths of the unsubscriber, about 210 lines;
- `begin_termination`, `advance_end_once`, `enter_end_stage`, `gather_runs`,
  `close_routes`, `finish_termination`, `stop_all`, `mark_fatal` and what they call,
  about 820 lines.

Whole files: `executor/end_stage.rs`, `executor/settle_attention.rs`,
`executor/guardian/user_guardian_sender_generation.rs`,
`executor/guardian/user_guardian_watch_delivery.rs`, and most of
`executor/guardian/system_lifecycle.rs`.

Of the tasks that a caller drives, seven kinds go: the message to a guardian, the failure
of a top-level actor, the two kinds of `Supervise`, and three kinds of the unsubscriber.

The shard boundary has two jobs today. It gives a system the services of its platform, and
it carries messages for guardians. The second job ends here. Removing it from the trait
touches every implementer, about 70 in tests and adaptors, and is a follow-up.

This is what happens to the entries of `docs/pekko-differences/` that this work touches:

| Entry | What happens to it |
| --- | --- |
| `2446-guardians-without-mailbox.yaml`, `2446-guardian-turn-dispatcher.yaml`, `2446-rejected-send-to-guardian.yaml` | go away with step 4, when the last guardian has become an actor |
| `2446-count-of-live-work.yaml` | its parts about what moves the end on and about the completion go away with step 5. The part about the drop and `terminate_and_run` stays, and names #2480 from then on |
| `480-fatal-unwind-callback.yaml`, `971-983-cell-drop-panic.yaml` | go away with step 7 |
| `336-no-std-catcher.yaml`, `737-no-std-fatal-panic.yaml` | stay. They say that the next call into the system ends it after a fatal failure. That changes with step 7 |
| `2440-actor-table-per-system.yaml` | stays. What it says about names that nobody reserves goes away: with step 2 for a given guardian, and with step 3 for the listener for dead letters (sections 4.1 and 4.6) |
| `2574-references-without-a-cell.yaml` | its part about guardians goes away with step 4. The part about actors of another system stays |
| `2525.yaml` | its part about the event stream goes away with step 1 |
| `2598-preparation-before-configured-loggers.yaml` | stays. What it says about a given guardian changes with step 8 |
| `2598-unprepared-classic-no-wait-host.yaml` | stays. Step 8 adds a case: a given guardian asks for an extension while that is being created (section 1.6) |
| `2598-typed-extension-reentry.yaml`, `2480-runnable-one-run.yaml`, `2399-process-ends-with-main.yaml` | stay as they are |
| `item-2226-terminate-progress.yaml` | stays. What it says about internal tasks, about the list of the pool and about the answers of hooks changes with steps 5 and 6 |
| `635.yaml` | stays. What it says about deliveries that wait at the boundary goes away with the follow-up (section 8.2) |
| `1925.yaml` | stays. Step 3 adds the case of a mixed system on a host that cannot wait (section 4.5) |

## 7. Verification

### 7.1 Pekko's specs

| Spec | State | Where it matters |
| --- | --- | --- |
| `ActorSystemDispatcherSpec`, 7 cases | not ported ([#22](https://github.com/fraktor-io/fraktor-rs/issues/22)) | the 3 cases about the dispatcher of the guardian come with `/user` |
| `LocalActorRefProviderSpec`, 8 cases | ported | must stay green. In one of them four tasks create the same top-level actor at once |
| `ActorSystemSpec`, 20 cases | ported | must stay green |
| `EventStreamSpec`, 18 cases | ported | must stay green. 5 of them are about the unsubscriber |
| `CoordinatedShutdownSpec`, 31 cases, and `LoggerSpec`, "drain logger queue on system.terminate" | ported | the order of the end |
| `LoggingReceiveSpec`, 9 cases | ported | the events that `/user` publishes about its children |
| `SupervisorSpec`, `SupervisorHierarchySpec`, `ActorLifeCycleSpec`, `DeathWatchSpec`, 52 cases | ported | supervision and stop in general |
| Typed `ActorSystemSpec`, `GuardianStartupSpec`, `AdapterSpec`, `OnSignalSpec`, 37 cases | ported | a given guardian and its start |

Three tests are written first. All threads of the default dispatcher block, and the actors under
test run on a third dispatcher:

- a top-level actor fails, and `/user` restarts it,
- `ActorSystem::stop` stops a top-level actor,
- `actor_of` creates one, and it starts.

On `main` all three wait until their timeout. With the prototype all three pass.

A fourth test is about point 5 of section 5, and no spec of Pekko covers that. It creates an actor right
before `terminate`. The constructor, `pre_start` and `post_stop` of the actor have to run, in this order:

- In a system driven by hand nothing runs between the two calls. On `main` the actor never starts.
- In a system with pools the test holds the only thread of the internal dispatcher until `/user` has been
  told to stop. Then `Supervise` and `Terminate` both wait in the mailbox, and their order decides. The
  test repeats this in 100 systems. On `main` some actors below `/user` never start then (section 9). A
  test that does not hold the thread can pass by luck.

The part about an actor below `/user` comes with step 2, and the part about one below `/system` with
step 3.

### 7.2 A contract and an implementation in separate models

Models that this work or #2688 creates or changes are split in two. The kinds are those of
[Spec kinds](spec-kind.md):

- **The contract** (`// spec-kind: interface`) covers what is visible from outside: the `pub`
  types, traits and methods, public extension points included. It says what Pekko promises for
  them. Its replay uses the public API only.
- **The implementation** (`// spec-kind: impl`) covers only what is not public: cells,
  mailboxes, dispatchers, the messages between the guardians. It imports the contract, and its
  invariant `refines` says that each of its steps is a step of the contract or changes nothing
  that a user can observe.
- Where a trait that is not public lies between two parts, the trait has a model of its own
  (`// spec-kind: boundary`). Each implementation of the trait is checked against it, and the
  part that uses the trait relies on nothing else.

A contract is written from the specs of Pekko, before anybody opens the Rust code of the same
part. If its replay then fails, the Rust code is compared with the Scala code. Either the Rust
code is wrong and is corrected, or the question goes to the owner. Nobody loosens a contract to
make a replay pass. A contract names a difference from Pekko only when the owner has approved
it, and marks it with `CAUTION`. The decisions of section 1 need no such mark, because no contract
of this work covers the three functions of section 1.1. The approved differences in the table of
section 1.7 get one when a contract of this work covers them. Where Pekko has no counterpart at all,
the head of the contract says so ([Spec kinds](spec-kind.md), section 1.1).

| Subject | Contract | What it covers | Written from |
| --- | --- | --- | --- |
| End of a system | `system_termination.qnt`, exists, written again by #2688 | `ActorSystem::terminate`, `when_terminated`, `register_on_termination`, the drop of the last handle, the messages of the termination hooks | `ActorSystemSpec` (`actor/ActorSystemSpec.scala:215-289`, `:303-351`), `LoggerSpec` (`event/LoggerSpec.scala:190-206`) |
| Supervision by `/user` | `user_guardian_supervision.qnt` and `guardian_strategy.qnt`, exist | the configured strategy of `/user`, what the guardians do with other messages | `ActorSystemSpec` (`actor/ActorSystemSpec.scala:331-337`, `:353-392`), `LocalActorRefProviderSpec` (`actor/LocalActorRefProviderSpec.scala:69-106`) |
| Creation and stop of a top-level actor | `top_level_attach.qnt`, exists, written again before step 2 | `ActorSystem::actor_of`, `actor_of_named`, `stop` | `ActorSystemSpec` (`actor/ActorSystemSpec.scala:291-329`, `:394-411`), `LocalActorRefProviderSpec` (`actor/LocalActorRefProviderSpec.scala:131-199`) |
| Start of a system | new `system_start_contract.qnt` with step 2. The order of the start comes with step 8 | the constructors of `ActorSystem`, with and without a given guardian | `ActorSystemDispatcherSpec` (`actor/ActorSystemDispatcherSpec.scala:105-168`), `ExtensionSpec` (`actor/ExtensionSpec.scala:100-175`), typed `GuardianStartupSpec` |
| Unsubscriber | new `event_stream_unsubscriber_contract.qnt` with step 1 | `EventStream::subscribe`, `unsubscribe`, `unsubscribe_all`, `init_unsubscriber` | `EventStreamSpec` (`event/EventStreamSpec.scala:320-452`) |
| Stop of an actor tree | new `actor_termination_contract.qnt` ([#1687](https://github.com/fraktor-io/fraktor-rs/issues/1687)) before step 2 | `ActorContext::stop`, the callbacks of `Actor`, `Terminated` | `ActorLifeCycleSpec`, `SupervisorHierarchySpec`, `DeathWatchSpec` |
| A pinned default dispatcher | `default_pinned_dispatcher.qnt`, exists, written again before step 2 | each actor on it has a thread of its own, the listener for dead letters included | `DispatchersSpec` (`actor/dispatch/DispatchersSpec.scala:257-263`) for the thread. No spec pins the default dispatcher, so the rest is from the source (`dispatch/Dispatchers.scala:375-406`) |
| The services of a host | `boundary_close.qnt`, exists, written again before step 2 | the public trait `ShardBoundary`: `close` is called once, after the callbacks, and a panic of it does not keep the system from ending | no counterpart. The source is `635.yaml` and the documentation of the trait |
| The stop of any reference | `termination_callback_end.qnt`, exists, written again before step 5 | `WeakActorSystem::on_termination` | no counterpart. The source is the documentation of the function (`actor/actor_system/weak_actor_system.rs:670-695`) |
| A fatal failure | `fatal_delivery.qnt`, exists, written again before step 7 | a panic that no `FailureCatcher` takes | no spec. The source is `actor/ActorSystem.scala:875-924` |
| Extensions | `extension_registry.qnt`, exists, written again before step 8 | `ActorSystem::register_extension`, `extension`, `has_extension`, and the typed ones | `ExtensionSpec` (`actor/ExtensionSpec.scala:71-98`), typed `ExtensionsSpec` |

No spec of Pekko covers the termination hooks. That part of the first contract is written from
the source (`actor/ActorRefProvider.scala:338-381`). Until step 7 the contract of a fatal failure marks
the two entries of section 1.3 with `CAUTION`.

| Contract | Implementation |
| --- | --- |
| End of a system | new `system_guardian.qnt` with step 3: the hooks, the chain of the guardians. New `termination_callbacks.qnt` with step 5: the callbacks as tasks of the default dispatcher, and the pool that is made again for them. The walker has a model of its own, which #2688 adds |
| Supervision by `/user`, creation and stop of a top-level actor | the general models of a cell. Nothing is special about `/user` any more |
| Start of a system | new `system_start.qnt` with step 2 |
| Unsubscriber | `event_stream_unsubscriber.qnt`, rewritten |
| Stop of an actor tree | `actor_termination.qnt`, without its parts about guardians that have no mailbox |
| A pinned default dispatcher | `dispatcher_pool_slots.qnt`, exists |
| The services of a host | none. `boundary_turn.qnt` went with the follow-up of section 8.2, and `close` alone is left at the boundary |
| The stop of any reference | `termination_drive_handoff.qnt`, until step 5 |
| A fatal failure | `fatal_stop_unwind.qnt` until step 7, then the general models of a cell |
| Extensions | new `extension_creation.qnt` |

One trait that is not public lies in between: something that takes system messages without a
mailbox. The bubble walker implements it, and the function references do so already. Its model
says which messages arrive, on which thread, and that none arrives after the end.

A model that nobody changes is not split here.

### 7.3 The models that exist

These go away, because what they describe goes away. The numbers in brackets are registrations
in `mbt-replays/`:

| Step | Model | What it describes |
| --- | --- | --- |
| 1 | `unsubscriber_turn_order.qnt` (2), `unsubscriber_delivery_order.qnt` (2) | the turns of the unsubscriber |
| 3 | `guardian_stop.qnt` (2) | a guardian without a mailbox. `system_guardian.qnt` takes its place |
| before 5 | `dispatcher_tickets.qnt` (3) | the tickets for the list. `dispatcher_direct_run.qnt` has the same rules since [#105](https://github.com/fraktor-io/fraktor-rs/issues/105). Only its replay lacks a schedule, the one of `ledger/mbt-targets/bug-1564.json`, and gets it first (section 9) |
| 5 | `run_end_attention.qnt` (2), `termination_drive_handoff.qnt` (2) | the settle and the drive of the end |
| 6 | `reserved_end_waits.qnt` (2) | the record of runs |
| 7 | `fatal_stop_unwind.qnt` (2) | the forced close |
| follow-up | `boundary_turn.qnt` (2), `pooled_boundary_delivery.qnt` (2). Both are gone | the transport of the boundary, and the list that it filled |

The models of the next table are of the kind `interface`, and today they describe internal state as
well. What a user can bring about and see goes to a contract with a replay through the public API. The
rest goes to a model of the kind `impl` ([Spec kinds](spec-kind.md), section 3.3). This happens when the
replay moves (section 8.1). Before a model goes away, each of its checks has its place somewhere else:

| Model | What a user can see | What is internal | The file |
| --- | --- | --- | --- |
| `default_pinned_dispatcher.qnt` | its own contract: a thread for each actor, and an executor that is shut down when its actor has stopped or cannot be built | the numbers of the slots: `dispatcher_pool_slots.qnt` | stays |
| `actor_system_scope_termination.qnt` | "End of a system": it has ended when its last handle has been dropped | nothing any more. No message waits at the boundary since the follow-up | goes before step 2 |
| `boundary_close.qnt` | its own contract | nothing any more. No message waits at the boundary since the follow-up | stays |
| `parallel_executor_lifecycle.qnt` | "End of a system": the end waits for an actor that still runs, the order of the callbacks, and a late one is refused. The contracts of the mailbox from [#2711](https://github.com/fraktor-io/fraktor-rs/pull/2711): one message at a time, independent actors. A test through the public API: when a terminating actor cannot replace a stopped child, other actors still can | the runs: `mailbox_scheduling.qnt`. The lock of an actor on the calling thread: `calling_thread_dispatch.qnt`. Who drives the end: `termination_drive_handoff.qnt`. The settle and the fatal state: their proofs in Lean, until steps 5 and 7. How the failure of a top-level actor waits for the end of its run: nowhere, because step 2 deletes that | goes before step 2 |
| `termination_callback_end.qnt` | its own contract for `on_termination`. "End of a system" for `register_on_termination`, a callback that panics included | that the end is reserved while a callback runs: `termination_drive_handoff.qnt` | stays |
| `fatal_delivery.qnt`, `fatal_delivery_contexts.qnt` | "A fatal failure", with the contexts that a user can bring about: a nested system, a failure during `terminate`, one while a hook waits, a system without a catcher | the mark of the failure, and the stop that goes on after it: `fatal_stop_unwind.qnt` | the first stays, the second goes into it before step 7 |
| `extension_registry.qnt` | its own contract. The order of the start goes to "Start of a system" | who creates an extension, who waits, what wakes them: new `extension_creation.qnt` | stays |

The existing models of the third column have these rules already, so nothing moves into them. The
frozen ones among them (see below) need no change for this: `dispatcher_pool_slots.qnt`,
`calling_thread_dispatch.qnt` and `fatal_stop_unwind.qnt`.

Three proofs in Lean (`TerminationSettle`, `FatalDelivery`, `CallingThreadLock`) and the Rust files that
they prove name `parallel_executor_lifecycle.qnt` as their model. The commit that deletes the model
corrects these references.

After that no step touches `default_pinned_dispatcher.qnt`, `boundary_close.qnt` and
`extension_registry.qnt` again.

These models change with a step. "Frozen" means that a registration is listed in
`mbt-replays/frozen-fixtures.lock`. Such a replay moves to `quint-connect` before the step
(section 8.1):

| Model | Kind | Registrations | Frozen | Step | What changes |
| --- | --- | --- | --- | --- | --- |
| `event_stream_unsubscriber.qnt`, `event_stream_init.qnt` | impl | 4 | 0 | 1 | the unsubscriber has a mailbox |
| `top_level_attach.qnt` | interface | 5 | 5 | 2 | an actor created around `terminate` (section 5, points 4 and 5) |
| `actor_creation.qnt` | impl | 2 | 0 | 2 | the parent that somebody stops during a creation is `/user`. A child that others create there waits until `/user` starts it |
| `actor_termination.qnt`, `actor_termination_tests.qnt` | impl | 5 | 5 | 2 to 5 | no guardian without a mailbox. #1687 comes first |
| `termination_callback_end.qnt` | interface | 5 | 5 | 5 | the end no longer waits for a callback of `on_termination` (section 5, point 14) |
| `function_ref_end.qnt` | impl | 2 | 0 | 5 | the end of the system is not one step any more |
| `balancing_notice.qnt` | impl | 2 | 0 | 5 | the end waits for no notice |
| `pool_drain_idle.qnt` | impl | 2 | 0 | 5 | the inputs of `PoolDrainDecision` (section 7.4) |
| `system_end_waits.qnt` | impl | 2 | 0 | 5 | fewer things to wait for |
| `dispatcher_lifecycle.qnt` | impl | 4 | 2 | 5 | the end of a system closes the scheduler and stops no executor. The replay on a real system follows that. The step `terminate`, which only the replay of a single dispatcher uses, stands for the drop that stops the pools from then on (section 4.11). So the traces of the frozen registrations stay the same, and they need not move |
| `mailbox_scheduling.qnt` | impl | 2 | 0 | 5 | only the drop of a system closes a mailbox from outside |
| `dispatcher_direct_run.qnt` | impl | 2 | 0 | 5 to 7 | the end moves no runs, the list has no turns of guardians, and only the drop closes a system from outside |
| `dispatcher_pool_slots.qnt` | impl | 2 | 2 | 6 | no ticket is kept for a slot |
| `fatal_delivery.qnt` | interface | 2 | 2 | 7 | the system ends in the ordinary way (section 1.3) |
| `actor_liveness.qnt` | impl | 3 | 0 | 7 | no forced close cuts a running actor off |

In four more models only the comments change: `supervisor_hierarchy_stress.qnt`,
`scheduler_close_order.qnt`, `dispatcher_creation.qnt` and `dispatcher_execution_context.qnt`.
`guardian_delivery_contract.qnt` gives `/` a turn of its own: it logs the failure of another guardian
after the turn of that guardian, and a `Kill` to a guardian that is down waits in its mailbox. In `dispatcher_creation.qnt` the step `terminate` stands for the drop
of a system that cannot end from step 5 on. `dispatcher_execution_context.qnt` says that one executor
serves every task until the system ends. That stays true, because the default logger runs on the same
dispatcher and keeps its executor. After the end the dispatcher stops that executor itself, and the
replay has to wait for that before the next task.

These stay as they are, and their replays show that nothing else has moved: `system_termination.qnt`
as #2688 and the work before steps 2 and 5 leave it, `custom_guardian.qnt` as #2688 leaves it,
`guardian_strategy.qnt`, `user_guardian_supervision.qnt`, `escalate_supervision.qnt`,
`actor_system_lifecycle_status.qnt`, `terminate_from_receive.qnt`, `selection_anchor.qnt`,
`dispatcher_inheritance.qnt`, `named_execution_context.qnt`, `unstarted_queue.qnt`,
`mailbox_closing_queue.qnt`, `death_watch.qnt`, and the four typed models about the guardian and the end.
Some of the replays have to drive the system once more before they look at it.

`system_termination.qnt` can stay only if #2688 lets the two branches below a failed `/` stop in
any order. Today it says that the branch of `/system` ends first (section 5, point 9).
`custom_guardian.qnt` leaves that order open already.

### 7.4 Lean

- New: the state machine of the termination hooks.
- Unchanged: `StrategySelection::select`.
- Changed: `PoolDrainDecision` loses the inputs about stages, lists and drives of the end.
- Gone: the decisions of the settle (`TerminationSettleDecision`) and of the fatal
  delivery (`FatalDeliveryState`).

## 8. The steps

The work is cut into pieces of at most 8 points: the preparations of section 8.1 and the steps of
section 8.2. Each piece is complete in itself and becomes a commit that builds and passes its tests. A
piece that brings a contract becomes two commits, the contract with its replay first. No piece keeps an
old path next to a new one for the same actor.

The pieces go to `main` in five pull requests. The owner decided on 2026-12-24 that related issues go to
`main` together, in one pull request of separate commits that is merged with a rebase. The limit of 8
points applies to each piece. How the pieces are grouped is a proposal:

| Pull request | Pieces | Issues that it closes | Points |
| --- | --- | --- | --- |
| 1. The end of a system | #2688 with the contract of the end and the bubble walker. Then the replays of `actor_system_scope_termination.qnt` and `parallel_executor_lifecycle.qnt`, which add to that contract | #2688 | 7, and those of #2688 |
| 2. Before `/user` | the first five preparations, and the replays of `top_level_attach.qnt`, `default_pinned_dispatcher.qnt` and `boundary_close.qnt` | #1687 | 31 |
| 3. The unsubscriber, `/user` and `/system` | steps 1 to 3, and the changed wait of the start before step 3 | #2611, #2687 | 23 |
| 4. `/`, the end and the dispatchers | steps 4 to 6, #2608, and the replays that come before steps 5 and 6 | #2608, #2649, #2709 | 26, and those of #2608 |
| 5. A fatal failure and the start | steps 7 and 8 with their replays, and the follow-up on the shard boundary | #2446, #2610 | 27 |

### 8.1 Before the guardians

These do not depend on each other. Each is useful alone.

| Preparation | Before step | Points |
| --- | --- | --- |
| **Tests take an envelope in another way.** 34 tests get one by sending a message to a guardian and catching it at the boundary | 2 | 2 |
| **Tests drive a system before they look at a result.** 51 tests expect the start or a decision of `/user`, or a free name, in the same call. A mixed system gets the alias of section 1.2 | 2 | 3 |
| **`SpawnOrigin` becomes two values**, and the questions of section 4.3 get names | 2 | 3 |
| **The preset for Embassy** bounds its actors with the requirement of the dispatcher (section 1.5) | 2 | 2 |
| **The contract of an actor tree gets a model of its own** (#1687) | 2 | 8 |
| **The start runs the list of the caller and sleeps in turns** while it waits for a logger (section 4.5) | 3 | 2 |

The replays of the other frozen models of section 7.3 move in 10 pieces with 39 points together. For a
model of the kind `interface` the piece also writes the contract from Pekko's specs, and puts what is
internal into a model of the kind `impl`:

| Model | Before step | Points |
| --- | --- | --- |
| `top_level_attach.qnt` | 2 | 5 |
| `default_pinned_dispatcher.qnt` | 2 | 5 |
| `actor_system_scope_termination.qnt`, which goes away | 2 | 2 |
| `boundary_close.qnt` | 2 | 3 |
| `parallel_executor_lifecycle.qnt`, which goes away. #2711 comes first | 2 | 5 |
| `termination_callback_end.qnt` | 5 | 3 |
| `dispatcher_tickets.qnt`, which goes away. The schedule of `bug-1564.json` moves to the replay of `dispatcher_direct_run.qnt` | 5 | 3 |
| `dispatcher_pool_slots.qnt` | 6 | 2 |
| `fatal_delivery.qnt` and `fatal_delivery_contexts.qnt` | 7 | 3 |
| `extension_registry.qnt` | 8 | 8 |

These issues come first too:

- [#2688](https://github.com/fraktor-io/fraktor-rs/issues/2688) brings the bubble walker, so it comes
  before step 4. Its contract of the end comes before step 2, because the replays of
  `actor_system_scope_termination.qnt` and `parallel_executor_lifecycle.qnt` add to it.
- [#2722](https://github.com/fraktor-io/fraktor-rs/issues/2722) comes before step 2. When a typed
  guardian fails under `SupervisorStrategy.stop`, it stops itself in Pekko and the coordinated
  shutdown runs (`rethrowTypedFailure = false`,
  `actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:319`). `/` hears of no
  failure. In fraktor `/` hears of one today, and after step 2 it would log an event for it which
  Pekko does not have. Runs of Pekko 2.0.0 and of fraktor have confirmed both.
- [#2608](https://github.com/fraktor-io/fraktor-rs/issues/2608) comes before step 5. A coordinated
  shutdown runs on the default dispatcher here, and on the internal one in Pekko
  (`actor/CoordinatedShutdown.scala:715-717`). As long as that is so, `terminate` waits for a blocked
  default dispatcher, whatever the guardians do.
- [#2720](https://github.com/fraktor-io/fraktor-rs/issues/2720) comes before step 8. It holds the
  behavior of a typed guardian back until the system has started, as `GuardianStartupBehavior` does
  in Pekko.

Two fixes that this work needs are on `main` already:

- [#2719](https://github.com/fraktor-io/fraktor-rs/pull/2719) for
  [#2686](https://github.com/fraktor-io/fraktor-rs/issues/2686). A system with a given `/user` ends in
  every case since then, and step 2 makes every system such a system.
- [#2756](https://github.com/fraktor-io/fraktor-rs/pull/2756) for
  [#2699](https://github.com/fraktor-io/fraktor-rs/issues/2699). The default dispatcher runs a task
  whenever it comes, also when the value of the system is gone. From step 5 on the termination callbacks
  are such tasks. They come after the last actor of this dispatcher has left (section 4.4).

### 8.2 The guardians

| Step | What it does | What goes away | Points |
| --- | --- | --- | --- |
| 1. The unsubscriber | becomes an actor of `/system`, as the listener for dead letters is one today | its lists and paths, `unsubscriber_turn_order.qnt`, `unsubscriber_delivery_order.qnt` | 5 |
| 2. `/user` | gets a cell on the internal dispatcher. The path of a given guardian becomes the only one | the paths of the handle, the end's stages for the branch of `/user`. A trial deleted 953 lines and added 134, in 14 files | 8 |
| 3. `/system` | gets a cell, and the state machine of the hooks with its proof | the stages for hooks and for the branch of `/system`, `guardian_stop.qnt` | 8 |
| 4. `/` | gets a cell below the bubble walker. The walker starts the completion | the stage for the root | 5 |
| 5. The end follows from the stops | the callbacks and the completion hang on the walker. Each cell cleans up after itself, and each dispatcher stops its own pool. A system with threads goes on after the drop (section 4.11) | the drive of the end, the settle, the count as a condition, `termination_drive_handoff.qnt`, `run_end_attention.qnt` | 8 |
| 6. The dispatchers | with an executor hand their mailboxes to it, and only the others use the list | the system-wide record of runs, `reserved_end_waits.qnt` | 5 |
| 7. A fatal failure | calls `terminate`, together with [#2610](https://github.com/fraktor-io/fraktor-rs/issues/2610) | the forced close, `fatal_stop_unwind.qnt` | 5 |
| 8. The start | a given guardian starts with the other two | the drive at the end of the start | 3 |

Steps 1 to 6 follow each other. This is what each step needs besides:

| Step | Needs |
| --- | --- |
| 2 | #2722, the contract of the end from #2688, #1687, four preparations and five replays of section 8.1 |
| 3 | the changed wait of the start (section 8.1) |
| 4 | the bubble walker from #2688 |
| 5 | #2608, and the replays of `termination_callback_end.qnt` and `dispatcher_tickets.qnt` |
| 6 | the replay of `dispatcher_pool_slots.qnt` |
| 7 | step 5, and the replays of the two models of a fatal failure |
| 8 | step 4, #2720, and the replay of `extension_registry.qnt` |

Step 2 keeps the state machine for `/system`, `/` and the completion. It waits for the end of the
cell of `/user`, as it does for a given guardian today. The handle of `/` decides about every
`/user` that fails, and logs the event of section 4.3. Today it logs nothing for a given guardian
(#2687). 16 tests expect the event, the replay of `escalate_supervision.qnt` among them.

Between steps 3 and 4 `/user` and `/system` are cells below the handle of `/`. No code is written only
for this time. A given `/user` is such a cell today, and all that it needs from the handle exists:

- how it is installed (`install_system_actor`, `executor/spawn.rs:429`) and started (`point_child`,
  `:901`),
- who decides about its failure (`inline_decide`, `executor/executor_value.rs:7049`),
- what goes on when it has stopped (`guardian_stopped`, `:3009`), and how to ask whether its branch has
  ended (`branch_complete`, `:6199`).

Step 3 uses the same for `/system`. Step 4 deletes what only the handle needed.

Step 5 deletes two models with their replays. A model cannot be replayed without its code, so all of
it goes in one commit with more than 1,500 changed lines.

After step 6 the follow-up removes the transport of messages from the trait of the shard
boundary, 8 points, and with it `boundary_turn.qnt` and `pooled_boundary_delivery.qnt`. It is
done.

### 8.3 Other issues

| Issue | What this work means for it |
| --- | --- |
| [#2611](https://github.com/fraktor-io/fraktor-rs/issues/2611), messages that wait for `/user` when a system ends | solved by steps 2 and 3. Its criteria become tests there |
| [#2574](https://github.com/fraktor-io/fraktor-rs/issues/2574), a running guardian is called terminated | the part about guardians is solved by steps 2 to 4 |
| [#2649](https://github.com/fraktor-io/fraktor-rs/issues/2649), an envelope for a guardian overtakes | solved by step 4, because nothing for a guardian lies at the boundary any more |
| [#2687](https://github.com/fraktor-io/fraktor-rs/issues/2687), no event says that a given guardian failed | solved by step 2, because `/` logs for every guardian from then on |
| [#2720](https://github.com/fraktor-io/fraktor-rs/issues/2720), a system with a given guardian never ends when its start fails | comes before step 8 (section 8.1) |
| [#2722](https://github.com/fraktor-io/fraktor-rs/issues/2722), a typed guardian that stops itself skips the coordinated shutdown | comes before step 2 (section 8.1) |
| [#2688](https://github.com/fraktor-io/fraktor-rs/issues/2688), the termination completes although `/` has failed | comes before step 2 with its contract, and before step 4 with the bubble walker (section 8.1) |
| [#1687](https://github.com/fraktor-io/fraktor-rs/issues/1687), a contract for the stop of an actor tree | comes before step 2 (section 8.1) |
| [#2709](https://github.com/fraktor-io/fraktor-rs/issues/2709), the termination callbacks run on the thread of the caller | step 5 runs them on the default dispatcher, as in Pekko. If #2709 lands before, step 5 changes only who starts them |
| [#2721](https://github.com/fraktor-io/fraktor-rs/issues/2721), a function reference of a child that never starts keeps the system from ending | independent. After step 5 the end does not wait for such a reference, but those who watch it still have to be told |
| [#2725](https://github.com/fraktor-io/fraktor-rs/issues/2725), the library extensions are created although the system terminates | independent. Step 8 keeps that check (section 2.2) |
| [#2630](https://github.com/fraktor-io/fraktor-rs/issues/2630), a task that an executor drops leaves the count of its dispatcher | independent. It changes how a dispatcher counts in `dispatcher_lifecycle.qnt`, and step 5 changes who stops an executor there |
| [#2525](https://github.com/fraktor-io/fraktor-rs/issues/2525), the text of the debug events | the part about the event stream comes with step 1 |
| [#94](https://github.com/fraktor-io/fraktor-rs/issues/94), bookkeeping of every run | solved for systems with a pool by step 6 |
| [#2608](https://github.com/fraktor-io/fraktor-rs/issues/2608), a coordinated shutdown on the default dispatcher | comes before step 5 (section 8.1) |
| [#2583](https://github.com/fraktor-io/fraktor-rs/issues/2583), record who moves the end on | nothing is left to record after step 5 |
| [#2524](https://github.com/fraktor-io/fraktor-rs/issues/2524), an unsubscriber for `ActorEventBus` | takes the pattern of step 1 |
| [#2440](https://github.com/fraktor-io/fraktor-rs/issues/2440), children held by each parent | not needed before. Simpler afterwards, because every parent has a cell |
| [#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480), the mailbox is the task of the executor | comes after step 6, as the owner has decided, because both change `dispatcher_direct_run.qnt` and steps 1 to 6 delete four rules that need the ticket (section 4.9). Its part about the drop of a system that cannot end does not depend on any step, and brings the entry of section 1.7 |
| [#2730](https://github.com/fraktor-io/fraktor-rs/issues/2730), a dispatcher does not take the requirement of the default one | independent. The preset for Embassy needs one more setting when it lands (section 1.5) |
| [#2735](https://github.com/fraktor-io/fraktor-rs/issues/2735), whether the strategy for one child goes away | independent (section 1.1). If the three functions go, the question of section 4.8 goes with them |

## 9. Measurements with a prototype

A prototype made the built-in `/user` a cell on the internal dispatcher and left `/` and
`/system` as handles. It is thrown away. It stood on commit `224a2d6209c0` of `main` with the fix of
[#2686](https://github.com/fraktor-io/fraktor-rs/issues/2686) added, which was not on `main` yet. All
tests of the kernel, of the actor crate, of the test kits and of the typed crate ran, replays of the
first two included: 7,647 tests. 7,461 passed. These are the causes of the other 186:

| Cause | Tests | Answer |
| --- | --- | --- |
| The start or a decision of `/user`, or a free name, needs a run of `/user` | 51 | tests drive the system first |
| An envelope is caught at the boundary | 34 | tests take it in another way |
| The end of the system, which the prototype left to the old state machine | 26 | steps 2 to 5 |
| The event "guardian failed, shutting down system" is missing | 16 | the strategy of `/` logs |
| The system is mixed | 16 | the alias |
| `actor_of` right after `terminate` is accepted | 14 | as in Pekko (section 5, point 4) |
| The wrong row of the table in section 1.1 | 8 | section 4.8 |
| The test reads the lists of the handle | 7 | goes away with the lists |
| The kind of the reference in log events | 5 | section 4.3 |
| A windowed strategy without a clock fails at the start of `/user` | 4 | section 4.3 |
| Others | 5 | sections 4.1, 4.3, 4.7 and 5 |

No cause speaks against the design. On an earlier base, commit `71639ff2c18f` without that fix, 221
of 7,622 tests did not pass. 43 of these do not fail any more, all of them about the end of a system. 8
others pass no longer, and further runs confirmed the cause of each:

- 6 use a fixture that starts `/user` now, as a real system does. They pass when that start has run
  before the test begins.
- 1 is a mixed system. It passes with the alias.
- 1 expects an actor to handle the messages of its timers before a `stop` reaches it. In the prototype
  the run of `/user` comes first (section 4.7). It passes when the system is driven before the
  `stop`.

Further trials followed on top of the prototype. The first three ran on the same base, and the other
two on the earlier one:

| Trial | Tests | Result |
| --- | --- | --- |
| All threads of the default dispatcher block (section 7.1) | 3 | 0 pass on `main` (`a33a53e784bf`), 3 pass with the prototype |
| The tests of mixed systems with the alias | 16 | 15 pass |
| An actor is created right before `terminate`, once in each of 200 systems (section 7.1) | 3 | See below |
| The completion does not wait for live runs | 5,623 | 5 more fail. All are about the count itself |
| The start does not drive the system at its end | 7,354 | 7 more fail. 6 measure something right after the start, and 1 counts the allocations of a mixed system |

The third trial counted the systems in which the actor was constructed, started and stopped. The pools
had 8 threads each:

| 200 actors | Pekko 2.0.0 | `main` (`71791d9549fa`) | Prototype |
| --- | --- | --- | --- |
| Below `/user`, with pools | 200 | 159 to 200 | 200 |
| Below `/system`, with pools | 200 | 189 to 200 | 190 to 200. `/system` is still a handle there |
| Below `/user`, driven by hand | no counterpart | 0 | 200 |
| Below `/system`, driven by hand | no counterpart | 0 | 200 |

With pools `main` ran 11 times and the prototype 21 times. 7 of the 11 runs on `main` lost no actor below
`/user`. So the trial was repeated with a forced order. Each pool had one thread, and both threads were
held until `terminate` had returned. 11 runs with 100 systems each gave this:

| 100 actors | `main` (`71791d9549fa`) | Prototype |
| --- | --- | --- |
| Below `/user` | 74 to 91 | 100 |
| Below `/system` | 100 | 100 |

Five more trials ran on `main` without the prototype, the first one on `a33a53e784bf` and the others on
`c043910605bc`. On `71791d9549fa` the start of the second one failed again, and the fourth one had the
same result:

| Trial | Result |
| --- | --- |
| The preset for Embassy bounds its actors with the requirement of the dispatcher (section 1.5) | All 17 tests of its crate pass. One of them had to name the new mailbox |
| The start of a mixed system. Its logger runs on the internal dispatcher, and leaves the answer to an actor on the default dispatcher 0.2 s later (section 4.5) | The start fails when its timeout of 2 s is over. When it runs the list and sleeps in turns, it takes 0.2 s |
| The start of a system whose default logger runs on a pool, in a kernel without the feature `blocking-api` (section 4.5) | The start fails at once, as `1925.yaml` says. With the feature it succeeds |
| The drop of a system whose termination hook has not answered: driven by hand, mixed, and with a pool for the default dispatcher (section 4.11) | In all three the drop returns at once, and the value of the hook stays in memory. A later answer is not handled |
| The schedule of `bug-1564.json` in the replay of `dispatcher_direct_run.qnt` (section 7.3) | The real code follows the model. With the old fault in the model the replay fails at the step where the refused sender takes back the newer run |

The speed of spawn and stop was not measured. Step 2 runs that benchmark before and after its
change.

## 10. Rejected

- **Keep the handles and only move their work to the internal dispatcher.** It would solve
  point 1 of section 5 and none of the others. The end would still need the state machine.
- **Begin with `/` or `/system`.** A built-in `/user` as a cell below two handles is what a
  given guardian is today, so `/user` can go first without new code for the other two. The
  other way round, the handle of `/user` would have to send messages to a parent with a
  cell, and that code would be thrown away.
- **Wait for the children of each parent to be held by the parent
  ([#2440](https://github.com/fraktor-io/fraktor-rs/issues/2440)).**
  [#2583](https://github.com/fraktor-io/fraktor-rs/issues/2583) expects this order. The prototype
  shows that guardians as cells work with the shared table. #2440 becomes simpler afterwards,
  because every parent is a cell then.

## 11. The acceptance criteria

| Criterion of #2446 | Section |
| --- | --- |
| The design covers the start, supervision, termination hooks and the end, and splits the work into slices of at most 8 points | 4.1 to 4.4, 8 |
| Without a guardian from the user, the root, `/system` and `/user` are actors with mailboxes on the internal dispatcher | 4.1, 4.5 |
| A guardian from the user runs on the default dispatcher or the one its `Props` name | 4.5 |
| A system message at a guardian is handled before an ordinary one | 4.1, 5 |
| An actor that `actor_of` creates right before `terminate` starts before the end stops it (added on 2026-12-24) | 4.4, 5 (point 5), 7.1, 7.3 |
| The unsubscriber is an actor of `/system` on the internal dispatcher | 4.6 |
| While all threads of the default dispatcher block, a failure is handled and `stop` is carried out | 4.5, 7.1 |
| The rule for a strategy given at spawn stays, or changes with the owner's approval | 1.1, 4.8 |
| The end follows from the stop of the guardians, and systems with a pool need neither the list nor the record of runs | 4.4, 4.9 |
| A system driven by hand keeps the order of messages for each actor | 4.7 |
| The entry in `docs/pekko-differences/` is deleted | 6. The three entries about the guardians are deleted. The one about the count keeps its part about the drop and `terminate_and_run`, and names #2480 from then on |

# #727: `CoordinatedShutdown` task registration and phase execution

English | [日本語](./issue-727-coordinated-shutdown-tasks.ja.md)

Sub-issue [#727](https://github.com/fraktor-io/fraktor-rs/issues/727) of [#203](https://github.com/fraktor-io/fraktor-rs/issues/203). Builds task registration, cancellation, and phase execution on top of sub-issue A ([#719](issue-719-coordinated-shutdown-phases.md))'s settings and phase ordering, and adds 11 cases (4 through 14) of `CoordinatedShutdownSpec` to `crates/actor/bundle/tests/coordinated_shutdown_spec.rs`. Upstream is Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`) `actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala`. Bare line numbers below refer to that file.

## Public API

Public API shapes were confirmed with operations (2026-12-05). Each mirrors the upstream public API.

| Upstream | Port |
| --- | --- |
| `CoordinatedShutdown(system)` (extension, 191-201) | `system.register_extension(&CoordinatedShutdownId)` returns `Arc<CoordinatedShutdown>`. Reads `CoordinatedShutdownSettings` from setup, falling back to defaults |
| `addTask(phase, taskName)(task: () => Future[Done])` (605-614) | `add_task(phase, task_name, task)` where `task` is `FnOnce() -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>>` |
| `addCancellableTask(...)` (564-573) | `add_cancellable_task(...)` returns `Arc<dyn Cancellable>` |
| `IllegalArgumentException` from `require` (565-571, 606-612) | `Err(CoordinatedShutdownError::UnknownTaskPhase)` and `Err(CoordinatedShutdownError::EmptyTaskName)` |
| `run(reason)`, `run(reason, fromPhase)` (697, 715-777) | `run(reason)` and `run_from(reason, Option<&str>)`. Both return cloneable `CoordinatedShutdownFuture` |
| `shutdownReason()` (682) | `shutdown_reason() -> Option<Arc<dyn Reason>>` |
| `timeout(phase)` (795-800) | `timeout(phase) -> Result<Duration, CoordinatedShutdownError>` |
| `totalTimeout()` (805-807) | `total_timeout() -> Duration` |
| `UnknownReason` (121) | `UnknownReason` |

Upstream tests call the `private[pekko]` constructor `new CoordinatedShutdown(extSys, phases)`. This port does not expose a new constructor; tests place phases into setup and obtain the instance through the extension. Upstream `init` (the `terminate-system` task and JVM hook, 214-297) belongs to sub-issue C, so this extension registers no tasks yet. When sub-issue C adds `init`, note that test configs omit the `actor-system-terminate` phase; upstream overlays configs on `reference.conf` so that phase always exists. Sub-issue C must decide whether to overlay test phases onto defaults or how to handle a missing phase.

## Task registry and cancellation

`TaskRegistry` stores a list of tasks per phase name, matching upstream `registeredPhases` (405, 510-534). Each registration creates a new `ShutdownTask`, so registering the same closure under the same name three times runs it three times (case 6), matching why upstream does not make `TaskDefinition` a case class (410-413).

Each task transitions across three states (`Pending` holding the closure, `Cancelled`, and `Running`), matching upstream `TaskState` (416-420):

- `start` moves `Pending` to `Running` and returns the closure. On `Cancelled`, it returns nothing and counts the task as done (upstream `Cancelled => Future.successful(Done)`, 458-459).
- `cancel` moves `Pending` to `Cancelled`, returns `true`, and removes the task from the registry. On `Cancelled`, it returns `true` again (because `updateAndGet` at 465-482 yields `Cancelled`). On `Running`, it returns `false`.

Returning `true` for an already cancelled task differs from fraktor's `Cancellable` trait docs ("returns `false` if already cancelled"). Upstream's implementation diverges from Pekko's `Cancellable` docs in the same way, and case 8 asserts that all 200 `cancel` calls return `true`. Follow upstream behavior, leave the trait docs unchanged, and note the divergence on the implementation docs.

Tasks added to a running or already finished phase do not run, because starting a phase snapshots the registry list, matching upstream's `tasks.get(phaseName)` lookup at phase start (729, case 7).

## Phase progression

Only the first call to `run_from` fixes the reason and slices `ordered_phases` from the starting phase (716, 771-774). If the starting point is not a known phase name, the remaining list is empty and succeeds immediately, matching upstream `dropWhile`. Subsequent calls start nothing and return the same future (cases 9 and 10).

Phases open from the head of the remaining list:

1. If a phase has no definition (named only as a dependency), fail the run with `UndefinedPhase`. Upstream fails with `NoSuchElementException` on `phases(phaseName)` (722).
2. Skip phases with `enabled = false`. If tasks are registered, log `Phase [b] disabled through configuration, skipping [1] tasks.` at `Info` (723-727, case 13).
3. Treat phases with no registered tasks as completed immediately (728-731).
4. Otherwise, schedule the deadline first, then call `start` and invoke the closure for every snapshotted task. If no task actually started (all cancelled), cancel the deadline and finish the phase immediately. Upstream calls `after` after `phaseDef.run` (737-761). Scheduling first ensures that on hosts that do not catch panics, a panicking task closure still lets the phase finish on its deadline. The only difference is the time spent invoking closures.

A phase finishes when all started tasks finish or when the deadline fires (`Future.firstCompletedOf`, 762), at which point the next phase opens. Assign each opened phase a monotonic epoch and tag deadlines and completions with it so late notifications from finished phases do not count against the next phase. Mark the phase when the deadline input is queued so that if a deadline fires while polling a task and that last task then finishes, the earlier deadline still wins (unit test `a_timeout_that_fires_while_a_task_is_polled_wins_over_its_end`).

Once the run ends, the registry drops all tasks and ignores later registrations. Even if an unrun task closure holds an `Arc<CoordinatedShutdown>`, no cycle remains (unit test `a_task_added_after_the_run_ended_is_not_kept`).

## Recovery and deadlines

- When a task fails in a `recover = true` phase, log `Task [a1] failed in phase [a]: boom` at `Warning` and count that task as finished (436-441, case 11). Keep waiting for other tasks in the same phase.
- When a task fails in a `recover = false` phase, end the run with that failure (`Future.sequence` failure, 494-496).
- On deadline expiration, if `recover = true`, log `Coordinated shutdown phase [b] timed out after 100 milliseconds` at `Warning` and advance to the next phase. If `recover = false`, end the run with a `TimeoutException` carrying the same message and do not open later phases (750-755, cases 11 and 12). Format the duration like Scala's `FiniteDuration.toString`. Because phase timeouts are read in milliseconds (sub-issue A), only `1 millisecond` and `<N> milliseconds` are needed.
- If a task closure or future panics on an execution host that catches panics (the `std` host), treat it as a task failure matching upstream exceptions: closure panics log `Task [..] in phase [..] threw an exception before its future could be constructed: ..` (443-451), and future panics log `Task [..] failed in phase [..]: ..`, both following `recover` rules (unit test `a_panic_in_a_task_is_the_failure_of_the_task`). On a `no_std` host that does not catch panics, the panic unwinds out of the driving call, that task never finishes, and the phase finishes on its pre-scheduled deadline.
- Schedule the deadline with `FnSchedulerTask::run_on_close` so it also runs when the scheduler closes. Upstream's scheduler executes remaining tasks on close, firing `after`. The branch that treats this as a premature timeout in `actor-system-terminate` (745-747) belongs to sub-issue C.
- If scheduling the deadline fails with `ScheduleError::SchedulerShutDown`, wait for tasks without a timeout, matching upstream catching `IllegalStateException` from `after` and returning `result` (758-760). Fail the run on any other scheduling error.
- Tasks in a phase that timed out and moved on keep running. Upstream task `Future`s continue to completion independently of the phase, so keep polling their futures when woken instead of dropping them.

Handling early timeouts caused by system termination in `actor-system-terminate` (745-747) is in scope for sub-issue C, which wires the system.

## Call and lock boundaries

Task closures, future polls, wakers, the scheduler, and logging all execute with no lock held. Calling `add_task`, `cancel`, or `run` from inside a closure or future does not re-enter locks.

- Run inputs have three kinds: `Open` (open a phase), `Poll` (poll a task), and `Deadline` (deadline fired). Inputs enqueue into a queue, and only the single call holding the `driving` flag drains them in order. Other threads and re-entrant calls only enqueue and return. Synchronously completed futures and self-waking polls process through the same queue without recursion.
- `CoordinatedShutdownFuture` stores only the first result. Clone waiter wakers before locking, and drop unneeded clones, losing results, and wake wakers after releasing the lock.
- Drop closures removed by `cancel` and completed futures after releasing locks, so a closure's `Drop` cancelling another task cannot deadlock (unit test `a_cancelled_function_is_dropped_after_the_locks_are_released`).
- Clear the `driving` flag even if the driving call unwinds from logging, scheduling, or a task panic on a non-catching host. The next input drives any remaining queued work (unit test `a_panic_while_driving_leaves_the_run_drivable`).
- Count task completion under the same lock that removes it from `started`, so a deadline queued after that lock cannot beat the finished task.
- Publish the run result before the registry releases its tasks, so the result is already delivered even if a dropped closure panics in `Drop`.
- Task wakers and deadline tasks drive the run and hold weak references to `CoordinatedShutdown`. Because the extension lives as long as the system, dropping all strong owners before the run finishes prevents the run from progressing or completing. Document this contract on `run_from`.
- When no call is driving, `wake` drives the run inline and polls futures on the waking thread. Because holding a mutex that `poll` acquires while calling `wake` would deadlock, document that futures must release locks before waking. Upstream runs `Future` continuations on `internalDispatcher` (717); polling on a separate execution context via the system dispatcher is part of sub-issue C ([#1229](https://github.com/fraktor-io/fraktor-rs/issues/1229)).
- `alloc::task::Wake` and `Waker::from(Arc)` are unavailable on targets without pointer atomics. Builds for those targets are tracked in [#243](https://github.com/fraktor-io/fraktor-rs/issues/243).

Do not touch `ActorSystem` execution permit re-entry (#688, #689). At this stage, tasks and completions enter from the test thread and scheduler ticks; re-entry when phases advance inside `receive` will be verified in sub-issue C.

## Borrowing and weak references

Tasks in cases 7, 8, and 14 register or cancel tasks on the same `CoordinatedShutdown` while running. Two options were compared:

| Option | Case 14 (synchronous registration in closure) | Cases 7 and 8 (registration and cancellation inside returned future) | Ownership |
| --- | --- | --- | --- |
| Pass `&CoordinatedShutdown` to closure | Works | Does not work: a `'static` future cannot borrow it, requiring an owned handle anyway | Prevents cycles by type, but adds an argument absent upstream |
| Task holds `Weak<CoordinatedShutdown>` | Works | Works: the future holds `Weak` and upgrades on use | Keeps upstream's zero-argument closure; holding `Arc` would form a cycle `CoordinatedShutdown` -> registry -> closure -> `CoordinatedShutdown` until run |

We chose the weak-reference option. It keeps upstream's `() => Future[Done]` shape and adds no extra public surface. Document avoiding `Arc` cycles on the type; all tests pass `Arc::downgrade`.

Internal references follow the same direction. `CoordinatedShutdown` holds strong references to the registry and run state. Tasks hold weak references back to the registry, and wakers and deadlines hold weak references to the run state. Cancellation handles (`Arc<dyn Cancellable>`) do not keep the registry alive, so cancelling after all owners drop simply drops the closure and returns `true` (unit test `dropping_the_shutdown_releases_its_pending_tasks_and_their_handles_hold_no_registry`).

## `no_std` completion type

Do not add a general-purpose `Promise` to the kernel. Tasks return `core::future::Future`, and the run polls them with its own waker. Run completion uses `CoordinatedShutdownFuture` (the same slot pattern as `TerminationFuture`, implementing `core::future::Future`) with `is_completed` and `result`. `await_result` is omitted because tests at this stage do not need it. The manual-clock future helper lives only in tests.

## Test observations

Tests use public APIs only. Each system uses `SchedulerSettings::new(10 ms)` with a manual clock that tests advance one tick at a time. Upstream `Thread.sleep` and `Future { ... }` bodies map to work scheduled on the system scheduler. Upstream test actors and probes map to recorded logs in the test. A function reference subscribed to the event stream collects and counts `Warning` and `Info` logs.

| Case | Upstream line | Test name | What it verifies |
| --- | --- | --- | --- |
| 4 | 142 | `coordinated_shutdown_must_run_ordered_phases` | Still pending at 50 ms waiting on `b2`; succeeds with `A, B, B, C` after `b2` completes |
| 5 | 171 | `coordinated_shutdown_must_cancel_shutdown_tasks` | Only cancelled `copy2` does not run |
| 6 | 206 | `coordinated_shutdown_must_re_register_the_same_task_if_requested` | Two non-cancelled registrations of the same closure run out of three |
| 7 | 239 | `coordinated_shutdown_must_honor_registration_and_cancellation_in_later_phases` | Timeline below |
| 8 | 309 | `coordinated_shutdown_must_cancel_tasks_across_threads` | All 200 cancellations across 25 threads return `true`; remaining 10 `A` tasks and the 10 `B` tasks they add run |
| 9 | 366 | `coordinated_shutdown_must_run_from_a_given_phase` | Runs `B, C` starting from `b` with `CustomReason` |
| 10 | 386 | `coordinated_shutdown_must_only_run_once` | Second `run` does not run `A` and keeps the first reason |
| 11 | 403 | `coordinated_shutdown_must_continue_after_timeout_or_failure` | Warns on `a1` failure, waits for `a2`, runs `b`, warns on `b` timeout, runs `c`; one warning each |
| 12 | 443 | `coordinated_shutdown_must_abort_if_recover_is_off` | Fails with `TimeoutException` on `b` timeout; `c` does not run |
| 13 | 465 | `coordinated_shutdown_must_skip_tasks_in_disabled_phase` | Skips `b` and runs `C`; one `Info` log |
| 14 | 486 | `coordinated_shutdown_must_be_possible_to_add_tasks_in_later_phase_from_task_in_earlier_phase` | `a1`'s closure registers into `b` and runs `A, B` |

### Case 7 timeline

Upstream `Future { ... }` bodies run on another thread after the closure returns. In the port, phase `a` task bodies run after 1 tick and phase `b` task bodies run after 5 ticks.

| Time | Events | Assertions |
| --- | --- | --- |
| Right after `run` | All 3 closures in phase `a` return; bodies have not run yet | Log is empty; `taskB` is not cancelled; run is pending |
| After 1 tick | `taskA`'s body cancels `taskB`; second body adds `dependentTaskB` to `b`; third adds `dependentTaskA` to `a`; phase `a` finishes and phase `b` opens | Log has only `A cancels B`; `taskB` is cancelled; run is pending |
| After 5 more ticks | `dependentTaskB` in `b` records `A adds B`; remaining `taskB` body registers into finished phase `a` | Run succeeds; log has `A adds B` and `A cancels B` |
| Next 10 ticks | Nothing happens | Log still has 2 entries; the 2 tasks added to `a` never run |

## Quint and Rust verification

[`coordinated_shutdown_tasks.qnt`](../../crates/actor/kernel/specs/interface/coordinated_shutdown_tasks_contract.qnt) was written solely from upstream `register`, `cancel`, and `run`. It models 3 phases (`b`'s `enabled` and `recover` chosen at init), 6 registrations, and a 2-tick deadline. Actions are `register`, `cancel`, `start`, `complete`, and `tick`, with 10 named runs covering all actions. Time stops at 6, while an open phase can advance to its deadline. Six invariants hold: reason never changes, result never changes, tasks start only when their phase opens, cancellation and execution are irreversible, phases open in order, and a phase finishes only on all-tasks-done, deadline, or non-recoverable failure. The last invariant also requires a non-recoverable phase ending unsuccessfully to finish the run with `TaskFailed` or `TimedOut` without opening later phases.

Verified with `quint run` that five broken variants each violate the invariants: cancelled tasks still run, tasks added to a running phase join it, a non-recoverable phase advances on timeout, the first completed task opens the next phase, and a second `run` restarts execution.

Rust replay (`coordinated_shutdown_mbt_test.rs`) feeds the same actions into `CoordinatedShutdown` with a manual scheduler and checks task states, reason, active phase, run result, last cancel return value, and time. Because task results are recorded when futures return `Poll::Ready`, replay also checks that timed-out task futures keep being polled. Named runs replay without `quint` from fixtures written by `scripts/quint_run_fixtures.py`, and broken-variant runs assert divergence from Rust at the final mutated step (by index). Random trace replay runs in the `quint` job.

## Differences from upstream

- `total_timeout` uses saturating addition. Upstream `FiniteDuration` addition throws on overflow.
- Debug logs (`Performing phase [..] with [..] tasks`, etc.) are not emitted; upstream also emits them only when Debug is enabled.
- Log source name is `CoordinatedShutdown`. Upstream uses `Logging(system, classOf[CoordinatedShutdown])`.
- `total_timeout` skips timeouts for phases named only as dependencies. Upstream throws `IllegalArgumentException` there.
- On a `no_std` host that does not catch panics, a panicking task is not recorded as failed and its phase ends on timeout. On a `std` host, it fails the task like an upstream exception.

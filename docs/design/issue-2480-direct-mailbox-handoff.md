# Handing the mailbox to the executor, and ending a system without a count

English | [日本語](issue-2480-direct-mailbox-handoff.ja.md)

This page is a design for review. It changes no code. It answers what
[#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) still needs, and it
gives the owner the decisions that must be made before the work starts.

The base is `main` at `558b2fd1b5`. Paths below `kernel/` are short for
`crates/actor/kernel/src/kernel/`. The references to Apache Pekko are to v2.0.0 at
`9fbd2283b1cf701c90a1223bf621942c191db61f`, below
`actor/src/main/scala/org/apache/pekko`.

Each claim says what stands behind it. **Read** means read in the code at the base.
**Reported** means taken from a pull request. **Guess** means that nobody has
measured it.

## 1. What is left of #2480

The issue describes an executor that gets a ticket and a run number. That is no
longer what `main` does. The hand-over itself is done, and one difference remains.

| Acceptance criterion of #2480 | State on the base | Evidence |
| --- | --- | --- |
| A design is reviewed before the implementation starts | open | this page |
| The executor receives the mailbox itself, with no ticket and no run number | done | `Runnable` (PR #2648), `Mailbox::into_task` (PR #2913), number and ticket removed (PR #3064) |
| At most 3 `Arc` clones and 4 operations for an idle actor, and a batch no dearer than before | done | 3 and 3, and 1.2 and 1.2 in a batch (PR #3111). See [section 3](#3-the-clones-and-operations-of-one-message) |
| The script measures the pooled test, and the row with 4 clones and 5 operations is gone | done | `scripts/condition_one_coverage.py` ties `pooled_a_send_that_wins_the_reservation_hands_its_mailbox_over` to the path `Pooled` |
| Refused twice: idle, error published, next message schedules again | done | `kernel/dispatch/pool/executor_link.rs`, `hand_over_again` |
| The end waits for every run, and no message is lost at a close | done, **through the count** | `ReservationTracker` |
| The entry in `docs/pekko-differences/` is gone | **open** | `2480-count-of-live-work.yaml` |

Two remarks on the table.

- The criterion names the path `Wins`. That path is now the hand-driven one, with 2
  clones and 1 upgrade. `Pooled` was added for the pools and took its place.
- `2480-runnable-one-run.yaml` is not part of the rest. It records how the port type
  `Runnable` stands for a JVM `Runnable`, and it stays.

So the rest of #2480 is the count of live work. `ReservationTracker` counts every run
of every mailbox of a system. Pekko has no such count.

## 2. The hand-over today, next to Pekko

| Step | Pekko | fraktor on the base (read) |
| --- | --- | --- |
| Ask whether a run has work | `canBeScheduledForExecution` (`dispatch/Dispatcher.scala:150`) | `has_run_to_make`, `kernel/dispatch/mailbox.rs:609` |
| Win the scheduled bit | `setAsScheduled` (`dispatch/Mailbox.scala:216-225`) | `set_as_scheduled`, `mailbox.rs:615` |
| Hand over | `executorService.execute(mbox)` (`Dispatcher.scala:153`) | `ExecutorLink::hand_over`, `executor.execute(task)` |
| Retry once | `execute(mbox)` again (`:157-158`) | `hand_over_again`, second `execute` with the same task |
| Give up | `setAsIdle`, report, throw (`:161-166`) | drop the task, `set_as_idle`, `finish_refusal` |
| Run | `if (!isClosed) { processAllSystemMessages(); processMailbox() }`, then `setAsIdle` and `registerForExecution` (`Mailbox.scala:262-272`) | `Mailbox::enter_slot`, `MailboxRun::handle`, `leave_idle` |

Two steps have no counterpart in Pekko. The sender takes a place in the count before
it sets the bit (`mailbox.rs:612`), and the run gives the place back when it is
dropped (`Drop for MailboxRun`, `kernel/dispatch/mailbox/run.rs:327-331`).

### 2.1 How ownership moves

`Runnable` owns one reference to the mailbox. It is an address and a table of two
functions, `run` and `drop`. `Mailbox::into_task` turns the `Arc` into it with
`Arc::into_raw`, so the move counts nothing.

```rust
fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure>;

pub enum ExecutionFailure {
  Rejected(RejectedExecution), // gives the same task back
  NoThread(NoThread),          // the executor keeps the task, but has no thread for it
}
```

The signature stays as it is. A refusal returns the task by value, so the caller
retries with the one reference that it had. No second handle is cloned as a backup.
`ExecutorLink` has a `Weak` to its mailbox, and only the cold path of a refusal
upgrades it.

### 2.2 No mailbox is a node of a queue

Pekko warns at `Mailbox.scala:62-78` that a mailbox must not be a `ForkJoinTask`. It
is one object that is submitted again and again. A pool that links the object itself
into its queue can then be damaged by its own history.

The port forbids the same thing in its contract: the address of a task is no
identity, and each `execute` makes an entry of the executor's own. An intrusive queue
that links mailboxes would save one move of a few words. It would also bring back
exactly this hazard, so it is ruled out.

### 2.3 Every executor

| Implementation | Where the task waits | Refuses with the task when | Drops an unrun task when |
| --- | --- | --- | --- |
| `ForkJoinExecutor` (`adaptor-std`) | an entry with a stamp of its own in `TaskQueues` | it is shut down, or no thread starts and no worker lives (`withdraw(stamp)`) | its queues are dropped |
| `ThreadPoolExecutor` (`adaptor-std`) | an entry of its queue | it is shut down. A full queue runs the task on the caller instead | its queue is dropped |
| `AffinityPoolExecutor` (`adaptor-std`) | an entry of the queue that the affinity key selects | the pool is shut down or the queue is full, as its rejection handler decides | its queues are dropped |
| `TokioDispatcherExecutor` (`adaptor-tokio`) | an entry of `RunQueue` | the queue is closed or no worker started, with the cause | the queue is dropped |
| `ExecutionContextExecutor` (kernel) | in the closure for the context, or in the list of the caller | the context refuses the closure | a task that waited is refused twice. It is reported |
| `CallerExecutor` (kernel) | nowhere. It runs the task at once | never | never |

`LazyDispatcherExecutor` is not in the table because it is Pekko's `Dispatcher`, not an
executor. It counts the attached actors as `inhabitants`, as
`dispatch/AbstractDispatcher.scala:158-172` does, and `ExecutorLink` goes past it to the
executor. `ManualExecutor` is the list of a system that its caller drives. It takes a
`MailboxRun`, not a `Runnable`. The adaptors for Embassy and Wasm define no
`DispatcherExecutor`, so their systems use that list.

**No implementation changes in this design.** The port keeps its contract and its
signature.

### 2.4 Sibling paths

| Path | Today (read) | After this design |
| --- | --- | --- |
| Normal run | place in the count, bit, hand-over, run, idle, place back | the same without the two steps of the count |
| Refused once | the same task goes to the executor that the dispatcher has now | unchanged |
| Refused twice | task dropped **before** `set_as_idle`, then the error is published and returned to the sender. The next message schedules again | the order stays until [section 6.2](#62-the-waiting-run-word) |
| Kept without a thread (`NoThread`) | reported, and the mailbox stays scheduled | unchanged |
| The executor drops an unrun task | the run is given up, and the mailbox stays scheduled, as in Pekko | unchanged, but nothing is given back |
| Close while a task waits | the close takes the run and its place. The task finds nothing | the task finds a closed mailbox and ends, as `run` does in Pekko |
| The actor panics in a run | bit cleared, mailbox reserved again, the panic goes on | unchanged |
| Shutdown | the end waits until the count is zero | [section 5.2](#52-who-waits-for-what) |
| Drop of the system | the same | [section 5.2](#52-who-waits-for-what) |
| Forced release | completion waits for the count | [section 5.3](#53-the-forced-release) |

## 3. The clones and operations of one message

The gate counts an `Arc` clone as one operation and a `Weak` upgrade as one. It does
not count drops. That is the definition of condition 1 in
[the executor design](issue-234-multithread-executor.md), section 11.11.7.

**One message to an idle actor on a pool: 3 clones, 0 upgrades, 3 operations.**

| # | Clone | Place |
| --- | --- | --- |
| 1 | the sender, for the envelope | `impl Clone for ActorRef`, `kernel/actor/actor_ref/actor_ref_impl.rs` |
| 2 | the mailbox, for its run. This reference becomes the task | `kernel/dispatch/mailbox.rs:616` |
| 3 | the link to the executor, for the sender | `kernel/dispatch/mailbox/run.rs:282` |

The thread that runs the mailbox clones nothing. `Arc::from_raw` takes the reference
back, and `link.acquire` moves the link out of its slot and back.

**A batch: 1.2 clones for each message at a throughput of 5.** Each message clones its
sender. Once for five messages, the run that leaves messages behind clones the link for
the next hand-over (`kernel/dispatch/mailbox/execution/task.rs:101` or `run.rs:282`).
It hands over the same mailbox reference.

The gate in CI compares for equality, so a fourth clone fails it. The step that counts
the clones passed on `main` at `263ef662b8` (job `kernel-no-std`, 2026-12-29). The three
places of the table are the same at the base (read). The script was not run again for this
page.

**This design changes none of these numbers.** The count is not an `Arc`, so condition 1
does not see it. The `Arc<ForcedEnd>` stored on each `Mailbox` ([section 5.3](#53-the-forced-release))
is cloned once when the mailbox is created and is never cloned or touched on a normal run.
What goes away is one compare-and-exchange and one `fetch_sub` for each run, on one cache
line that all actors of the system share. A sender that loses the bit pays both too. How
much time that saves is a guess until slice 4 measures it.

## 4. Why the count exists

The count has seven uses (read). Each one needs an answer before the count can go.

| # | Use | Place | Answer |
| --- | --- | --- | --- |
| 1 | The end is over only when no work is live | `EndWait::is_over`, `end_wait.rs:214` | `end_is_over()` and `forced_shares_out == 0`, [5.1](#51-the-actor-value-goes-before-the-parent-hears-of-the-stop) and [5.2](#52-who-waits-for-what) |
| 2 | A caller sleeps while other threads work | `PoolDrainInput.live_work` | `others_may_run`, computed inside `PoolDrainDecision::decide`, [5.2](#52-who-waits-for-what) |
| 3 | A context that leaves the system wakes sleepers when it was the last | `WakeWaiters::drop`, `executor_value.rs:6751` | the wake rule and `SeqCst` hand-over of [5.2](#52-who-waits-for-what) |
| 4 | A forced release completes `when_terminated` after the last run | `arm_completion` | `ForcedEnd` and the `CellSlot` states of [5.3](#53-the-forced-release) |
| 5 | A forced release lets no new run in | `try_acquire` returns `false` | every mailbox (including spawning actors and late orphans) is closed before the forced-end barrier releases, and a closed list takes no task ([5.3](#53-the-forced-release)) |
| 6 | A sender on the calling thread stops looping after a forced release | `is_closed`, `mailbox.rs:522` | `mailbox.is_closed() \|\| mailbox.forced_end_is_closed()`, [5.3](#53-the-forced-release) |
| 7 | Tasks of the list and the termination callbacks hold a place | `WorkShare`, `CountedTask`, `TerminationTask` | the list, the drives of other contexts, and the callback driver / teardown guards ([5.2](#52-who-waits-for-what)) |

`ReservationTracker` also keeps the signals of sleeping callers. That part stays as a small
type of its own, `EndSleepers`, under `kernel/executor/end/` ([section 5.4](#54-platforms-and-module-layout)).
Neither `Mailbox` nor `ExecutorLink` calls `EndSleepers` on a normal run. Each `Mailbox` holds
only `Option<Arc<ForcedEnd>>`, which is touched exclusively on the cold closed-slot and
calling-thread contention paths ([section 5.3](#53-the-forced-release)).

### 4.1 The reason behind uses 1 to 3

When an actor stops, fraktor tells its parent first and drops the actor value later. The
value is dropped at the end of the run, when the cell goes back into a slot that has
closed. In between, the stop can run through the whole tree. `/` ends and
`when_terminated` completes while the first child still holds its sockets and files. The
count hides this from a caller of `drop` and `terminate_and_run`.

It does not hide it from a parent. A parent that gets `Terminated` may start a new child
while the old value still has its port open. In Pekko the user releases such things in
`postStop`, which comes before the parent hears of the stop
(`actor/dungeon/FaultHandling.scala:247-276`). In Rust the user often releases them in
`Drop`.

## 5. The design

### 5.1 The actor value goes before the parent hears of the stop

`finish_terminate` drops the actor value right after `post_stop` and before closing the
mailbox or telling the parent.

```text
post_stop -> clear_for_termination (drop 5 user-holding fields under failure_catcher, inside CellFrame)
          -> stop function refs -> close the mailbox -> tell the parent
          -> tell the watchers -> unwatch -> debug log
```

The end of the tree then follows from the drops. A parent finishes only after all its
children have told it. So when `/` ends, every actor value of the tree is gone, and
nobody has to count.

**Exact placement and fields cleared.** The drop must **not** be placed in
`CellLocalState::reset_incarnation()` (`actor_cell.rs:94`), because `reset_incarnation` is
also called in `create_now` (`executor_value.rs:3335, 3362, 3368, 3374`), `fault_create`
(`6023`), and `finish_recreate` (`6166`), where `props` and the old `behavior` must survive.
Instead, add a dedicated `ActorCell::clear_for_termination()` invoked **only** from
`run_post_stop` (`executor_value.rs:3989-4012`).

Five user-holding fields live on `ActorCell` / `CellLocalState`:

1. `cell.behavior` (`Option<Box<dyn Actor>>`)
2. `cell.stack` (`BehaviorStack`, which `run_post_stop` currently never clears because it
   builds a fresh `BehaviorStack::new()` at `executor_value.rs:3994`)
3. `cell.local.props` (`Props` and its captured user closures — note that
   `CellLocalState::take_local_state` at `actor_cell.rs:395` currently clones `self.local.props`
   into the placeholder `empty` left inside `cell.local`, so `props` must be stored as
   `Option<Props>` or replaced after `restore_local_state` with zero lingering clones!)
4. `cell.local.stash` (`Vec<(u64, Envelope)>`, currently cleared outside `failure_catcher` at
   `executor_value.rs:4006`)
5. `cell.failed_message` (`Option<FailedMessage>`, currently cleared outside `failure_catcher`
   at `executor_value.rs:4009`)

While a hook runs, the placeholder keeps its clone of `props`. Without a catcher, a hook that
unwinds takes the lent state with it, but the system stays open, and the next restart builds the
actor from that clone.

In Pekko, the failures that an actor recorded for its children are a part of the actor value
(`ActorAdapter.scala:83`). Here they are in `cell.local.child_failures` since #3421. They go
first, in the same place and under the same `failure_catcher`. If one of them panicked outside
of it, the panic would leave the mailbox run and end the process on a thread pool.

All five fields are taken out of `cell` after `restore_local_state(local)` and dropped
sequentially **under `failure_catcher`** with nested `settle_unwind`, so that:

- **Every drop runs inside the one `CellFrame` of `post_stop`** (before `drop(frame)` at
  `executor_value.rs:4010`). If a destructor drops the last `ActorSystem` handle or calls
  `terminate_and_run()`, `is_context_inside_actor()` (`executor_value.rs:2143`) still returns
  `true`, so the actor never deadlocks waiting for its own `finish_terminate` to notify its
  parent. Another thread hears the same: the actor lives while a destructor runs, also when a
  forced end closes its mailbox meanwhile. Behind this frame nothing enters a frame of the
  actor again, so a stopped actor stays ended (`dispatch/Mailbox.scala:199-210`).
- **A panicking destructor** counts as a `post_stop` failure: on a host with a catcher,
  the error is published (`FaultHandling.scala:254-257`), remaining fields still drop, and
  termination continues. On a catcherless host, `settle_unwind` drops the remaining fields
  before unwinding into `FinishTerminateCleanup`.
- **Sibling teardown paths are aligned in the same slice**:
  - A guard in `run_post_stop` calls `cell.clear_for_termination()` inside the frame,
    whichever way `post_stop` ends. When `post_stop` itself unwinds on a catcherless host, all
    five fields are still in `cell` and are dropped there, before `FinishTerminateCleanup::drop`
    (`executor_value.rs:3758-3810`) closes the mailbox and notifies the parent. When one of the
    five destructors panicked, the fields already taken out are `None`/empty and are never
    dropped twice. A destructor that panics while `post_stop` unwinds is contained in the
    guard, and the caller gets the panic of `post_stop`.
  - `abort_rejected_router_head` (`executor_value.rs:2828-2836`) currently calls
    `child_ended_under(&parent, head)` (freeing the child name) **before** `drop(cell)`.
    Reverse that order so `drop(cell)` (dropping `Props`) finishes before the name can be
    reused. Audit `abort_unstarted_child` (`executor_value.rs:2934`) for the same ordering.
  - The creation of a router (`try_spawn_router`) must not free the name in front of that
    abort. It drops its own copy of `Props` before it installs the head, and hands the abort a
    name that the parent has only reserved. The abort sends the parent `Supervise` after the
    name is free: the parent takes a child whose name is reserved for its own
    (`dungeon/Children.scala:169-179`), and Pekko's parent reports an unregistered child here
    (`ActorCell.scala:712-727`).
- **Nothing later reads the five fields.** `tell_watchers_we_died`, `unwatch_watched_actors`,
  `flush_deferred_replies`, and `handle_invoke_failure` use only watch state, replies, and
  actor references (read). `Props` is read only at creation and restart (read). The cell
  itself stays until `RunGuard::drop`.
- **A slow destructor** delays the parent, as a slow `postStop` does.

**Some actors stop outside the tree.** The children of a router head whose start was given up
and leftover children cleared when their parent ended have no parent (`orphaned_stopping`,
`executor_value.rs:444`). They tell nobody, so `/` can end first. When `close_tables_and_boundary`
closes them at ordinary system end, it uses the `ForcedEnd` shares of
[section 5.3](#53-the-forced-release), and `drop` and `terminate_and_run` wait until those
shares return. `when_terminated` does not wait for them, as today.

**A restart keeps its order.** The recipe builds the new actor while the old one still exists,
matching Pekko's `newActor` (`actor/ActorCell.scala:641-652`). When the recipe throws, the old
instance remains and its `postStop` runs at stop (`FaultHandling.scala:254`, `:278-302`).

**Pekko parity trade-off.** In Pekko (`FaultHandling.scala:254-275`, `ActorCell.scala:737-745`),
`clearFieldsForTermination()` at line 274 only nulls references for JVM GC — **zero user code
runs after line 257**. In Rust, `Drop` runs user code. Running `Drop` after notifying parent
and watchers (at line 274) would run user teardown after `Terminated` and after
`ActorSystem::drop` returns, and outside line 254's `catch -> publish(Error)` block. Running
`Drop` immediately after `post_stop` keeps user teardown and error catching in Pekko's
line 254–257 phase, while requiring an owner-approved `Environment` entry in
`docs/pekko-differences/` plus the matching `CAUTION` note in the interface `.qnt` spec
([decision 1](#8-decisions-for-the-owner)).

### 5.2 Who waits for what

#### System execution-mode classification (`has_background_threads`)

In fraktor-rs, dispatchers are configured per actor. Four real configurations exist:

1. **Fully pooled async system**: guardians and default dispatcher run on background pool
   threads (either standard thread pools with `default_execution_context == None`, or a
   `BootstrapSetup` `ExecutionContextExecutor` whose one-time probe resolved to `Async`).
2. **Purely caller-driven system**: `no_std`, Embassy, `wasm32`, `Manual` default dispatcher
   with no pooled/pinned actors, or `ChannelBoundary` with an `internal_dispatcher_executor_factory`
   (`internal_slot` only, whose tasks are already tracked by `InternalTaskExecutor::in_flight`
   and `deferred_completions`).
3. **`BootstrapSetup` with `InlineTaskExecutor`** (`ExecutionContextExecutor` at
   `execution_context_executor.rs:51-55`): `pool.has_default_executor()` is `true`, yet zero
   background threads exist (the cached one-time `runs_drop_off_thread()` probe at
   `internal_task_executor.rs:300-355` detects `ran_inline == true` and records `Inline`).
4. **Hybrid system**: `Manual` default dispatcher (so guardians run on `ManualExecutor` and
   `is_fully_pooled()` is `false`) with one or more child actors on a `ThreadPoolExecutor`,
   `ForkJoinExecutor`, `AffinityPoolExecutor`, `TokioDispatcherExecutor`, or `PinnedDispatcher`.

Define **one unified predicate** `SharedTables::has_background_threads(&self) -> bool`,
without ever calling `uses_async_pool_for_drop()` dynamically on hot paths (calling
`dispatch_probe(None)` at `internal_task_executor.rs:315-355` on every `pool_drain_decision` /
`drive_until_idle` / `run_one` / `CallingThreadRunner::run` would allocate and submit a live
probe task per call and would flip from `true` to `false` mid-shutdown or under a refusing
executor):

- Every `DispatcherPool` slot is classified at creation:
  - `internal_slot` (internal tasks only) is **excluded** (already tracked by
    `InternalTaskExecutor`).
  - Standard pool slots (`ForkJoin`, `ThreadPool`, `AffinityPool`, `Tokio`, `Pinned`, where
    `DispatcherPool::default_execution_context` at `dispatcher_pool.rs:94-99` is `None`) are
    background actor slots and require **zero probe**.
  - `ExecutionContextExecutor` slots (`default_execution_context == Some(_)`, from
    `BootstrapSetup::default_execution_context`) run `runs_drop_off_thread()` **once** (at
    pool installation or lazily on first check before shutdown) and cache the outcome in an
    `AtomicU8` (`Unknown | Inline | Async`). They count as background threads **only** when
    the cached state is `Async` (ruling out `InlineTaskExecutor` and preventing mid-shutdown
    or refusing-pool flips).
- `DispatcherPool` maintains a monotonic `AtomicBool` (`any_background_actor_attached`), set
  with `Ordering::Release` when any mailbox attaches via `PoolAttachment` to a standard
  background actor slot (or to a `BootstrapSetup` slot cached as `Async`). An unused custom
  pool in config with zero attached actors leaves it `false`; a fully pooled system attaches
  its guardians at startup, setting it immediately.
- `has_background_threads()` reads `any_background_actor_attached` with one `Ordering::Acquire`
  load (plus the cached `AtomicU8` when `default_execution_context` is `Some(_)`).

This single predicate governs **both** `PoolDrainInput` and `terminate_and_run`:

- **When `has_background_threads()` is `true`** (fully pooled async **and** hybrid systems):
  - `terminate_and_run` always uses **bounded** `EndWait::run_bounded(self.close_limit())`
    (Pekko's `close-actor-system-timeout`, `ActorSystem.scala:1137-1141`, 60s default) —
    never unbounded `EndWait::run`, so a hybrid system can never deadlock waiting on
    `WaitForWorkers`.
  - On a hybrid system, `ActorSystem::drop` (`end_on_drop.rs:70-73`) still takes
    `SystemRunner::Caller -> DriveHere { waits: true } -> run_bounded(limit)`: it drives the
    manual guardians, and while a pooled child still executes `receive()` (`work_waits == false`),
    `others_may_run` is `true` (`has_threads == true`), so it sleeps bounded by `limit` until
    the pooled child finishes and notifies its manual parent instead of prematurely invoking
    `force_release()`.
- **When `has_background_threads()` is `false`** (purely manual, `no_std`, Embassy, `wasm32`,
  `ChannelBoundary` without pooled actors, `BootstrapSetup` with `InlineTaskExecutor`):
  - `terminate_and_run` uses `EndWait::run`, returning immediately once no local work and no
    other context's drive remains. An unanswered termination hook on `InlineTaskExecutor` or a
    manual system never hangs for 60s.

#### Context-aware `active_drives` (preventing nested-drive self-deadlock)

On non-threaded systems (`!has_background_threads()`), another context may drive the same
system concurrently. A bare `usize` counter would self-deadlock if a `FunctionRef`,
`EventStream` subscriber, custom `MessageQueue`, or message `Drop` running inside an outer
`run_until_idle()` / `run_one()` / `step_while_waiting()` (outside any actor `CellFrame`, so
`inside_own_work == false`) calls `terminate_and_run()` or drops `ActorSystem`.

Therefore `ManualExecutor` tracks `active_drives: Vec<Option<usize>>` inside its existing list
lock — identical to `InternalTaskState::in_flight: Vec<Option<usize>>`
(`internal_task_executor.rs:54-74`):

- `drives_of_others` counts entries where `*entry != Some(current_context)` (returning `0` on
  single-context `no_std` hosts where `context_id()` is `None`).
- An unwind-safe `DriveGuard` pushes the caller's context ID on entry and removes one matching
  entry on drop, waking `EndSleepers` outside the lock when it leaves and sleepers are waiting.
- **Covered entry points**: `drive_until_idle` (`run_end_until_idle` / `run_until_idle`),
  `run_one` (`run_one_manual_ready`), `drain_manual_system_work`, `drive_at_most`,
  `run_system_work_until_started`, `WeakActorSystem::step_while_waiting`,
  `CallingThreadRunner::run` (`calling_thread/manual_executor.rs:219-227`), and
  `receive_directly_in_run`.
- **Overhead scoping**: `active_drives` updates are skipped completely when
  `has_background_threads()` is `true`, so `CallingThreadDispatcher` actors inside pooled
  systems pay **zero** lock overhead. On caller-driven (`!has_background_threads()`) systems,
  `CallingThreadRunner::run` takes the list lock twice per calling-thread dispatch (enter/exit).

#### `PoolDrainInput` and `PoolDrainDecision::decide` (single Aeneas extraction)

Because `tools/lean/targets/PoolDrain.json:20` extracts from
`crate::executor::pool_drain_decision::PoolDrainDecision::decide`, pass the four raw inputs
directly on `PoolDrainInput` (replacing `live_work: usize`) so Aeneas extracts the entire
decision in one target:

```rust
pub struct PoolDrainInput {
  pub work_waits: bool,
  pub inside_own_work: bool,
  pub end_is_over: bool,          // replaces live_work together with the 3 fields below
  pub forced_shares_out: usize,   // active ForcedEnd shares (§5.3)
  pub has_threads: bool,          // SharedTables::has_background_threads()
  pub drives_of_others: usize,    // count_other(&active_drives, current_context)
  // in_flight_workers, deferred_completions, end_held, end_left, end_due, completed_since_drive unchanged
}
```

Inside `PoolDrainDecision::decide`:

```rust
let others_may_run =
  input.forced_shares_out > 0
    || (!input.end_is_over && (input.has_threads || input.drives_of_others > 0));
```

Note why `forced_shares_out > 0` stands outside `!end_is_over`: even after `end_is_over()` is
`true` (for example, after `force_release()` or after `/` finished while an `orphaned_stopping`
actor still runs on a non-threaded or pooled system), any non-zero `forced_shares_out` means a
thread is actively inside a cell and will wake sleepers when its share drops to zero.
`inside_own_work` still precedes `others_may_run`, so a caller inside an actor never waits for
itself.

| Caller | Today | After |
| --- | --- | --- |
| `drop`, fully pooled async system | until the end and a count of zero, with the limit | until `end_is_over()` and `forced_shares_out == 0`, with the limit |
| `drop`, hybrid system (manual default + pooled/pinned child) | `DriveHere` with the count, with the limit | `DriveHere` (`run_bounded`), `has_threads == true` waits for pooled children up to the limit, then `settle` |
| `drop`, purely caller-driven / `InlineTaskExecutor` | until the end and a count of zero, with the limit | until `end_is_over()` and `forced_shares_out == 0`, with the limit |
| `terminate_and_run`, fully pooled async or hybrid system | until nothing is left, without a limit | `run_bounded`, until `end_is_over()` and `forced_shares_out == 0`, **with the limit of `close`** |
| `terminate_and_run`, purely caller-driven / `InlineTaskExecutor` | until nothing is left | unchanged (no 60s hang on unanswered hooks) |
| `terminate_and_run` inside an actor | does not wait | unchanged |

**Root-guardian failure (`!abandoned`) and `callbacks_rejected`.**

- In Pekko (`ActorRefProvider.scala:455-494`, `system_termination_contract.qnt:374`), a failure
  of `/` leaves the system open and `when_terminated` incomplete. In fraktor today,
  `release_abandoned_dead_end()` (`executor_value.rs:2263-2271`) is a no-op when
  `s.abandoned == false`, so `routes_closed` stays `false` and `end_is_over()`
  (`executor_value.rs:2091-2095`) stays `false`. Without the count, `terminate_and_run()` on a
  pooled system after `Kill` to `/` would hang for 60 seconds.
- **Fix**: `end_is_over()` returns `true` when any of:
  1. `self.termination.is_completed()`,
  2. `self.end_flags.callbacks_rejected()`, or
  3. `self.bubble_walker.has_failed() && (self.end_flags.routes_closed() || self.all_guardians_inactive())`
     (backed by a `SeqCst` flag `root_failed_settled` in `EndFlags`, set as soon as both
     `bubble_walker.has_failed()` and `all_guardians_inactive()` hold, waking sleepers even
     when `!abandoned`!).
  `ActorSystem::drop` still sets `s.abandoned = true` and runs `force_release()` via
  `release_abandoned_dead_end()` / `EndWait::settle`, so routes still close on drop.
- **When `callbacks_rejected` fires**: `callbacks_rejected` is set (`SeqCst`) before
  `cleanup_tables_and_boundary` runs (`executor_value.rs:2212`). On `ActorSystem::drop`,
  `wait_for_pooled_drop` returns `true` and `EndWait::settle` (`end_wait.rs:202-215`) calls
  `force_release()`. After `force_release()`, `EndWait::settle` waits for any remaining
  `forced_shares_out` (from still-running `orphaned_stopping` actors) to hit zero within the
  remaining `limit` budget (returning immediately if `limit` already elapsed or the host has
  no clock). `terminate_and_run` does not call `settle` and returns the incomplete future,
  matching Pekko (`ActorSystem.scala:1335-1342`, `Dispatcher.scala:103-118`).

**What the wait does not cover.** A thread that has run the last task still leaves the
mailbox and drops its reference to the system. This can happen after `drop` has returned. It
runs no `post_stop` and drops no actor value. Pekko is the same: `whenTerminated` completes
on a dispatcher thread, which unwinds afterward. Criterion 6 is read as every `post_stop`,
every actor value, every termination callback, and every forced/orphaned active cell
([decision 3](#8-decisions-for-the-owner)).

**Who wakes a sleeper, and memory ordering.** A caller registers its signal
(`SettleAttention::set_sleepers(true)` using `Ordering::SeqCst`) and then inspects every
condition in `look()`. Every state change read by `look()` must either:

- use `Ordering::SeqCst` on both write and read (all lock-free flags: `EndFlags`
  [`callbacks_rejected`, `routes_closed`, `root_failed_settled`], `ForcedEnd::shares`,
  `boundary_poll_owner`, and `SettleAttention::sleepers`), OR
- be followed by `fence(Ordering::SeqCst)` inside `EndSleepers::wake()` before loading
  `has_sleepers()` (`Ordering::SeqCst`) so that lock-protected writes (`inner`,
  `ManualExecutor::tasks`, `TerminationSlot`, `InternalTaskState`) cannot be reordered past
  `has_sleepers()` under the C++11/Rust memory model and Loom.

| What `look()` reads | Who wakes after the change (outside locks) |
| --- | --- |
| a task in the list | the push (today already) |
| internal tasks (`queued`, `in_flight`, `deferred`) | `InternalTaskExecutor` (today already) |
| `end_is_over()` (`termination`, `callbacks_rejected`, `routes_closed`, `root_failed_settled`) | completion (today already), **new**: `callbacks_rejected` store (`SeqCst`), `force_release` close, and `BubbleWalker` `DeathWatchNotification(/)` / guardian `finalize_actor_node` when `bubble_walker.has_failed() && all_guardians_inactive()` (even when `!abandoned`) |
| `drives_of_others` (`ManualExecutor::active_drives`) | **new**: `DriveGuard::drop` when leaving a drive and sleepers wait |
| `boundary_poll_owner` | **new**: `BoundaryPollGuard::drop` after `SeqCst` store of `0` |
| `driving_termination_callbacks` | **new**: **both** the normal exit of `drive_termination_callbacks` (`executor_value.rs:4216, 4231`, where `driver.armed` is cleared) **and** the unwind exit in `TerminationCallbackDriver::drop` (`6764-6774`) |
| `deferred_completion_contexts` | **new**: `DeferredCompletionContextGuard::drop` (`executor_value.rs:6777-6793`), which drops **after** `close_forcibly()` / `CompleteTerminationOnDrop` in `force_release()` (`2278`) and `execute_termination_callbacks_and_complete()` (`2231`) |
| `forced_shares_out` (`ForcedEnd`) | **new**: whoever brings `ForcedEnd` shares to zero (after `route_rest` and `drop(seat)`) |
| the next timer | the context that puts an earlier timer in (today already) |

Today `WakeWaiters` masks the new rows because it wakes at a reservation count of zero.
Without the count, each row owns its own wake and its own negative-control broken version in
the Quint model.

### 5.3 The forced release

A forced release closes a system that did not end in time. A thread may still be inside an
actor at that moment. `when_terminated` completes today only after that thread drops its cell,
pinned by `force_release_closes_routes_and_drops_active_cell_once_delivery_returns`
(`executor_value_test.rs:10164`). This must hold without a per-run count.

#### 1. Ownership of `ForcedEnd` (no `Weak` upgrade hazard, no cycles)

`ForcedEnd` lives in `kernel/executor/end/forced_end.rs` and owns:

- `shares: AtomicUsize` (all accesses `Ordering::SeqCst`),
- `closed: AtomicBool` (set `Ordering::SeqCst` when `cleanup_tables_and_boundary` starts),
- `pending: LockCell<Option<(TerminationFuture, Terminated)>>` (the armed forced completion),
- `sleepers: Arc<EndSleepers>`.

`ForcedEnd` holds **no** reference to `SharedTables`, `ManualExecutor`, or `Mailbox`, so no
reference cycle is possible. Each `Mailbox` stores `forced_end: Option<Arc<ForcedEnd>>`,
cloned once when the mailbox is created and never touched on normal open-mailbox runs. Because
`Mailbox` holds a strong `Arc<ForcedEnd>`, even after `ActorSystem` is dropped and
`ForceReleaseOnDrop::drop` (`executor_value.rs:6948`) calls `clear_self_keep_alive()`, the
last active cell holder still reliably decrements `shares`, completes a user-held
`TerminationFuture`, and wakes `EndSleepers`.

#### 2. Seven-state `CellSlot` machine (closing self-close, reuse, and unwind races)

`CellSlot<C>` (`kernel/dispatch/mailbox/cell_slot.rs`) encodes seven disjoint states in one
`AtomicPtr<C>`. The six non-null sentinel statics (`UNINSTALLED_MARK`, `BORROWED_MARK`,
`ZST_PRESENT_MARK`, `CLOSED_OUT`, `CLOSED_WITH_SHARE`, `CLOSED_DONE`) use distinct values
(`1u8..=6u8`) or `AtomicU8` statics (rather than identical `0u8` statics as at
`cell_slot.rs:34-40`) so LLVM constant-merging / ICF can never coalesce two sentinel
addresses under LTO or on 32-bit `thumbv7em`:

| State | Meaning |
| --- | --- |
| `UNINSTALLED_MARK` | Initial state of `Mailbox::cell` via `CellSlot::uninstalled()` before `Mailbox::install_cell` runs. (`lent` and `link` keep `CellSlot::new(None)` starting at `empty_ptr()` and keep calling `release()` directly.) |
| `Present(ptr)` (or `ZST_PRESENT_MARK`) | Cell is parked in the open slot. |
| `empty_ptr` (`null`) | Cell is out in a run (or empty open slot for `lent`/`link`). |
| `BORROWED_MARK` | Cell is briefly borrowed by `with_cell_mut`. |
| `CLOSED_OUT` | Mailbox self-closed (`Mailbox::close()`) while a run or borrower still holds the cell out (no `ForcedEnd` share attached yet). |
| `CLOSED_WITH_SHARE` | Slot closed while a run or borrower still holds the cell out, with exactly one `ForcedEnd` share allocated to that holder. |
| `CLOSED_DONE` | Terminal state: slot is permanently closed and no holder owns the cell. |

Transitions:

1. **`Mailbox::install_cell`** calls `self.cell.install(seat)` (CAS `UNINSTALLED_MARK -> raw`).
   If the slot was already closed (`CLOSED_DONE`), `install` returns `Some(seat)` and
   `install_cell` runs `route_rest` and drops `seat` without touching `ForcedEnd` shares.
2. **Self-close (`Mailbox::close()` -> `CellSlot::close()`)**:
   - `Present(ptr)` -> `CLOSED_DONE` (returns `Some(cell)`).
   - `UNINSTALLED_MARK` -> `CLOSED_DONE` (returns `None`).
   - `empty_ptr` | `BORROWED_MARK` -> `CLOSED_OUT` (returns `None`; holder still owns the cell).
   - `CLOSED_OUT` | `CLOSED_WITH_SHARE` | `CLOSED_DONE` -> **no-op** (never overwrites
     `CLOSED_WITH_SHARE`!).
3. **Forced / table close (`Mailbox::close_for_forced_end()` -> `CellSlot::close_with_share()`)**:
   - `close_tables_and_boundary` (and `close_left_behind_end`) first calls `self.status.become_closed()`
     to perform the one-time queue/system/team/link drain if it won `become_closed()`, and
     **unconditionally** calls `self.cell.close_with_share()` regardless of whether
     `become_closed()` returned `true` or `false` (so a self-stopping actor executing
     `queued_to_dead_letters`, `tell_watchers_we_died`, `unwatch_watched_actors`,
     `run_termination_callbacks`, or custom-queue `Drop` is still tracked!).
   - Before the CAS loop, the closer adds `+1` share to `ForcedEnd` (`Ordering::SeqCst`).
   - `Present(ptr)` -> `CLOSED_DONE`: roll back `-1` share, return `Some(cell)`.
   - `UNINSTALLED_MARK` -> `CLOSED_DONE`: roll back `-1` share, return `None`.
   - `CLOSED_DONE` | `CLOSED_WITH_SHARE`: roll back `-1` share, return `None`.
   - `empty_ptr` | `BORROWED_MARK` | `CLOSED_OUT` -> `CLOSED_WITH_SHARE`: **keep the `+1` share**!
4. **Cell return (`Mailbox::release_cell` and `ReturnBorrowed::drop` in `with_cell_mut`)**:
   - Fast path (open slot): CAS `empty_ptr -> raw` (or `BORROWED_MARK -> raw`). On `Ok`, done —
     zero `ForcedEnd` access on normal runs.
   - Slow path (slot is `CLOSED_OUT` or `CLOSED_WITH_SHARE`):
     - Arm an outer `Drop` guard `FinishClosedCellGuard { slot, forced_end }`.
     - Run `self.route_rest(&mut seat)` and `drop(seat)` **before** transitioning the slot out
       of `CLOSED_OUT` / `CLOSED_WITH_SHARE`.
     - Inside `FinishClosedCellGuard::drop` (runs even if `drop(seat)` panics!): atomically
       swap `slot` to `CLOSED_DONE` (`Ordering::SeqCst`). If the previous state was
       `CLOSED_WITH_SHARE`, call `forced_end.release_share()`.
   - Because `swap(CLOSED_DONE)` runs **after** `drop(seat)`, even if `close_with_share()`
     races with a self-closing actor inside `drop(seat)`, `close_with_share()` either upgrades
     `CLOSED_OUT -> CLOSED_WITH_SHARE` (waiting until `drop(seat)` completes) or observes
     `CLOSED_DONE` (after `drop(seat)` has already finished).
   - Every cell-return site (`RunGuard::drop` at `run.rs:366`, `ReturnBorrowed::drop` at
     `cell_slot.rs:195`, `receive_taken` at `executor_value.rs:2503, 2533`,
     `read_failed_directly` at `2580, 2586`, `take_suspended_cell` at `2482`, and
     `run_calling_thread_child_stops` at `3441`) routes through `Mailbox::release_cell` or
     `Mailbox::with_cell_in_slot`, so all inherit this exact unwind-safe drop-before-release
     ordering.
5. **Sentinel share**: `close_tables_and_boundary` starts with 1 sentinel share for itself
   (and arms `ForcedEnd::pending` on forced close) and releases its sentinel share last.
   Whoever brings `ForcedEnd::shares` to zero publishes `pending` (completing `when_terminated`
   outside every lock) and wakes `EndSleepers`.

#### 3. Closing every unfiled mailbox and late-orphan escape hatch

To ensure no mailbox escapes `close_tables_and_boundary` without adding a system-wide lock on
normal actor creation (`children.rs:22`, `spawn.rs:593`):

1. **Pre-`make_queue` and pool-router spawn tracking in the parent's `ChildrenHub`**:
   - Extend `ChildStats::Reserved` (`children/child_stats.rs:27-32`) so an unclaimed name
     reservation can hold an in-flight spawning handle (`Spawning(ActorRef)`), still invisible
     to `child()` / `children()` / `installed_children` and still unreserved on
     `ReservedName::drop`.
   - Under the parent's own `ChildrenHub` lock (zero system-wide lock!), record
     `Spawning(self_ref)` **before** `finish_new_ref` calls `mailbox.make_queue(&self_ref)`
     (`spawn.rs:435-445`, `actor_queue.rs:51-52`), **before** `queue_create` / `install_actor`
     (`spawn.rs:607-625`), and **before** `attach_pool_head` / `start_pool_routees_holding`
     (`routing.rs:688-735`, `attached_actor.rs:64-90`). If the parent's `ChildrenHub` is
     already `terminated` or `self.is_terminated()`, refuse immediately and close the mailbox
     before any custom queue factory or routee starts.
   - `ChildrenHub::clear_on_terminate()` (`children/hub.rs:442-458`, backed by
     `ChildrenState::clear_on_terminate` at `container.rs:407-420`) marks `terminated = true`
     and returns `(children, spawning, fn_refs, deferred)` separately while preserving the
     unclaimed name slot for `ReservedName::drop`. Separating `spawning` from installed
     `children` ensures `drain_trees` walks **both** `children` and `spawning` (closing every
     in-flight actor, spawning pool head, and routee attached to that head's `ChildrenHub`
     with `close_with_share()`), whereas normal actor teardown (`finalize_actor_node`,
     `abort_rejected_router_head`, `abort_unstarted_child`) tears down only installed
     `children` — avoiding calling `mark_left_parent()` or `stop()` on an unattached spawning
     actor whose `Mailbox::started` defaults to `true` (`mailbox.rs:265`), while `note_actor`
     cleanly rejects and aborts that spawning actor on `state.terminated == true`. Any routee
     trying to register under a drained pool head's `ChildrenHub` sees `terminated = true`
     and aborts before starting.
   - `install_unparented_test_actor` (`spawn.rs:633`) has no parent `ChildrenHub` and records
     itself under `inner` lock (checking `s.tables_closed`) before `make_queue` / start.
2. **Closing the `orphaned_stopping` / `close_left_behind_end` handoff race
   (`executor_value.rs:2873-2881`, `2979-3006`, `5121`)**:
   - Add `tables_closed: bool` and a cold-path `active_orphan_handoffs` registry in
     `ExecutorState` (under `inner` lock).
   - `OrphanHandoffGuard` brackets the narrow teardown window from `clear_on_terminate()` /
     `remove_child()` to `release_leftover_children` (and `leave_started_router_head` /
     `abort_rejected_router_head` / `abort_unstarted_child`). Normal actor spawn never touches
     it.
   - When `close_tables_and_boundary` acquires `inner` lock (while holding its sentinel
     `ForcedEnd` share), it atomically sets `s.tables_closed = true`, takes
     `s.orphaned_stopping`, and attaches 1 `ForcedEnd` share to each currently active
     `OrphanHandoffGuard` (released when that guard drops).
   - When `OrphanHandoffGuard::enter` observes `s.tables_closed == true` under `inner`
     (closing the window between `s.tables_closed = true` at `executor_value.rs:5120` and
     `drain_tree_for_stop_all` walking `parent`'s `ChildrenHub` at `5125`, e.g., an external
     `leave_started_router_head` thread at `routing.rs:733` that holds no
     `FinishClosedCellGuard`), it calls `forced_end.try_add_share_while_nonzero()` (CAS
     `shares > 0 -> shares + 1`, `Ordering::SeqCst`):
     - On `Ok`: `ForcedEnd::shares` stays `>= 1` until `OrphanHandoffGuard` finishes
       `close_left_behind_end` and drops (releasing that 1 share).
     - On `Err` (`shares == 0`): `close_tables_and_boundary` already released its sentinel
       share (which happens-after `drain_tree_for_stop_all` finished every `ChildrenHub` in
       the tree), so `head` and its routees were already closed.
   - Once `s.tables_closed == true`, `leave_started_router_head` and `release_leftover_children`
     refuse new inserts into `s.orphaned_stopping` and immediately invoke `close_left_behind_end`,
     which closes every actor via `Mailbox::close_for_forced_end()` (`ForcedEnd` shares) —
     **before** the guard (or the parent actor's own `FinishClosedCellGuard`) releases its
     share. Thus `ForcedEnd::shares` can never drop to zero while late routees or leftover
     children are still running.
3. **Calling-thread contention loop (`mailbox.rs:522`)**:
   - `dispatch_calling_thread` checks `mailbox.is_closed() || mailbox.forced_end_is_closed()`,
     reading `ForcedEnd::closed` (`Ordering::SeqCst`) on the slow contention loop so a spinning
     calling-thread sender exits immediately on forced release.

The simpler alternative is to complete `when_terminated` immediately without waiting for active
cells. The text approved in `2778-drop-of-a-system.yaml` does not promise the wait, but then
`when_terminated` could complete while an actor is still inside `receive()`, so this page
recommends keeping the wait via `CellSlot` + `ForcedEnd` ([decision 4](#8-decisions-for-the-owner)).

### 5.4 Platforms and module layout

| Target | Effect |
| --- | --- |
| `no_std`, `thumbv7em` | one atomic pair less for each run. `active_drives` is a `Vec<Option<usize>>` under the existing list lock (zero entries on a single-context host, skipped on pooled systems). No new crate dependency |
| Embassy | caller-driven (`has_background_threads() == false`). Keeps today's rule |
| `wasm32` | same. A host that cannot block still returns at once |
| A host with threads but without a clock | cannot keep a limit, so `run_bounded` returns immediately, as `drop` does today |

**Module placement and `syn-check` compliance (`package-cohesion`, `type-per-file`,
`module-wiring`, `hand-over-order`).** Both `kernel/dispatch/mailbox/` and `kernel/executor/`
are currently at the exact 20-leaf-module cap of `package-cohesion` (`tools/syn-check/cohesion.lock`
is empty). Adding leaf files directly to either directory while `reservation_tracker.rs` still
exists would fail `package-cohesion`.

Therefore the new end-coordination types live in a new directory submodule
`kernel/executor/end/` (so `kernel/executor/end.rs` is a branch module, not a leaf module):

- `kernel/executor/end.rs` (wires leaf children via `mod x; pub(crate) use x::X;` per `module-wiring`)
- `kernel/executor/end/forced_end.rs` (`ForcedEnd`, introduced in slice 2)
- `kernel/executor/end/end_sleepers.rs` (`EndSleepers`, introduced in slice 3)
- `kernel/executor/end/end_flags.rs` (`EndFlags`, introduced in slice 3)

`settle_attention.rs` stays in `kernel/executor/` (avoiding base-checker move churn, and
keeping `raise_end` / `is_end_raised` for `executor_value.rs:927, 943, 5089` and
`fatal_run_end_mbt_test.rs:276`). `kernel/executor/` stays at 20 leaf modules throughout,
`kernel/dispatch/mailbox/` stays at 20 in slices 1–3 and shrinks to 19 in slice 4 when
`reservation_tracker.rs` is deleted, and `kernel/dispatch/calling_thread/` shrinks by 2 when
`work_share.rs` and `counted_task.rs` are deleted. `EndSleepers` takes its lock from the port's
`LockFactory`, no crate adds a dependency, and no `kernel` module refers to an adaptor.

**Clearing `syn checker at the base` on `hand_over_order.rs`.**
`tools/syn-check/src/rules/hand_over_order.rs:28-31` hardcodes `reservation_tracker.rs`
(`release`, `live`) and fails if either the file or either function is deleted. Because CI's
required `syn checker at the base` job (`.github/workflows/ci.yml:630-650`,
`scripts/syn_check_at_base.sh:32`) runs the **base commit's** `syn-check` against the PR
workspace, deleting `reservation_tracker.rs` and editing `hand_over_order.rs` in the same PR
will unconditionally fail CI.

Slice sequencing eliminates this blocker cleanly:

- **Slice 2**: adds `kernel/executor/end/forced_end.rs` to `GUARDED` in `hand_over_order.rs`
  (plus `tools/syn-check/tests/hand_over_order.rs`, `notes/hand-over-order.md`, `README.md`).
  `reservation_tracker.rs` remains untouched.
- **Slice 3**: adds `end_flags.rs`, `end_sleepers.rs`, and `SettleAttention::{set_sleepers, has_sleepers}`
  (upgrading `set_sleepers` to `Ordering::SeqCst`) to `GUARDED`, and **removes
  `reservation_tracker.rs` from `GUARDED`** (updating `tests/hand_over_order.rs`,
  `notes/hand-over-order.md`, and `README.md`) while `reservation_tracker.rs` still exists
  intact on disk. Both the base checker and Slice 3's checker pass.
- **Slice 4** (rebased on Slice 3 on `main`): deletes `reservation_tracker.rs`,
  `reservation_tracker_test.rs`, `work_share.rs`, and `counted_task.rs`, and removes
  `mailbox/reservation_tracker.rs` from `WATCHED` in `tools/kernel-loom-tests/src/wake_up.rs:36`
  and `end_waits.rs:39`. Because Slice 3 on `main` already removed `reservation_tracker.rs`
  from `GUARDED`, `syn checker at the base` passes cleanly.

## 6. What can follow

These two parts are not needed to close #2480. Each one is a pull request of its own.

### 6.1 The tickets of the list

A mailbox on a pool no longer passes through the list. The tickets of the list remain for
envelopes of the boundary. The second part of slice B of #2446 removes those envelopes.
It is **not on `main`**, and no pull request was open for it on 2026-12-31. Once it is
merged, these have no user left: `SlotRunner::run_ticket`, `Queued::Ticket`, `Handed`,
`ParkUnlessTaken`, `park_ticket`, `hand_parked_tickets_over`, `has_parked_tickets`, and the
`parked` tables of `DispatcherPool`.

Nothing in slices 1 to 4 depends on that branch. Until it is merged, an envelope in the
list is a waiting task, and an envelope that a context has taken belongs to its drive. An
envelope whose recipient is busy belongs to the context that runs the recipient.

### 6.2 The waiting-run word

`WaitingRunWord` notes in the mailbox that a task for it is out. It makes sure that the
place in the count is given back once. Without the count it guards nothing for a pooled
run, and a task could do what Pekko's `run` does: end if the mailbox is closed. The trap
of the second refusal would go as well. There, the task must be dropped before
`set_as_idle`, or it would take the run of the next sender.

One reader is left, and so this is a candidate and not a part of the plan.
`has_queued_run_for` asks the word whether a run of a mailbox on the calling thread is on
its way (`mailbox.rs:548`). A sender that spins there needs another answer first. The
bit `IN_TABLE` also needs a look at every place that builds a mailbox. If the word goes,
`WaitingRun.lean`, the domain type, and its part of the models go in the same pull
request.

## 7. Slices

Readers go before the writer, so `main` works after each slice. No slice needs a shim.
The points are estimates accounting for code, Quint `0.2.0` migrations/separations, Lean,
and Loom verification.

| # | Pull request | Points | `main` after it |
| --- | --- | --- | --- |
| 1 | The actor value goes before the parent hears of the stop (`clear_for_termination`, `CellFrame` + `failure_catcher`, sibling cleanup, new `0.2.0` spec, optional `pekko-differences` + `CAUTION`) | 5 | the count is still there and is no longer needed for the values |
| 2 | Forced release on `CellSlot` + `ForcedEnd` + spawning/orphan-handoff coverage (`kernel/executor/end/forced_end.rs`, 7-state `CellSlot`, `ChildStats::Reserved(Spawning)`, `OrphanHandoffGuard`, new `0.2.0` spec, 4 Loom models) | 8 | the count no longer completes `when_terminated` and no longer refuses runs (uses 4, 5, 6) |
| 3 | Waits without the count (`has_background_threads`, context-aware `active_drives`, `EndSleepers`/`EndFlags`, all wake fixes, root-failure `end_is_over`, `PoolDrain` Lean + coverage, `pool_drain_idle` separation + `0.2.0` migration, `hand_over_order.rs` prep, rewrite `issue-2480-end-waits-for-work.{md,ja.md}`) | 13 | nobody reads the count (uses 1, 2, 3, 7); `hand_over_order.rs` no longer guards `reservation_tracker.rs` |
| 4 | Delete `ReservationTracker`, `WorkShare`, `CountedTask`, `2480-count-of-live-work.yaml`; migrate 3 `dispatcher_direct_run*` specs to `0.2.0` + update `direct_run_rules` + `direct_run_mbt_test.rs`; update `2778-drop-of-a-system.yaml`; benchmark | 8 | `2480-count-of-live-work.yaml` is deleted |
| later | The tickets of the list ([6.1](#61-the-tickets-of-the-list)) | 8 | after #2446 |
| later | The waiting-run word ([6.2](#62-the-waiting-run-word)) | 5 | after slice 4 |

Slice 4 also updates `2778-drop-of-a-system.yaml`. That entry stays because the owner
approved the drop of a system as it is, but it currently cites #2480 and lists live-work
waiting as open work. Slice 4 compares send latency before and after on an idle actor and
under multi-actor contention, and reports the numbers.

### 7.1 Verification of each slice

| Slice | Quint, lockfiles, and replay (`mode: "quint-connect"`) | Lean | loom | Tests on the real path |
| --- | --- | --- | --- | --- |
| 1 | Add focused new `0.2.0` spec `crates/actor/kernel/specs/impl/actor_value_drop_impl.qnt` paired with its interface contract (leaving 1,727-line legacy `actor_termination_impl.qnt` untouched). If Decision 1A is approved, add `docs/pekko-differences/` entry + bidirectional `CAUTION` note in the interface `.qnt` spec. Broken versions: `valueGoesAfterTheParent`, `cleanupDropsTwice`, `unwindTellsTheParentFirst`, `panicOfTheValueStopsTheEnd`, `abortedHeadFreesNameBeforeDrop`, `unnotedHeadFreesNameBeforeDrop`, `parentIsToldBeforeTheNameIsFree`, `unwindingAbortKeepsTheName` | none (no pure decision logic) | none | watcher sees the value gone at `Terminated` on both std pools; panicking destructor on catching and catcherless hosts, and of a recorded child failure on a catching host; destructor calling `terminate_and_run` / dropping `ActorSystem` inside `CellFrame`; `post_stop` panic on catcherless host; `abort_rejected_router_head` drops `Props` before name reuse, when the executor refuses the head or a routee, or the resizer fails; restart after a hook that unwound without a catcher; new child binds old child's port |
| 2 | Add dedicated new `0.2.0` spec `crates/actor/kernel/specs/impl/cell_slot_force_release_impl.qnt` paired with `system_termination_contract.qnt`. Broken versions: `closerAddsAfterTheExchange`, `ownStopGivesBack`, `emptySlotCountsAsOut`, `borrowerKeepsItsShare`, `selfCloseOverwritesClosedWithShare`, `shareReleasedBeforeCellDrop`, `unfiledActorEscapesForcedClose`, `orphanHandoffAfterTablesClosed` | none | forced close vs `release_cell`, vs `with_cell_mut` (`ReturnBorrowed`), vs `install_cell`, and vs self-`close()` (`CLOSED_OUT` -> `CLOSED_WITH_SHARE`) | active-cell forced release test stays green; concurrent actor/pool-router creation during forced close; custom queue factory publishing `self_ref` before `note_actor`; late `orphaned_stopping` handoff racing between `s.tables_closed = true` and `drain_tree_for_stop_all`; `TerminationFuture` completion after `ActorSystem::drop` clears `self_keep_alive` |
| 3 | Separate `pool_drain_idle_impl.qnt` (`spec-separation.lock:137`) and migrate both `pool_drain_idle_impl.qnt` (`spec-version-legacy.lock:205`) and `system_end_waits_impl.qnt` (`spec-version-legacy.lock:220`) to `0.2.0`; update `system_end_waits_rules` (`system_termination_contract.qnt:1027-1057`), `hookWaitsAndReturnsTest` (`system_end_waits_impl.qnt:400-409`), and `system_end_waits_mbt_test.rs`. Broken versions: one per new wake-table row including `deferredCompletionContextGuardIsSilent`, `normalCallbackDriverExitIsSilent`, and `rootFailureWhileNotAbandonedHangs`, plus `quietPoolCountsAsOver` and `actorOutsideTheTreeIsForgotten` | `PoolDrain` (`tools/lean/targets/PoolDrain.json`) extracted from `PoolDrainDecision::decide` with `end_is_over`, `forced_shares_out`, `has_threads`, `drives_of_others` on `PoolDrainInput`; update `PoolDrain/Spec.lean`, `PoolDrain/Proofs.lean`, `public-api-coverage.tsv`, `public-api-evidence.json` | `end_waits`: register (`SeqCst`), look, lock-free & locked change + `SeqCst` fence, wake (including `DeferredCompletionContextGuard`, normal `drive_termination_callbacks` exit, `callbacks_rejected`, root failure) | `system_end_wait_test.rs` on both std pools; unanswered hook with short limit; hybrid system (manual default + pooled/pinned child) on both `drop` and `terminate_and_run`; `BootstrapSetup` with `InlineTaskExecutor`; `Kill` to `/` with `terminate_and_run` (returns promptly, no 60s hang); nested drive calling `terminate_and_run`; two contexts driving one system; parentless routee still running when `/` ends; `callbacks_rejected` with active orphan |
| 4 | Update `direct_run_rules` (`system_termination_contract.qnt:992-1024`, dropping `sharesOk`); remove `shares` / `sharesBalanced` from `dispatcher_direct_run_impl.qnt` and sibling induction files `dispatcher_direct_run_refusal_impl.qnt` and `dispatcher_direct_run_turn_impl.qnt`; migrate all three out of `spec-version-legacy.lock:179-181` to `0.2.0`; update `direct_run_mbt_test.rs` | none (no theorem names the count) | `wake_up`, `linked_mailbox`, `close_during_hand_over` without the count; update `WATCHED` in `wake_up.rs:36` and `end_waits.rs:39`; add missing model for sender meeting end-of-run while `link` is out of its slot | condition 1 gate stays at 3 clones and 3 operations; send latency benchmark before vs after |

Rules for all slices:

- All specs follow `crates/actor/kernel/specs/{interface,boundary,impl}/` layout, and every
  new or modified spec conforms to `spec-version: 0.2.0` (`xtask qnt-spec-lint`).
- Each broken version fails for its own specific divergence; replays run against the real
  pooled kernel via `"mode": "quint-connect"`.
- `WaitingRunWord` theorems stay unchanged in slices 1 to 4 (the word itself changes only in
  [section 6.2](#62-the-waiting-run-word)).
- `condition_one_clones_impl.qnt` and `condition_one_clones_sections.json` do not change.
- `settle_attention.rs` stays in `hand_over_order.rs` (`raise_end` / `is_end_raised` remain
  in use at `executor_value.rs:927, 943, 5089` and `fatal_run_end_mbt_test.rs:276`).
- Slice 3's first commit audits all **240 `terminate_and_run` call sites across 55 files**
  under `crates/actor/` (including `guardian_failure_test.rs`, `system_termination_test.rs`,
  `dispatcher_pool_test.rs`, `guardian_mailbox_acceptance_test.rs`,
  `system_end_waits_mbt_test.rs`, and `default_executor_context_mbt_test.rs`) to identify
  every test on a pooled or hybrid system that leaves termination open (unanswered hook or
  stalled `CoordinatedShutdown` phase).
- When Slice 3 rewrites `docs/design/issue-2480-end-waits-for-work.md`, it also adds its
  Japanese counterpart `docs/design/issue-2480-end-waits-for-work.ja.md` with cross-links.

## 8. Decisions for the owner

All five decisions below were approved by the owner on 2026-12-31 (`#2480`):

1. **When does the actor value drop? — Option A approved (2026-12-31, #2480).**
   - **A, approved:** immediately after `post_stop` and before closing the mailbox or
     notifying the parent (`ActorCell::clear_for_termination()`, inside `CellFrame` and under
     `failure_catcher`). `Terminated` and `ActorSystem::drop` then guarantee deterministic
     RAII release before returning, matching Pekko's user-teardown and caught-error phase
     (`FaultHandling.scala:254-257`). Trades the `Temporary` entry `2480-count-of-live-work.yaml`
     for a well-scoped `Environment` entry in `docs/pekko-differences/` plus a matching
     `CAUTION` note in the interface `.qnt` spec.
   - **B:** at Pekko's `clearFieldsForTermination()` position (after notifying parent and
     watchers, `FaultHandling.scala:274`). **Not free of Pekko differences**: in Pekko line 274
     runs zero user code (only nulling references for JVM GC), whereas in Rust it runs user
     `Drop` after `Terminated` and after `ActorSystem::drop` return (breaking RAII scope-exit
     guarantees) and outside line 254's `catch -> publish(Error)` block. Tests checking a
     value after shutdown must synchronize explicitly.
2. **`terminate_and_run` on a pooled or hybrid system — Option A approved (2026-12-31, #2480).** It has no counterpart in Pekko.
   - **A, approved (with the unified `has_background_threads()` predicate and
     root-guardian failure `end_is_over()` fix):** waits like Pekko's `close`, bounded by
     `close-actor-system-timeout` (60s default). Purely manual and `BootstrapSetup`
     `InlineTaskExecutor` systems keep immediate return on idle, and root-guardian failure
     returns promptly once guardians are inactive. Only pooled/hybrid tests with unanswered
     hooks or stalled `CoordinatedShutdown` phases need short timeouts (audited across the
     240 call sites in 55 files).
   - **B (alternative):** restrict `terminate_and_run` to non-threaded systems, and
     have pooled/hybrid systems use `close()` / `when_terminated()`. Gives cleaner Pekko
     parity and avoids redefining `terminate_and_run` for hooks and `CoordinatedShutdown`, at
     the cost of migrating the pooled subset of the 240 call sites across 55 test files.
   - **C (rejected):** keep the quiet-pool return rule by keeping `ReservationTracker`. #2480
     and `2480-count-of-live-work.yaml` remain open.
3. **What "waits for every run" means — approved (2026-12-31, #2480).** Every `post_stop`,
   every actor value, every termination callback, and every forced/orphaned active cell (via
   `CellSlot` + `ForcedEnd`), excluding post-idle worker unwind and final `Arc` drop on a
   leaving thread (matching Pekko, where `whenTerminated` completes on a dispatcher thread
   that unwinds afterward).
4. **Forced release waiting for running actors — approved (2026-12-31, #2480).** Keep waiting
   for active cells via the 7-state `CellSlot` + `ForcedEnd` + pre-`make_queue`/orphan-handoff
   tracking ([section 5.3](#53-the-forced-release)), preserving
   `force_release_closes_routes_and_drops_active_cell_once_delivery_returns`. The simpler
   alternative completes `when_terminated` immediately while an actor may still execute
   `receive()`.
5. **Hybrid systems (manual default dispatcher + pooled/pinned child dispatcher) and
   `BootstrapSetup` `InlineTaskExecutor` — approved (2026-12-31, #2480).** Classify via the
   single unified predicate `has_background_threads()` ([section 5.2](#52-who-waits-for-what))
   — treating hybrid systems as threaded (`run_bounded(limit)` for both `drop` and
   `terminate_and_run`, preventing both premature `force_release` on live pooled children and
   unbounded `WaitForWorkers` deadlock) while treating `BootstrapSetup` `InlineTaskExecutor`
   and `ChannelBoundary` without pooled actors as non-threaded (zero 60s hang).

## 9. Ways that were looked at and dropped

| Way | Why not |
| --- | --- |
| A count for each dispatcher or thread, summed up at the end | faster, but still a count of runs. The difference from Pekko stays |
| Counting only while somebody waits | misses the runs that began before |
| Pekko's `inhabitants` as the signal that all is quiet | an actor leaves its dispatcher before it tells its parent (`FaultHandling.scala:261-264`). Between the two, the number is zero and the end still moves |
| Walking the tree to see whether an actor runs | a run can send work to an actor that the walk has passed |
| Using `is_fully_pooled()` or `manual.pool().is_some()` directly as `has_threads` | `is_fully_pooled()` breaks hybrid systems (premature `force_release` on drop); `manual.pool().is_some()` misclassifies `BootstrapSetup` `InlineTaskExecutor` and `ChannelBoundary` (`internal_slot` only) |
| A bare `usize` `active_drives` counter | self-deadlocks when a `FunctionRef`, `EventStream` subscriber, custom queue, or message `Drop` inside an outer drive calls `terminate_and_run()` or drops `ActorSystem` |
| System-wide `inner` lock on every actor spawn for forced-close tracking | breaks the per-parent `ChildrenHub` lock boundary (`children.rs:22`, `spawn.rs:593`); storing `Spawning(ActorRef)` inside `ChildStats::Reserved` solves it under the parent's own lock |
| A cloned handle as a backup for a refusal | the refusal returns the task, so the clone buys nothing |
| Linking mailboxes into the queues of an executor | [section 2.2](#22-no-mailbox-is-a-node-of-a-queue) |

## 10. Risks

| Risk | Where it is caught |
| --- | --- |
| A wake is missing or uses weaker than `SeqCst`, and a caller sleeps until its limit | broken versions of slice 3, `hand-over-order` in `syn-check`, `end_waits` Loom model, and tests counting timeout sleeps |
| A forced release completes too early (before `drop(seat)` or while an unfiled routee/orphan runs) or hangs forever | 8 broken versions of slice 2, 4 `CellSlot` Loom models, and forced-close race tests |
| A pooled/hybrid test relied on quiet-pool return from `terminate_and_run` and now waits 60 seconds | full audit of the 240 call sites across 55 files in slice 3's first commit |
| User code in a destructor calls `tell`, `stop`, `terminate_and_run`, or drops `ActorSystem` | runs inside `CellFrame`, under `failure_catcher`, and outside every lock; covered by dedicated slice 1 tests |
| `syn checker at the base` rejects deleting `reservation_tracker.rs` | `hand_over_order.rs` drops `reservation_tracker.rs` in slice 3 while the file still exists; slice 4 deletes the file only after slice 3 lands on `main` |
| A given execution context runs tasks only on the caller (`InlineTaskExecutor`) or refuses probes mid-shutdown | cached one-time `runs_drop_off_thread()` (`AtomicU8`: `Unknown \| Inline \| Async`) classifies `InlineTaskExecutor` as `has_background_threads() == false` without hot-path probe spam or refusing-pool flips |

## Related pages

- [Direct hand-over, the design of #105](issue-105-direct-hand-over.md)
- [How a caller waits for the end of a system](issue-2480-end-waits-for-work.md), which slice 3 rewrites (and pairs with a Japanese counterpart)
- [The multithreaded executor](issue-234-multithread-executor.md)
- [Guardians as actors](issue-2446-guardians-as-actors.md)

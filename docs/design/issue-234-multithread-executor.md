# Design: #234 Running One ActorSystem Across Multiple Threads (Prerequisite for Dispatcher Porting)

English | [日本語](./issue-234-multithread-executor.ja.md)

This is the design for [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234). The parent is [Issue #179](https://github.com/fraktor-io/fraktor-rs/issues/179) (bringing `unported` entries in the ledger to 0). The upstream reference is Apache Pekko v2.0.0 (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`).

Status: design proposal. The independent design review has been completed (2026-11-26, pinned `e702bbe`, verdict: changes requested; 2 high, 8 medium, 8 low). The re-review (pinned `7ecb3f5`) resulted in approval (excluding D2) with 7 low findings. The disposition of findings and the sections changed as a result are in §11. Re-review 2 (pinned `29908ed`) requested changes (minor documentation-only edits). D1 is decided (owner, 2026-11-26). D2 is approved (owner, 2026-11-26, owner-approved), and the ownership model decision document was also revised in this PR. C1–C4, which make it possible to build `tokio` and `embassy` adaptors, were decided by the owner (2026-11-26; §3.2, §3.7, and Stage 0 in §6). The findings from re-review 3 (pinned `0415893`) and the owner's M1 and M2 decisions are in §11.5. The guideline prioritizing Pekko semantics over speed (owner, 2026-11-26) was also added as a decision in this PR, and §7.5 was aligned with it. Stage 1 implementation will be done in a separate issue and PR after this PR is merged. No implementation is done in this issue; implementation is split into separate issues per stage in §6.

This PR includes 5 files.

| File | Contents |
|:---|:---|
| `docs/design/issue-234-multithread-executor.md` | This document |
| `crates/actor/bundle/specs/mailbox_scheduling.qnt` | The Quint specification in §5. The CI `quint` job runs typecheck, test, and run |
| `docs/guides/porting-rules.md` | Ownership model decision document. Following D2 approval, appended a "Revision (2026-11-26)" section. Condition 5 was changed so speed does not block progress |
| `docs/guides/porting-rules.md` | New decision: prioritize Pekko semantics over speed (owner, 2026-11-26) |
| `docs/guides/porting-and-design.md` | Crate structure decision. Added a section recording that the `no_std` requirement for the `fraktor-actor` kernel is settled (basis for Stage 0) |

## 1. Purpose and Scope

### 1.1 Purpose

Enable actors within a single `ActorSystem` to run concurrently across multiple threads, and reach a state where the following Specs can be ported:

- #179 ordering table items 38–46: `SystemMessageListSpec`, `DispatcherShutdownSpec`, `ControlAwareDispatcherSpec`,
  `PriorityDispatcherSpec`, `StablePriorityDispatcherSpec`, `MailboxConfigSpec`, `ExecutionContextSpec`,
  `BalancingDispatcherSpec`, `DispatcherActorsSpec`, `PinnedActorSpec`, `DispatcherActorSpec`, `ActorModelSpec`
  (including `DispatcherModelSpec` and `BalancingDispatcherModelSpec` in the same file), `DispatchersSpec`,
  and `CallingThreadDispatcherModelSpec`
- `ConsistencySpec` from [Issue #235](https://github.com/fraktor-io/fraktor-rs/issues/235)

### 1.2 Minimum Requirements

Derived backwards from the features actually used by the Specs above. The mapping table in §8 provides the case-by-case basis.

| Requirement | Specs That Use It |
|:---|:---|
| Per-actor mailbox and status (`idle`, `scheduled`, `running`, `suspended`, `closed`) | All |
| Multi-threaded executor (fixed thread count, fork-join-equivalent parallelism sizing) | `ConsistencySpec`, `DispatcherActorsSpec`, `ActorModelSpec`, and others |
| `throughput` and `throughput` deadline | `DispatcherActorSpec`, `ConsistencySpec` (`throughput = 1`) |
| Pinned (1 thread dedicated to 1 actor) | `PinnedActorSpec`, `ActorModelSpec` (boss), `DispatchersSpec` |
| Balancing (shared queue divided among multiple actors) | `BalancingDispatcherSpec`, `BalancingDispatcherModelSpec` |
| CallingThread (processes directly on the sender's thread) | `CallingThreadDispatcherModelSpec` |
| Mailbox types: unbounded, bounded (capacity and push timeout), priority, stable priority, control-aware | `Priority` / `StablePriority` / `ControlAware` Specs, `MailboxConfigSpec` |
| Dispatcher registry (lookup by id, aliases, default dispatcher), configured in code | `DispatchersSpec`, `withDispatcher` in other Specs |
| Dispatcher observer hooks (counts for `register`, `unregister`, `suspend`, `resume`, `dispatch`, `shutdown`) | `ActorModelSpec` and the 3 classes extending it |
| External `suspend` / `resume` (internal API) | `ActorModelSpec` "not process messages for a suspended actor" |
| Automatic shutdown of dispatchers with no remaining inhabitants, and restart on reuse | `ActorModelSpec` "dynamically handle its own life cycle" |
| Using a dispatcher as an execution target for closures (equivalent to `Future { … }(dispatcher)`) | `ActorModelSpec`, part of `ExecutionContextSpec` |
| All dispatcher threads terminate on system shutdown | `DispatcherShutdownSpec` |
| Testkit waiting: test thread waits for arrivals without driving the system itself | All multi-threaded Specs |

### 1.3 Deferred Items

- Loading from configuration files (HOCON). Dispatcher and mailbox configuration is constructed and passed in code
  (same policy as G0b approved decision E). Four cases in `DispatchersSpec` such as "get config for dispatcher" wait
  until the configuration layer is built (§8)
- Deployment configuration and routers (4 deployment cases in `DispatchersSpec`; router work from item 47 onward in #179)
- Work stealing. For fork-join equivalence, only the parallelism sizing formula (`parallelism-min`, `factor`, `max`) is ported;
  the executor starts with N threads competing for a single shared queue (§3.5). Work stealing waits until measurements show it is needed.
  [#118](issue-118-std-fork-join.md) has since given the default and internal dispatchers an executor with a queue per worker
- Virtual threads (JVM feature; §8)
  (`affinity-pool-executor` was implemented in [#2695](https://github.com/fraktor-io/fraktor-rs/issues/2695);
  managed blocking thread compensation for `fork-join-executor` was implemented via `blocking` in
  [#2715](https://github.com/fraktor-io/fraktor-rs/issues/2715))
- Thread `interrupt` (JVM feature with no Rust equivalent; §8)
- Remote and cluster dispatchers

## 2. Problems in the Current Shape

### 2.1 What Is `!Send`

In prototype 1 (§10 item 1), running `cargo check` with `assert_send` and `assert_sync` produced 9 `E0277` errors. The cause is 3 types.

| Type | Location | What Is `!Send` |
|:---|:---|:---|
| `ActorSystem` | `ActorSystem` in `kernel/actor_system/actor_system_value.rs` | `executor: Rc<RefCell<Executor>>`, plus 2 fields inside `event_stream` |
| `WeakActorSystem` | `WeakActorSystem` in `kernel/actor_system/weak_actor_system.rs` | `executor: rc::Weak<RefCell<Executor>>` |
| `EventStream` | `EventStream` in `kernel/event/event_stream.rs` | `setup: Rc<RefCell<StreamSetup>>` and the `WeakActorSystem` inside it |

Even after removing the outer `Rc`, `Executor` itself is not `Send` (prototype 2). Four internal places are responsible.

| Internal Field | Location |
|:---|:---|
| `Box<dyn Actor>` (`Actor` lacks `Send`) | `trait Actor` in `kernel/actor/actor_trait.rs`, `ActorCell::behavior` in `executor/actor_cell.rs` |
| `become` frame `Box<dyn FnMut(&mut ActorContext, Message)>` | `type Frame` in `kernel/actor/behavior_stack.rs`, `change_behavior` / `push_behavior` in `actor_context.rs` |
| Termination callback `Box<dyn Fn(&ActorRef)>` | `type TerminationCallback` and `Executor::on_termination` in `executor/executor_value.rs` |
| FSM state and transition functions (`Box<dyn FnMut …>`) | `type StateFunction` and `type TransitionHandler` in `kernel/actor/fsm.rs` |

`ActorRef`, `Props`, `Message`, and `Envelope` are already `Send + Sync` (`ActorRef` passes in prototype 1).

### 2.2 Problems Deeper Than `!Send`

Making types `Send` alone does not let actors run concurrently. The current executor assumes a single thread in 3 ways:

1. **A single shard has only one local queue** (`executor/shard_queue.rs`). There is no per-actor mailbox.
   On every delivery, `Executor::deliver` scans `self.cells.iter().position(…)` from the start to find the recipient
   (linear in the number of actors)
2. **Actor context borrows the entire executor via `&mut`** (`ActorContext { executor: &'a mut Executor }` in
   `actor_context.rs`). Operations such as spawning a child, watching, and stopping mutate the executor tables in place.
   A child's `pre_start` runs synchronously inside the parent's `receive` (nested frames, `enter_frame` / `finish_boundary`)
3. **Inter-actor operations proceed via direct function calls rather than messages**. Supervision decisions, `Terminated`
   notifications, and waiting for child termination imitate Pekko's ordering using `pending_*` tables and frame depth

In Pekko, these 3 aspects work differently. Each actor has its own mailbox. Inter-actor operations are system messages
(`Create`, `Suspend`, `Resume`, `Recreate`, `Terminate`, `Supervise`, `Watch`, `Unwatch`, `Failed`, `DeathWatchNotification`)
processed by the thread running the target actor. Supporting multiple threads requires moving toward this shape.

### 2.3 Scope of Replacing `Rc` and `RefCell`

| Replace (Stage 1) | Replacement |
|:---|:---|
| `ActorSystem.executor`, `WeakActorSystem.executor` | `Arc<spin::Mutex<Executor>>` and `sync::Weak`. `spin` is already a dependency |
| `EventStream.setup` | `Arc<spin::Mutex<StreamSetup>>` |
| `ActorEventBus.subscriptions` (`ActorEventBus` in `kernel/event/actor_event_bus.rs`, touched from termination callbacks) | Split into the subscription table and the set of watched subscribers. The bus owns the subscription table without a lock, and shares only the set, the pending-removal list, and a flag via `Arc<spin::Mutex<…>>` (§2.4). #2454 replaced this shape |
| The 4 internal places above | `Actor: Send`, `+ Send` on frame and FSM functions, `S: Send, D: Send` on `Fsm<S, D>`, `+ Send` on termination callbacks |
| Unit tests `actor_system_value_test.rs` (3 places) and `actor_event_bus_test.rs` (2 places) | Change `borrow` to `lock` |

Because Stage 1 runs after Stage 0, `Arc` in this table is `kernel::sync::Arc` (C3 in §3.2) and `spin` uses the `portable_atomic`
feature (C1). The whole-executor lock (`spin::Mutex<Executor>`) is temporary and needed to turn reentrancy into a panic via
`try_lock`; it disappears in Stages 3–4, so it is not placed behind the C2 lock port.

| Do Not Replace | Reason |
|:---|:---|
| `thread_local!` `RefCell<Vec<Step>>` in `adaptor/ask_driver.rs` | Per-thread registry that by design never crosses threads |
| `thread_local!` `Cell` in `adaptor/random_id_generator.rs` | Same as above |
| `Rc<RefCell<Option<Instant>>>` (`within` deadline) in testkit `TestKitBase`, `TestKit`, `FraktorSpec` | Used only by the test thread. Even in `ActorModelSpec`, only `ActorRef` is passed to other threads |
| `Box<dyn Fn>` in `kernel/event/scanning_event_bus.rs` | User-owned value not held by the system |

### 2.4 Where `Arc` Increases in Stage 1

Stage 1 replaces `Rc` with `Arc` in only the following 4 places. All of them are handles for sharing control-plane values
(the system itself, event stream setup, and bus subscription state). None enter cells, mailboxes, `ActorRef`, or the delivery
path. In ownership-model terms, these changes sit on the "thread boundary" side.

| Location | Current | Stage 1 | Count | When Reference Counts Move |
|:---|:---|:---|:---|:---|
| `ActorSystem.executor` (field in `actor_system_value.rs` and `ActorSystem::with_setup`) | `Rc<RefCell<Executor>>` | `Arc<spin::Mutex<Executor>>` | 1 per system | Only on creation and drop. `ActorSystem` methods do not change the refcount (1 CAS for `try_lock`) |
| `WeakActorSystem.executor` (field in `weak_actor_system.rs`) | `rc::Weak` | `sync::Weak` | 1 per `downgrade`. Current callers: `ActorSystem::with_setup` (for event stream), `ActorSystem::downgrade`, `attach_wait_driver` in `adaptor/ask_driver.rs`, testkit `TestKit::with_settings`, `TestProbe::with_settings_and_name`, `TestLatch::ready` | 1 atomic increment/decrement pair on `upgrade` per method call. Only 2 paths run per message: when testkit drives the system via `WeakActorSystem::run_one`, and ask waiting registered via `attach_wait_driver` (`AskFuture::try_await_result` → `drive_until` → `step_system` → `WeakActorSystem::run_one`, a public adaptor API whose only current caller is testkit `FraktorSpec::new`). Production execution loops hold a strong reference so they do not hit this path (re-review 2 (b)). §7.5 S3 exercises the same function and measures its speed there |
| `EventStream.setup` (field in `event_stream.rs` and `EventStream::new`) | `Rc<RefCell<StreamSetup>>` | `Arc<spin::Mutex<StreamSetup>>` | 1 per system; +1 per `EventStream` clone | On clone and when reading/writing setup (subscribe, starting logger and unsubscriber). Not touched on the `publish` path |
| `ActorEventBus.subscriptions` (field in `actor_event_bus.rs` and `ActorEventBus::new`) | `Rc<RefCell<Subscriptions>>` and `rc::Weak` | The bus owns the subscription table without a lock. The watched subscriber set, pending-removal list, and an `AtomicBool` flag are shared with termination callbacks via `Arc<spin::Mutex<…>>` (the flag sits outside the Mutex) and `sync::Weak` | 1 per bus; 1 `Weak` inside the termination callback | On subscribe, unsubscribe, and termination notification. `publish` performs a single `Acquire` load of the flag, with no lock and no refcount change (paragraph below). #2454 replaced this shape |

**Reshaping `ActorEventBus` (re-review 2 (a))**: Currently `ActorEventBus::publish` borrows the subscription table on every
event via `self.subscriptions.borrow().subscribers_of(&classifier)`. Wrapping it directly in `Arc<spin::Mutex<_>>` would take
a lock on every event and could not be called control-plane. In Stage 1, `ActorEventBus` is reshaped to remove locking from
the `publish` path. The bus owns the subscription table (classifier-to-subscriber pairs) directly without a lock (`publish`
takes `&mut self` and the bus has a single owner). Only the watched subscriber set, the pending-removal list, and an
`AtomicBool` flag are shared with termination callbacks via `Arc<spin::Mutex<…>>`. On termination, the callback removes the
subscriber from the set, emits the debug event at the same point as today if removed, pushes onto the pending-removal list,
and sets the flag. `publish`, `subscribe`, and `unsubscribe` first read the flag with `Acquire` and acquire the lock to drain
the list only when the flag is set. Normal `publish` does a single load and takes no lock.
Although cleanup timing shifts, observable behavior does not change. Terminated subscribers are removed from the table before
the next `publish` resolves recipients, so they still receive nothing. An `unsubscribe` immediately after termination also
drains first and still returns `false` (`tests/g0f_review_f_terminated_subscription.rs`). Because the debug event is emitted
inside the termination callback at the same point as today, "unsubscribe subscriber when it terminates" in
`tests/event_bus_spec.rs` (which waits for the debug event before using the bus) also continues to pass. Deferring both
cleanup and the debug event until the next operation, as originally suggested in review, would break that test, so sharing
only the watched set was chosen instead.

**How the bus shares its subscriptions now (#2454)**: The Stage 1 shape took its lock with `try_lock` and panicked when it was
held (D5). That rule was for the stages in which one thread drives the system. Since Stage 5 a subscriber stops on a pool thread,
so the termination callback can meet a thread that uses the bus. One of the two then panicked. Either a call of the bus failed, or
the subscriber that had stopped stayed in the table. The bus now works as Pekko's `ManagedActorClassification` does
(`event/EventBus.scala:277-383`, v2.0.0). The subscriptions are one immutable `Mappings` behind one pointer. The bus and the
callback each compute the next state from the one they saw, and put it in its place. Whoever finds that the other was first starts
again from the new state. A lock guards only the pointer, and a thread that finds it held waits. `subscribe` swaps twice: it adds
the subscription, logs it, and then watches the subscriber, as Pekko's unsubscriber does
(`event/ActorClassificationUnsubscriber.scala:44-50`). A subscriber that is watched already keeps its watch, and the second swap
is left out (`actor/dungeon/DeathWatch.scala:36-49`). So the end of a subscriber that was not watched before is logged after its
registration. `unsubscribe` removes the subscription, logs that, and then ends the watch in a swap of its own
(`event/ActorClassificationUnsubscriber.scala:55-61`). When a subscriber stops, its watch ends and the end is logged. Then it
leaves the table step by step: one swap takes it out as a classifier, and one more takes out each of its subscriptions, as in
Pekko (`event/EventBus.scala:332-364`). `publish` still costs a single `Acquire` load: it compares the address of the state that
the bus saw last with that of the current one, and takes the lock only when a subscriber has stopped since. In return `subscribe`,
`unsubscribe`, and a termination copy the parts of the table that they change.
`crates/actor/kernel/specs/impl/actor_event_bus_swap_impl.qnt` models the steps of the two threads.

This change also introduces `Arc` more broadly into the system and touches the ownership model decision. Stage 1
implementation therefore waited together with D2 (owner correction, 2026-11-26). In the decision document revision following
D2 approval, these 4 sites were recorded as control-plane sharing. Stage 1 implementation will proceed after this PR merges.

## 3. Types and API Shape

### 3.1 Migration Policy: Keep One Executor and Replace Its Internals in Stages

We will not build a second executor alongside the existing `Executor`. Supervision, DeathWatch, stash, `become`, FSM, and
event stream semantics live in the current `executor_value.rs` (1,787 lines) and the 1,148 existing tests (`7ecb3f5`, 101 test
binaries) that verify them. Keeping two executors side by side splits semantics across two places and leaves the new side
unverified by existing tests for a long period.

Instead, we replace the internals of the current executor across the stages in §6. Passing all existing tests on the same
executor is a completion condition for every stage. The current deterministic driving mode (where the test thread drives the
system via `run_one`) remains as the manually driven dispatcher (`MessageDispatcher` + `ManualExecutor`), and is the default
dispatcher for systems created with `ActorSystem::new(name, boundary)`. Multi-threaded dispatchers are used in systems created
with registered dispatchers; in those systems, the default dispatcher can also be multi-threaded (`DispatcherActorsSpec` does
not use `withDispatcher` and runs slow and fast actors concurrently on the default dispatcher).

This policy was decided as D1 (owner, 2026-11-26) with 2 conditions (§9.1): first, before designing Stage 3, compile a list of
existing tests that rely on execution order and how to update them; second, shape Stage 2 types to accommodate both Balancing
and `std` locks.

### 3.2 Split Between `kernel` (`no_std`) and `adaptor` (`std`)

Adaptors may include `tokio` and `embassy` in addition to a `std` thread pool (owner, 2026-11-26, owner-approved). The kernel
therefore assumes neither `std` nor CAS (compare-and-set) instructions. Currently the crate lacks `#![no_std]` and the kernel
cannot build under `no_std` (it relies implicitly on `std` prelude `String`, `Vec`, `Box`, `format!`, and uses 64-bit atomics).
Stage 0 (§6) fixes this. After Stage 0, CI runs `cargo check` on the kernel for `thumbv7em` (Cortex-M4, which has 32-bit CAS).
`thumbv6m` (Cortex-M0, RP2040, which lacks CAS) will be added to CI after Stage 0b ([Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243)).
In the Stage 0 prototype (re-review 3), 39 errors remained on `thumbv6m` even with the C3 alias because `portable_atomic_util::Arc`
cannot use unsized coercion (`Arc<T>` to `Arc<dyn Trait>`) on stable Rust and public trait `EventSink::into_any(self: Arc<Self>)`
cannot take a non-`std` `Arc` receiver (owner M2, 2026-11-26).

Atomics, `Arc`, and locks used by the kernel follow 3 rules (decided by owner, 2026-11-26).

| ID | Rule | Details |
|:---|:---|:---|
| C1 | Route atomics through `portable-atomic` | The API matches `core`, compiling down to `core` instructions on targets that support atomics of that width. On `thumbv7em` in Stage 0, reentering the spinlock used for 64-bit updates from an interrupt could deadlock (§3.7, [Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263)). On targets without 64-bit atomics, `ActorRef` IDs (`NEXT_ID`), anonymous child names (`NEXT_SPAWN`), and `DoubleLinkedList` IDs (`NEXT_LIST`) are allocated inside a critical section provided by the execution environment (interrupt masking and restoration on single-core targets is described in §3.7). Targets with 64-bit atomics use `portable-atomic` for these 3 counters as well. `MailboxStatus` uses `portable-atomic`; on targets without CAS, `critical-section` backs it with an implementation provided by the adaptor (`embassy` or HAL). Each file imports `portable_atomic` directly and does not re-export it from `kernel::sync` (post-Stage-0 fix, §11.9). The switch's `AtomicBool` stays on `core` in Stage 0 and is replaced for non-CAS targets in Stage 0b ([Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243)) |
| C2 | Route locks through a kernel-owned port | Uses a closed-interval callback shape, with two optional calls for a lock that can be taken and released apart ("Lock port" below, #2379). Matches `embassy-sync` locks (`CriticalSectionRawMutex`, `ThreadModeRawMutex`) and can also be implemented with `std::sync::Mutex`, `parking_lot`, or `spin`. Because `embassy-sync` locks allow same-thread reentrancy, implementations built on them add a reentrancy-rejection flag (`RawLock` in §11.10). System-wide tables also use this port (re-review L6's "keep on `spin`" was withdrawn) |
| C3 | Use the kernel alias `kernel::sync::Arc` for `Arc` | `alloc::sync::Arc` when `cfg(target_has_atomic = "ptr")`, otherwise `portable_atomic_util::Arc`. Because selection uses a target `cfg`, it does not violate the rule forbidding `feature = "std"` in the kernel (`syn-check` `cfg-std-forbid`). References to "Arc" in the ownership model decision document include this alias. Non-CAS targets (`thumbv6m`, RP2040) are in scope, though making them build happens in Stage 0b (#243) and includes how `Arc<dyn …>` is constructed and changes to public APIs using `self: Arc<Self>` |

| Location | Type (Tentative Name) | Details |
|:---|:---|:---|
| kernel `sync.rs` | `Arc`, `Weak` (aliases only; atomic types are not re-exported) | C3. Each file imports atomic types directly from `portable_atomic` (C1; not re-exported from `kernel::sync` due to `syn-check` `module-wiring`, post-Stage-0 fix, §11.9). `sync.rs` is declared with private `mod sync;` in `kernel.rs` |
| kernel `sync/raw_lock.rs` | `trait RawLock: Send + Sync` (port) | `fn lock(&self, f: &mut dyn FnMut())`. Executes a single closed critical section. Object-safe (`dyn`), so type parameters do not leak into public APIs |
| kernel `sync/lock_cell.rs` | `LockCell<T>` | Holds `Box<dyn RawLock>` and the inner value, exposing only `with(&self, f: impl FnOnce(&mut T) -> R) -> R`. Uses `UnsafeCell` internally, confining `unsafe` inside this type |
| kernel `sync/lock_factory.rs` | `trait LockFactory: Send + Sync` (port) | Creates `RawLock` instances. Passed by the adaptor when creating the system. The kernel default factory uses `spin` (with the `portable_atomic` feature) |
| kernel `dispatch/mailbox_status.rs` | `MailboxStatus` | Single `portable_atomic::AtomicU32`. Bit 0 is `closed`, bit 1 is `scheduled`, bit 2 and above hold the `suspend` count (same layout as Pekko `Mailbox.scala:47-55`). `set_as_idle`, `suspend`, `resume`, and `become_closed` use CAS loops. When §3.8 techniques 2 and 5 land in Stage 2, scheduling becomes a single `fetch_or`, bit 2 becomes the "has system messages" flag, and the `suspend` count shifts to bit 3 and above |
| kernel `dispatch/message_queue.rs` | `trait MessageQueue: Send + Sync` | `enqueue(Envelope)`, `dequeue`, `has_messages`, `number_of_messages`, `drain`. **Does not track closed state** ("Closing gate" below), except for a queue that closes on its drain, as `UnboundedQueue` does since #95 ([design](./issue-95-lock-free-default-queue.md)). Technique 3 in §3.8 allows adaptors to swap the queue implementation |
| kernel `dispatch/…` | `UnboundedQueue`, `BoundedQueue` (non-blocking), `PriorityQueue` (with/without stability), `ControlAwareQueue` | Default kernel queues. Protect `VecDeque<Envelope>` with `LockCell`, except for `UnboundedQueue`, whose senders take no lock since #95 |
| kernel `dispatch/message_queue_factory.rs` | `trait MessageQueueFactory: Send + Sync` (port) | Held by dispatcher config to create a queue per mailbox. `std` and `tokio` can supply lock-free queues; `embassy` can supply fixed-capacity queues (§3.7, §3.8 technique 3) |
| kernel `dispatch/system_message.rs` | `enum SystemMessage` | `Create`, `Suspend`, `Resume`, `Recreate`, `Terminate`, `Supervise`, `Watch`, `Unwatch`, `Failed`, `DeathWatchNotification`, `ChildTerminated` |
| kernel `dispatch/mailbox.rs` | `Mailbox` | Status, closing gate, normal queue (`Arc<dyn MessageQueue>`, shared across a team for Balancing), system message queue, `ActorCell` slot (`LockCell<Option<ActorCell>>`), back-reference to dispatcher (`Weak` or id per §3.4 condition 2). One per actor |
| kernel `dispatch/mailbox_run.rs` | `MailboxRun` (unit of work handed from kernel to adaptor) | `run(self) -> RunOutcome`. In one run, processes system messages, processes up to `throughput` normal messages, and returns whether work remains (§3.8 technique 1). `RunOutcome::Again` is returned when the run won the re-check reservation (so the `scheduled` bit is already set). The adaptor must not touch the bit and must simply re-submit the work via `execute` (do not re-acquire the reservation, or its own bit blocks it and work is lost; Devin finding, PR #236). On `Idle`, do nothing. `Idle` may be returned only after `set_as_idle` followed by a re-check reservation that loses (either another sender already scheduled it or there is no work); if the re-check wins, return `Again`. Violating this order causes the same lost-wakeup bug as `LostWakeup`. Mapped to spec `finishIdle` and `finishRegister` in Stage 2 (re-review 3 L2). If `execute` returns `Rejected` when re-submitting `Again`, handle it like any other reservation per §3.5 (retry once, then clear the bit and report error; re-review 5 L3; the hook to clear the bit lands in Stage 5 together with I15) |
| kernel `dispatch/message_dispatcher.rs` | `MessageDispatcher` | `id`, `throughput`, deadline, inhabitant count, observer hook, `register_for_execution` (shape of Pekko `Dispatcher.scala:146`), Balancing team |
| kernel `dispatch/task_executor.rs` | `trait TaskExecutor: Send + Sync` (port) | `execute(Task) -> Result<(), Rejected>`, `shutdown`. `Task` is either `MailboxRun` or `Box<dyn FnOnce() + Send>`. This is the second boundary between kernel and adaptor ("please run this mailbox"). Rejection handling is in §3.5 |
| kernel `dispatch/manual_executor.rs` | `ManualExecutor` | Pushes ready mailboxes into a `VecDeque`; `run_one` pops and runs one. Successor to the current deterministic driving mode |
| kernel `dispatch/dispatchers.rs` | `Dispatchers`, `DispatcherConfig` | Table mapping id to dispatcher, aliases, default id. Configured in code |
| kernel `dispatch/dispatcher_observer.rs` | `trait DispatcherObserver: Send + Sync` | Default no-op hooks: `registered`, `unregistered`, `suspended`, `resumed`, `dispatched`, `shut_down` |
| kernel (existing) | `Clock` | Measures throughput deadline. Reuses the existing port as-is |
| kernel (new port) | `trait Scheduler: Send + Sync` | One-shot delayed execution (`schedule_once(delay, task) -> Cancellable`). Used for dispatcher shutdown grace period (T9–T11). Upstream is `prerequisites.scheduler.scheduleOnce`. Adaptors implement it with a timer thread (`std`), `tokio::time::sleep`, or `embassy_time::Timer`; testkit can implement it with the existing `ManualScheduler` |
| kernel `dispatch/wake_signal.rs` | `trait WakeSignal: Send + Sync` (port) | `notify`, `wait(max)`. Signaled when work is enqueued on the manual executor or a message arrives at a test actor. Because it blocks while waiting, it is **for `std` and testkit only**; `tokio` and `embassy` adaptors do not use it. Used from Stage 3 (§3.6) |
| adaptor `thread_pool_executor.rs` | `ThreadPoolExecutor` | Up to N threads, which start with the tasks and end while they are idle ([#2399](https://github.com/fraktor-io/fraktor-rs/issues/2399)). One queue, a `Mutex`, and a `Condvar`. Thread names are `<system-name>-<dispatcher-id>-<number>`. Counts join completion of live threads (T8, §8 `DispatcherShutdownSpec`) |
| adaptor | `ForkJoinConfig::scaled_pool_size(min, factor, max)` | Clamps `ceil(cores * factor)` into `[min, max]` (same formula as `ThreadPoolConfig.scaledPoolSize`, used by `ConsistencySpec`) |
| adaptor | `PinnedExecutor` | 1 thread. Rejects registration of any actor other than its owner (Pekko `PinnedDispatcher.scala` `register`) |
| adaptor | `BlockingBoundedQueue` | Bounded queue that waits up to push timeout when full (requires `Condvar`, hence `std`) |
| adaptor | `CondvarSignal` | `std` implementation of `WakeSignal` |
| adaptor | `std` lock factory | `std` implementation of `LockFactory`. Parks waiting threads (`std::sync::Mutex` or `parking_lot`; choice settled in Stage 2) |
| testkit | `CallingThreadDispatcher` | Processes directly on the sender's thread. Per-thread reentrancy queue uses `thread_local!`, so it lives in `std` testkit (as in Pekko testkit) |

**Closing gate (design review M4)**: `Mailbox`, not the queue, owns closed state. Sending checks whether the mailbox is closed
and enqueues inside the gate lock. Closing marks it closed inside the same lock. This achieves I6 (checking closed state and
enqueuing are not split). Post-close behavior depends on whether the queue is private or shared:

| Queue | Action on Close |
|:---|:---|
| Private (non-Balancing) | Drain remaining normal messages to dead letters |
| Shared Balancing queue | Do not drain; remaining team members process them (upstream `BalancingDispatcher.scala:75-89` `SharingMailbox.cleanUp`). Messages arriving later for the stopped member are also enqueued to the shared queue (`:106-109`) |
| System message queue (either) | Drain remaining messages to dead letters. Messages arriving after close are routed to dead letters (§4.1 I12) |

For a private queue, the gate and queue may share the same lock (1 lock acquisition per send).

When a bounded queue is full and waits up to the push timeout (`BlockingBoundedQueue`), it releases the gate lock while waiting.
Holding the gate while waiting would block closing; if gate and queue share one lock, dequeuing would also stall and deadlock.
When space opens up and the sender wakes, it re-checks closed state inside the gate before enqueuing; if closed, it sends to
dead letters (I6). If the wait times out, it sends to dead letters as today. This lands in Stage 5 (Devin finding, PR #236).
When replacing the queue with a lock-free queue under §3.8 technique 3, the gate design also changes; that design is decided
in Stage 5 and verified in Quint by confirming the `LateEnqueue` negative control fails before implementation.

**Lock port (C2)**: `ConsistencySpec` intentionally uses more threads than CPU cores (`scaledPoolSize(1, 1.5, 2000)`). The
default dispatcher also has `parallelism-min = 8` (`reference.conf:478`). When threads outnumber cores, a lock holder can be
preempted by the OS while waiters spin indefinitely. `spin` locks are unfair, starving dequeuers under many senders. On a
single-core embedded target, if a thread holds a lock when an interrupt fires and an interrupt executor (`embassy`
`InterruptExecutor`) tries to acquire the same lock, it spins forever. Therefore, the adaptor chooses the lock.

| Adaptor | Lock Factory |
|:---|:---|
| `std` thread pool | `std::sync::Mutex` or `parking_lot` (parks while waiting) |
| `tokio` | Same as `std`. I16 below guarantees locks are never held across `.await` |
| `embassy` | `CriticalSectionRawMutex` when touched from interrupts, `ThreadModeRawMutex` when touched only in thread mode. Both allow same-thread reentrancy, so wrap with a reentrancy-rejection flag to implement `RawLock` (§11.10) |
| Kernel default (`ActorSystem::new` manual dispatcher) | `spin` (with `portable_atomic` feature). Single-threaded, so uncontended |

`RawLock` implementations must release the lock even if the closure unwinds via panic (re-review 3 L4). Implementations using
`std::sync::Mutex` ignore poisoning and extract the inner value, matching `ChannelBoundary`'s
`unwrap_or_else(|poisoned| poisoned.into_inner())`. Because closures only move values (per the `Drop` rule below), unwinding
cannot leave the inner value half-updated.

A closed section goes through `dyn`, so everything a closure captures and returns passes through memory on every acquisition.
`RawLock` therefore also has `try_acquire` and `release` (#2379). When a lock writes them, `LockCell::with` takes a free lock with
`try_acquire`, runs the closure in the caller's frame, and releases from a guard, also on unwind. A held lock is waited for in
`lock`, as before. Both calls have defaults: `try_acquire` takes nothing, and `release` panics, because there is nothing to
release. A lock that can only run closed sections, such as one on `critical_section::with`, keeps them. `lock` may put its
caller to sleep, so the kernel calls it only for a lock that was found held, and `try_acquire` says why it took nothing. After
`Held` the kernel waits in `lock` at once. After `SectionsOnly`, the answer of the default, it asks `try_lock` first, as it did
for every lock before the two calls existed. A take of such a lock costs a little more than it did then, by the call of
`try_acquire`. What a lock that masks interrupts must keep when it writes the two calls is in the documentation of `RawLock`. The
kernel's side is specified in `crates/actor/kernel/specs/impl/lock_take_release_impl.qnt`.

**Never run user code while holding a lock (§4.1 I16)**: Closures passed to `LockCell::with` touch nothing except the
`&mut T` they receive. They never call `receive`, lifecycle hooks such as `pre_start`, function ref handlers, or `tell`.
`LockCell` is `pub(crate)`, its closure type is restricted to `FnOnce(&mut T) -> R`, and it provides no way to pass
`ActorContext` or `ActorRef`.

`Drop` is also user code (re-review 3 M3). Dropping a value inside `with` runs the user type's `Drop` under the lock, for
example when queue `drain` or `clear` drops an `Envelope` whose `Message` holds the last reference, or when shutdown sets
`Option<ActorCell>` to `None` and drops `Box<dyn Actor>`. If `Drop` calls `tell`, it reenters the same lock (spinning forever
under `spin`, deadlocking under `std::sync::Mutex`). Inside `with`, only move values out and drop them after leaving `with`
(e.g., `let drained = cell.with(|q| core::mem::take(q)); drop(drained);`).

`ActorCell` follows this rule as well. At the start of a run, `Option::take` extracts the cell inside `with` and runs `receive`
outside the lock. When done, it puts the cell back inside `with`. If `take` finds `None`, another thread is executing the same
actor, so it panics as an I1 violation (replacing the earlier `try_lock` check). This acquires the lock twice per run rather
than per message. The current executor already removes and restores the cell from its table on every delivery
(`Executor::deliver`).

Two additional rules govern taking and restoring the cell (re-review 3 M3):

- **Restore the cell before `set_as_idle`.** In the reverse order, another thread can win scheduling immediately after the bit
  is cleared and observe `None`, triggering a false I1 panic when nothing is broken. Visibility between consecutive runs (I10)
  is also linked by the lock release on restore and lock acquisition on the next take (steps 4 and 5 of the run order in §3.5)
- **Restore the cell even when `receive` unwinds on panic.** Wrap the take in a drop guard so `Drop` restores the cell on
  unwind. `ActorSystem::new` without a catcher still lets panics propagate today; unwinding without restoring the cell would
  make the next run observe `None` and panic with a false I1 violation. When the guard restores the cell, it follows the `Drop`
  rule above and only puts the cell back inside the lock
- CallingThread (Stage 7b) detects same-thread reentrancy before taking the cell via a thread-local "in-progress" marker and
  defers it. (Revised in #259: reentrancy is deferred by the mailbox's `scheduled` bit held by the active run, so no separate
  marker is needed; §11.15.) Detecting it after taking the cell would make it indistinguishable from an I1 panic

**Lock ordering**:

| Order | Lock | Allowed Hold Duration |
|:---|:---|:---|
| 1 | `ActorCell` slot | Only while taking and restoring; never during `receive` |
| 2 | System-wide shared tables (function refs, termination callbacks, dispatcher registry, etc.) | Only during reads and writes |
| 3 | Mailbox closing gate and queue | Only during enqueue/dequeue |
| 4 | Event bus watched subscriber set (§2.4) | Only during reads and writes |

- Never hold more than one of locks 1–4 at the same time. There is one exception among the tables of row 2: a section of the
  table of all actors may take the lock of the tree of names (`ActorTree`), so that an actor appears in both at once. No
  section of the tree takes another lock.
- Balancing (re-review L7): each member has its own gate while the normal queue is shared across the team, splitting the locks
  into two. Sending enqueues into the shared queue without checking the gate (upstream `BalancingDispatcher.scala:106-109`
  enqueues even for stopped members). The gate protects only that member's closed flag and, until #2439, its system
  message queue. Thus Balancing never holds the gate lock and shared queue lock simultaneously.
- Release locks before sending. The current `EventStreamBus::publish_through` (`event_stream_bus.rs`, cloning recipients from
  `state.lock().recipients_of(class)` before sending) already follows this pattern. Shared tables added in Stage 4 follow it too.
- Waiting (parking worker threads, bounded push wait, testkit wait) is always performed by the adaptor (`Condvar` in `std`,
  `.await` in `tokio` and `embassy`).

### 3.3 `Send` and `Sync` Boundaries

| Category | Types |
|:---|:---|
| `Send + Sync` | `ActorSystem`, `WeakActorSystem`, `EventStream` (from Stage 1). `ActorRef`, `Props`, `Message` (already). `Mailbox`, `MessageDispatcher`, `Dispatchers`, system-wide shared tables |
| `Send` only | `Box<dyn Actor>`, `ActorCell`, `become` frames, `Envelope`. Touched by at most one thread at a time |
| Not `Send` | `ActorContext<'a>` (borrowed only for one run), testkit deadline `Rc` |
| Remains `!Send` | `ActorEventBus`. Even after changing its subscription table to `Arc` in Stage 1, it holds `classify: Box<dyn Fn(&E) -> ActorRef>`, so it stays `!Send`. The system does not hold it, so this is harmless (design review L8) |

`Actor: Send` narrows the public API: actors holding `Rc` or `RefCell` can no longer be created. In prototype 3, only 5 places
across 2 unit test files failed to compile in the repository, all fixed by changing `borrow` to `lock`; all other existing
tests passed unchanged (§10 item 3). Pekko actors likewise do not pin themselves to a specific thread.

### 3.4 `ActorRef` and `Mailbox` (D2: Approved, Owner 2026-11-26)

From Stage 3, the proposal replaces `ActorRef`'s `boundary: Arc<dyn ShardBoundary>` with a value representing the target:

```rust
// Proposal. Final name decided in Stage 3.
enum Endpoint {
  Mailbox(Arc<Mailbox>),             // cell actor
  Boundary(Arc<dyn ShardBoundary>),  // function ref, no-op, other systems
}
```

For `Mailbox`, `tell` calls `enqueue` inside the gate and then `register_for_execution`. Equality and hashing continue to
depend only on id and generation. The linear scan to locate the recipient (§2.2 item 1) is eliminated.

**This modifies the accepted ownership model. The owner approved it (2026-11-26, owner-approved).** The owner's statement was
"So it becomes a thread model similar to Pekko. Approved." The decision document
(`docs/guides/porting-rules.md`) was updated in this PR (appended "Revision (2026-11-26)" section). The
prior decision stated:

- "Do not place `Arc` / `Rc` … on the hot path (cell / mailbox / ref / delivery)" ("Stated as a Principle" section)
- `Arc` on sending ends crossing thread boundaries is allowed, but "confined to the 'boundary' and does not enter the
  intra-shard hot path" ("Where `Arc` / `Rc` Still Remain" section)
- The porting rules summary ("Ownership Model (accepted)" in `docs/guides/porting-rules.md`) also states "`ActorRef` is an
  id + generation value" and "parent-child, DeathWatch, and subscriptions live in … ownership tables / registries." If they
  conflict, the decision document takes precedence

`Arc` is permitted only for the mailbox container (`Arc<Mailbox>`), with a budget of one `Arc` per actor. This applies to the
mailboxes of all cell actors (including the manual dispatcher, as required to support multi-threaded execution).

In this shape, each actor has an `Arc<Mailbox>` containing its `ActorCell`, and `ActorRef` points to it, placing `Arc` on the
mailbox, ref, and delivery path. This resembles "Implementation 1: Full Arc" measured in the ownership model spike, which was
7–15x slower single-threaded ("Spike Results" section of the same document). The revision therefore restricts `Arc` to the
mailbox container only and attaches the following conditions, matching the revision section of the decision document:

| Condition | Details | Verification |
|:---|:---|:---|
| 1 | 1. Do not clone the mailbox `Arc` per message handled; clone it at most once per scheduling transition (`idle` to `scheduled`). Keep sender handle cloning into `Envelope` within the current `ActorRef` clone count. 2. Atomic operations per message must not exceed the current baseline (4 `Arc` clones across recipient and sender handles). Verify this count in a Stage 3 clone-counting test. | Stage 3 completion criterion: count `Arc` clones over N sends/receives using a `cfg(test)` counter. Current `tell` clones 4 `Arc`s across recipient handle (`path` and `boundary`) and sender handle (`path` and `boundary`). Stage 3 does 2 for sender handle (`path` and `mailbox`) plus 1 for scheduling, totaling 3 (re-review 2 M2 count; wording decided by owner, 2026-11-26) |
| 2 | Back-references from `Mailbox` to dispatcher, system, and dead letters use `Weak` or id; no strong reference cycles. **Exception (owner, 2026-12-26, #101)**: from its first hand-over to a pool until it closes, a mailbox keeps its executor and its system strongly in an `ExecutorLink` ([#105](issue-105-direct-hand-over.md#who-holds-whom)). The close ends that cycle | Inspected in Stage 3 design types; `a_closed_mailbox_keeps_neither_its_executor_nor_its_system` |
| 3 | On close (I6), always drain private queues to dead letters to break cycles through `Envelope` sender (`ActorRef` → `Arc<Mailbox>`). Current `Executor::stop_all` doc gives the same reason for boundaries | Stage 3 completion criterion |
| 4 | Verify in tests that the mailbox is freed after termination (`Arc::strong_count` or failed `Weak::upgrade`) | Stage 3 completion criterion |
| 5 | Measure and report single-threaded speed; do not block work on speed (`docs/guides/porting-rules.md`) | Measurement and reporting protocol in §7.5; reported in Stages 1, 3, 4, and 5 |

The rejected alternative (B) kept `ActorRef` as id + generation and looked up a concurrent table (id → mailbox) on every
delivery. While it avoided changing the decision document, it required a table lock and lookup on every `tell` as well as a
table generation check to detect stopped actors.

### 3.5 Dispatcher Types and Scheduling

| Type | Structure | Upstream |
|:---|:---|:---|
| Dispatcher (default) | `MessageDispatcher` and `ThreadPoolExecutor`. `throughput` (default 5) and deadline (default 0ms, i.e., none; `reference.conf:622-625`). Processes up to `throughput` messages per run and yields without taking the next message if the deadline has passed | `Dispatcher.scala`, `processMailbox` in `Mailbox.scala:277` |
| Fork-join equivalent | Same executor above with thread count chosen by `scaled_pool_size`. No work stealing (§1.3); superseded by [#118](issue-118-std-fork-join.md) | `ForkJoinExecutorConfigurator.scala` |
| Pinned | One dispatcher per actor. `throughput = u32::MAX`, no deadline, 1 thread | `PinnedDispatcher.scala` |
| Balancing | All team members share one `MessageQueue`. `dispatch` enqueues into the shared queue, tries to schedule the target mailbox, and if that fails schedules another team member (`teamWork`) | `BalancingDispatcher.scala:106-125` |
| CallingThread | Processes directly on the sender's thread. If that thread is already processing that actor, runs after the current call finishes. Delivery lands before Stage 6 in #259 (§11.15) | testkit `CallingThreadDispatcher.scala` |
| Manual (fraktor-specific) | `ManualExecutor`. Test thread drives via `run_one` / `run_until_idle`. Default for `ActorSystem::new` | None (successor to current G0b driving mode) |

One run (Pekko `Mailbox.run`, `Mailbox.scala:262`) proceeds in this order:

1. Take the cell (§3.2; panic as an I1 violation if absent; wrap in a drop guard that restores on unwind)
2. If not closed, process all system messages
3. Dequeue one normal message and pass it to `receive`, then process all system messages again.
   If not suspended and both `throughput` and deadline remain, repeat step 3
4. Restore the cell (before `set_as_idle`; re-review 3 M3)
5. Clear the `scheduled` bit (`set_as_idle`)
6. Re-check reservation. Messages arriving between steps 5 and 6 are caught here (§5 `LostWakeup`). Return `RunOutcome::Again`
   if the re-check wins, or `RunOutcome::Idle` if it loses (§3.2 `MailboxRun`)

The deadline is checked via `Clock` on each iteration of step 3. Even if the deadline has passed, a message already dequeued
is processed to completion.

**When the executor rejects submission (design review M2)**: After `register_for_execution` wins the CAS,
`TaskExecutor::execute` may return `Rejected` (for example right after stopping at T7 or before recreating at T11). Matching
upstream `Dispatcher.scala:146-172`, retry once. If that is also rejected, clear the `scheduled` bit (`set_as_idle`), publish
an `Error` to the event stream, and return an error to the caller. Leaving the bit set would prevent the mailbox from ever
being scheduled again (violating I2 and I3; §4.1 I15).

### 3.6 Existing Tests and Testkit

- The default dispatcher for `ActorSystem::new(name, boundary)` is Manual. As today, the test thread drives it; the names and
  semantics of `run_one`, `run_until_idle`, and `await_envelope` stay unchanged
- Unregistered dispatcher ids: currently `Props::with_dispatcher` only records the name without using it
  (`counting_worker_props` in `tests/supervisor_misc_spec.rs` uses unregistered names such as `pinned-dispatcher`). In systems
  created via `ActorSystem::new`, unregistered ids route to the default dispatcher (preserving current behavior). In systems
  created with registered dispatchers, `actor_of` rejects unregistered ids, matching Pekko
- Testkit waiting: currently `TestKitBase::receive_one` runs one step via `run_one` and, if nothing arrives, waits on the
  boundary via `await_envelope` (`await_one` and `receive_one` in `test_kit_base.rs`). In Stage 3, `tell` to cell actors no
  longer traverses the boundary, so `await_envelope` would receive nothing and waiting would fall back to `POLL_INTERVAL`
  sleeps. Multi-threaded actors progress without the test thread driving them. In Stage 3, `await_one` switches to waiting on
  the kernel port `WakeSignal`. Both enqueuing work to the manual executor and delivering a message to the test actor trigger
  the same signal. Tests using only manual actors still run in the same order as today
- `ask` waiting (`adaptor/ask_driver.rs`) stays unchanged. Manual systems are driven by the registered driver, and `ask` to
  multi-threaded actors waits on the existing condvar path (already present for unregistered targets)

### 3.7 Building `tokio` and `embassy` Adaptors

The boundary between kernel and adaptor consists of only 2 operations (§3.8 technique 1):

- Kernel to adaptor: "please run this mailbox" (`TaskExecutor::execute(Task)`)
- Adaptor to kernel: "run the mailbox for up to `throughput` messages and return whether work remains" (`MailboxRun::run`)

The one-mailbox-per-actor shape stays the same across every adaptor. Adaptors swap only where mailboxes run (threads or
tasks), the lock factory, the normal message queue, the clock, and delayed scheduling.

| Component | `std` Thread Pool (Stage 5) | `tokio` | `embassy` |
|:---|:---|:---|:---|
| `TaskExecutor` | `ThreadPoolExecutor`: up to N threads on a shared queue and `Condvar` | `TokioTaskExecutor`: `handle.spawn(async move { run.run() })` per reservation, or N resident tasks on a shared queue and `tokio::sync::Notify` to reduce allocations | `EmbassyTaskExecutor`: `static CH: Channel<CriticalSectionRawMutex, Task, N>` with W `#[embassy_executor::task(pool_size = W)]` worker tasks running `loop { CH.receive().await.run() }`. `execute` uses `try_send` and returns `Rejected` when full (clearing the bit and reporting an error per §3.5) |
| Handling `RunOutcome::Again` | Re-push to back of queue | Same (re-`spawn`) | Same (re-`try_send`) |
| Pinned | 1 dedicated thread | 1 dedicated resident task (or a `spawn_blocking` thread for blocking actors) | 1 dedicated static task |
| Blocking actors | Pinned or separate dispatcher | Dedicated `spawn_blocking` dispatcher (same concept as Pekko's blocking dispatcher) | Not supported (blocking actors on embassy use `.await`, outside this design's scope) |
| `LockFactory` | `std::sync::Mutex` or `parking_lot` | Same as `std` | `CriticalSectionRawMutex` / `ThreadModeRawMutex` wrapped with a reentrancy-rejection flag (`RawLock` in §11.10) |
| Atomics and `Arc` | `core` (`portable-atomic` lowers directly to `core` instructions) | Same | On `thumbv7em` in Stage 0, reentering `portable-atomic`'s 64-bit update spinlock from an interrupt could deadlock ([Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263)). On targets without 64-bit atomics, the 3 C1 counters update inside a critical section, with the application linking an exclusion implementation from HAL or `cortex-m`. On single-core Cortex-M, entering the critical section masks normal interrupts that may allocate IDs and leaving restores the prior mask. Interrupt input is verified in the order of [#263 design](issue-263-id-allocation.md) §4; progress and interrupt latency on real Cortex-M hardware are unverified. Non-CAS targets (`thumbv6m`, RP2040) use `portable-atomic` critical-section and `portable_atomic_util::Arc` after Stage 0b (#243) |
| `MessageQueueFactory` | Default kernel queues; swappable with lock-free queues in Stage 5 (§3.8 technique 3) | Same | Fixed-capacity queues (`heapless`-style; full behaves like bounded with 0 push timeout, routing to dead letters) |
| `Clock` | `SystemClock` (existing) | `tokio::time::Instant` | `embassy_time::Instant` |
| `Scheduler` | Timer thread | Task awaiting `tokio::time::sleep` | Static task with timer queue awaiting `embassy_time::Timer` |
| Testkit wait (`WakeSignal`) | `CondvarSignal` | Unused (tests `.await` inside `#[tokio::test]`) | Unused |

`MailboxRun::run` is synchronous and never `.await`s internally. Actor `receive` is also synchronous and, as in Pekko,
requires users not to block.

Prerequisites for `embassy`:

- Because actor count is dynamic, `alloc` is required; the application supplies a global allocator (such as `embedded-alloc`)
- The HAL or `cortex-m` crate supplies the `critical-section` implementation
- Worker task count W and channel capacity N are chosen at compile time. Set N to at least the maximum sum of simultaneously
  live mailboxes and pending closures. Because I2 guarantees each mailbox appears in the queue at most once, congestion alone
  will never fill the channel. `Rejected` due to fullness should occur only after shutdown (matching upstream; re-review 3 L3).
  The §3.5 handling (clearing the bit and returning an error) leaves a mailbox with work unscheduled, so congestion must not
  trigger it

The completion criteria for the stage that builds the `embassy` adaptor include closing
[Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263) (sending from interrupts does not deadlock). Sending from
interrupts is standard usage in `embassy`, so without this condition it does not count as `embassy` support (owner).

Which adaptors to build is outside the scope of this design (§1.3). This section demonstrates that the kernel ports can
support any of these adaptors. Stage 0 CI (`cargo check` on `thumbv7em`) and Stage 0b CI (`thumbv6m`) guard that the kernel
builds without `std`.

### 3.8 Techniques Adopted from Rust Actor Implementations

From the owner's survey (2026-11-26), we decided which of the following 6 techniques to adopt and in which stage. All preserve
one mailbox per actor. Nothing that alters semantics (behavior promised to users by Pekko's tests and documentation) is
adopted (`docs/guides/porting-rules.md`).

Reference implementations inspected (clones checked during the owner's survey):

| Implementation | Commit | What Was Inspected |
|:---|:---|:---|
| `embassy` | `2436d8e` | `run_enqueue` in `embassy-executor/src/raw/state_atomics.rs` (sets flag via `fetch_or(STATE_RUN_QUEUED)`; only the caller that transitioned 0 to 1 enqueues) |
| `riker` | `ccd4e5f` | `src/kernel/mailbox.rs`: after `set_scheduled(false)`, reads `is_scheduled()` before scheduling in two separate steps, splitting read and write of the scheduled flag (same bug class as Quint's `CheckThenAct`) |
| `ractor` | `064c9fa` | `docs/message-scheduling.md`: actors run at ~10M msg/s (~100 ns/msg), raw `tokio` channels peak around ~80M msg/s (~12 ns/msg) |
| `tokio` | `854013a` | `tokio/src/runtime/scheduler/multi_thread/worker.rs`: LIFO slot running the task woken by the same worker next, capped at 3 consecutive polls (`MAX_LIFO_POLLS_PER_TICK = 3`) |
| `heph`, `ector` | `3183f48`, `5196572` | Store messages inline in queue slots to avoid per-message heap allocation |

| # | Technique | Adopt? | Stage | Details and Conditions |
|:---|:---|:---|:---|:---|
| 1 | Keep the kernel–adaptor boundary to 2 operations: "run up to `throughput` messages and return whether work remains" and "please run this mailbox" | Adopt | Stage 2 (types), Stage 3 (wiring) | `MailboxRun::run(self) -> RunOutcome` and `TaskExecutor::execute` (§3.2). Instead of Pekko's `Mailbox.run` calling `registerForExecution` itself at the end, it returns "work remains" and lets the adaptor re-submit. Reservation accounting is unchanged, so Quint's `finishRegister` semantics stay identical. Works identically for `tokio` and `embassy` (§3.7) |
| 2 | Set the scheduled flag in one `fetch_or`; only the sender flipping 0 to 1 submits to the pool | Adopt | Stage 2 | `set_as_scheduled` uses `prev = fetch_or(SCHEDULED)` and schedules only when `prev` had neither `scheduled` nor `closed`. Shorter than a CAS loop and writable via `portable-atomic` even without CAS. It does not inspect the `suspend` count (Pekko's `setAsScheduled` likewise checks only `closed` and `scheduled`). Consequently, if the actor is suspended between checking schedulability and `fetch_or`, one empty scheduling run can occur (same in Pekko); that run finishes without doing work, so user-visible behavior is unchanged. Basis is Pekko 2.0.0 `Mailbox.scala`: `setAsScheduled` (`:216`) checks only `shouldScheduleMask = 3` (`Closed` and `Scheduled`), not the `suspend` count (bits 4+); checking suspend is a separate read in `canBeScheduledForExecution` (`:255`), so empty runs also occur in Pekko. The current spec's I13 forbids this by combining read and write into one step. Weakening I13 is not to fix a semantic mismatch (both forms fall within Pekko's allowed behavior and look identical to users), but to allow single-step `fetch_or` scheduling. §3.10 shows Quint passes with weakened I13 and no bug scenario is caught only by strong I13. Update the spec in Stage 2 before implementing |
| 3 | Remove queue locks and allow per-adaptor queue swapping (lock-free for `std` and `tokio`, fixed-capacity for `embassy`); batch-dequeue on the consumer side | Adopt, keeping kernel default queues locked. Since #95 the senders of the kernel's `UnboundedQueue` take no lock on any adaptor ([design](./issue-95-lock-free-default-queue.md)) | Stage 2 (`MessageQueueFactory` port), Stage 5 (`std` lock-free queue), `embassy` adaptor (fixed-capacity queue) | Queues are swapped via `MessageQueueFactory`. Lock-free queues require a different mechanism to preserve the closing gate (not splitting closed check and enqueue; I6); this is designed in Stage 5 and verified in Quint by confirming the `LateEnqueue` negative control fails before implementation. The consumer takes up to `throughput` messages in a batch per run |
| 4 | Store messages inline in queue slots to avoid per-message `Box` allocation | Defer | — (revisit in the typed layer goal) | The current layer is Pekko classic (untyped), where messages can be any type (`Message` is `Arc<dyn Any + Send + Sync>`), so type-erasure allocation remains. `heph` and `ector` fix one message type per actor (typed) and can store messages inline. Revisit when building the typed layer. `Envelope` itself is already stored inline in `VecDeque` slots |
| 5 | Co-locate a "has system messages" bit in the status word to avoid checking the system message queue on every message | Adopt | Stage 2 | Place the flag in `MailboxStatus` bit 2 and shift the `suspend` count to bit 3+. Senders enqueue the system message first, then set the bit; the runner clears the bit first, then drains the queue. Reversing this order strands a message enqueued right before clearing. Add the bit and a reversed-order negative control to the spec in Stage 2 before implementing. #2439 removed the flag: the front of the list of system messages answers instead, as in Pekko, and bit 2 is unused |
| 6 | Yield after `throughput` messages; run the peer messaged on the same thread next | First already in; adopt second | First in §3.5 and I7; second in Stage 5 | Yield after processing up to `throughput` messages per run (`throughputRespected`). The second is a `std` thread pool optimization placing a mailbox scheduled during `receive` into a next-to-run slot for the same worker, capped at 3 consecutive uses like `tokio` to prevent starvation. Pekko makes no ordering guarantee across actors (only sender-to-recipient pairwise order), so semantics are unchanged |

### 3.9 Messages Processed per Run (Owner Correction) and `run_one`

When an actor runs once, it processes up to `throughput` messages N (not just 1). §3.5, I7, Quint's `throughputRespected`,
and §3.8 techniques 1 and 6 in this design all use this meaning.

The exception is `ActorSystem::run_one` on the manual dispatcher. Its current public API is "deliver at most one message"
(current `Executor::run_one` doc), and testkit checks deadlines between messages (`TestKitBase::receive_one`). Therefore
`run_one` continues to deliver only 1 message (the manual dispatcher runs with `throughput = 1` only when called from
`run_one`). `run_until_idle` drives until no work remains regardless of count.

`run_one` is a public API for testkit to step one message at a time, distinct from one run of a mailbox (up to `throughput`
messages) (owner, 2026-11-26). In Stage 3, rewrite the rustdoc of `ActorSystem::run_one` and `WeakActorSystem::run_one` as
follows:

```text
Delivers at most one message of the manually driven dispatcher and returns whether it delivered one.

This is a stepping aid for tests that check a deadline between messages; it is not one run of a
mailbox. A run of a mailbox handles up to `throughput` messages; `run_one` hands a single message to
a single actor and then returns, whatever the throughput of its dispatcher is. Use `run_until_idle`
to drive the system the way a dispatcher does.

It keeps running ready mailboxes that only have system messages to handle until it delivers one
message or nothing is ready, so `false` means there was nothing left to drive.
```

`run_one` returns `false` only when no ready mailboxes remain. If the front ready mailbox finishes after handling only system
messages, `run_one` does not return `false`; it continues driving subsequent mailboxes until it delivers 1 normal message or
the ready queue is empty. Because `TestKitBase::receive_one` enters wait mode upon seeing `false`, this prevents waiting while
normal messages still sit in other mailboxes (Stage 3; Devin finding, PR #236).

Tests verifying `throughput` counts or per-run behavior (`DispatcherActorSpec` "respect the throughput setting" and "respect
throughput deadline", `ConsistencySpec`, §7.3 P4, §7.5 benchmarks) must not go through `run_one`. Drive them with a
multi-threaded dispatcher, or with `run_until_idle` on the manual dispatcher; driving through `run_one` forces
`throughput = 1` and erases what is being tested.
### 3.10 Weakening I13 to Match Pekko (Supporting §3.8 Technique 2)

Owner approval condition (2026-11-26): verify that Quint passes with the weakened I13 and show that no bug scenario
(counterexample) is caught only by the current strong I13. Verified on a scratchpad copy of the spec (§10 item 16).
`mailbox_scheduling.qnt` in this PR was left unchanged; the spec will be updated to this form before implementation in Stage 2.

**Changes made in the copy**:

- Split sender scheduling into two steps: step 1 (`register`) reads whether scheduling is allowed (`canBeScheduled`); step 2
  (`fetchOr`) inspects only the two bits `closed` and `scheduled` and schedules if neither is set (Pekko's
  `shouldScheduleMask = 3`)
- Defined weakened I13 as `submittedWithWorkOrStaleRead`: "a mailbox in the pool has no work only when the sender observed
  work in step 1 and it became stale before step 2." Uses two ghost variables: `sawWork` records senders that saw work in step 1,
  and `staleSubmission` records that the sender's step-2 reservation happened with no work remaining
- Also tested simply removing I13

**Results**:

| Check | Strong I13 (Current Spec) | Without I13 | Weakened I13 |
|:---|:---|:---|:---|
| Correct two-step scheduling (30 steps / 30k samples, 60 steps / 100k samples) | Violation (catches empty runs, which are valid behavior in Pekko) | No violation | No violation |
| Each of the 11 invariants other than I13 individually (30 steps / 20k samples) | — | All pass | — |
| 6 faulty modes | — | All 6 violate | All 6 violate |
| R4: schedule on normal messages even while suspended (busy-spinning CPU) | Violation | **Missed** | Violation |
| R5: `Resume` fails to decrement count / R6: failure not reported to parent / R12: drops external `Resume` after external `Suspend` | Violation | Violation | Violation |
| R13: `fetch_or` ignores the `scheduled` bit (double scheduling) | — | Violation | — |

**Conclusion**:

- Simply removing I13 misses R4; R4 was a scenario caught only by strong I13.
- Weakened I13 (`submittedWithWorkOrStaleRead`) catches R4 while allowing the valid form (including Pekko's empty runs).
- No bug scenario remains that only strong I13 catches. Stage 2 will update the spec to this shape.

**Re-run results after updating the spec in Stage 2** ([Issue #250](https://github.com/fraktor-io/fraktor-rs/issues/250), §11.6 L2):

Updated `mailbox_scheduling.qnt` itself. Differences from the scratchpad copy:

- Split every scheduling path into two steps ("read → `fetch_or`"): senders (`register` → `fetchOr`), system message senders
  and parent decisions (`control` / `decide` → `regRead` → `regFetchOr`), and end of run (`finishRegister` → `finishFetchOr`)
- Defined `sawWork` from `hasWork` at step 1 (not `canBeScheduled`). `staleSubmission` records that a `sawWork` caller's
  `fetch_or` scheduled with no work, cleared when taken from the pool
- Added §3.8 technique 5's `sysFlag` bit: system message senders enqueue inside the gate and set the flag (1 step); the runner
  clears the flag before draining the queue. Step 1 of scheduling reads the queue rather than the flag (because the flag can
  stay set after processing that message, which would increase empty runs and violate I13)
- Added negative control `ClearFlagAfterDrain` (draining the queue before clearing the flag) and invariant `noHiddenSystemMessage`
- #2439 took the flag, its two negative controls and `noHiddenSystemMessage` out again. System messages lie on a list without a
  lock since then, and `system_message_list.qnt` describes its steps

Ran on a scratchpad copy adding only `init<Mode>` and comparison invariants `invariantStrongI13` (`invariant` plus strong I13)
and `invariantNoI13` (without I13). Used the `rust` backend (did not crash even at 60 steps); also ran the valid form on the
`typescript` backend.

| Check | Strong I13 | Without I13 | Weakened I13 (`invariant`) |
|:---|:---|:---|:---|
| Correct form (30 steps / 30k samples, 60 steps / 100k samples) | Violation (both 30 and 60 steps) | No violation (`max=31`, `max=61`) | No violation (`max=31`, `max=61`); also passes on `typescript` backend at 30 steps / 3k samples and 60 steps / 2k samples |
| Each of the 13 invariants other than I13 individually (30 steps / 20k samples) | — | All pass | — |
| 8 faulty modes (30 steps / 20k samples) | — | All 8 violate | All 8 violate (`ClearFlagAfterDrain` also violates on `typescript`) |
| R4: schedule on normal messages while suspended | Violation | **Missed** | Violation |
| R5, R6, R12 | Violation | Violation | Violation |
| R13: `fetch_or` ignores the `scheduled` bit | Violation | Violation | Violation |

The conclusion is unchanged: strong I13 falsely rejects the valid form, dropping I13 misses R4, and weakened I13 accepts the
valid form while catching every mutation and faulty mode including R4.

## 4. Invariants

### 4.1 Mailbox and Scheduling

| ID | Invariant | What Enforces It | Quint Name |
|:---|:---|:---|:---|
| I1 | Two threads never process messages for the same actor concurrently | Only the one caller winning CAS on the `scheduled` bit submits the mailbox to the pool; failing to take `ActorCell` at run start panics (§3.2) | `atMostOneRunner` |
| I2 | A mailbox is queued in the pool at most once. While open, the `scheduled` bit matches "in the pool or running" exactly | Same as above | `scheduledMatchesTheRun` |
| I3 | An open mailbox with work is either scheduled or has someone about to schedule it (no lost wakeups) | §3.5 step 6 | `noStrandedMessage` |
| I4 | `receive` is never called while suspended. Only the thread running the actor changes the suspend count (external suspend becomes a `Suspend` system message) | Check `should_process_message` right before dequeue; handle system messages outside `receive` | `noInvokeWhileSuspended` |
| I5 | `receive` is never called after close; `closed` is terminal | Closed inside `finishTerminate` → `detach` (the run handling `Terminate` for a childless actor, or the run handling the last `ChildTerminated` if it has children; T1–T3). Subsequent `set_as_scheduled` fails | `noInvokeAfterClose` |
| I6 | A closed mailbox holds nothing; normal messages arriving after close go to dead letters | Check closed state and enqueue inside the closing gate (§3.2). On close, drain remaining messages from private queues to dead letters (do not drain shared Balancing queues) | `closedHoldsNothing` |
| I7 | One run processes at most `throughput` messages; stops taking more once the deadline passes | Run loop counter | `throughputRespected` (spec checks `throughput` only; deadline is verified in Stage 2 and Stage 5 unit tests without modeling time) |
| I8 | Every accepted message is in one of: processed, queued, in-flight, or dead letters | I6 and draining to dead letters on close | `messagesConserved` |
| I9 | Order from the same sender to the same recipient is preserved (FIFO queue); priority queues order by priority (FIFO within equal priority when stable) | Queue implementation | Not in Quint; PBT (§7.3) |
| I10 | Writes made while processing one message are visible to the next message, even on another thread | `AcqRel` on `scheduled` bit plus acquire–release edges on queue lock and `ActorCell` lock | Outside Quint (sequentially consistent); `ConsistencySpec` and stress tests (§7.3) |
| I11 | System messages are drained completely at run start and after each normal message. At most one normal message can overtake a system message (one dequeued immediately after a system message arrives following the prior drain) | §3.5 steps 1 and 2 | `systemBeforeNormal` (`startInvoke` allowed only after `drainDone`; negative control `MessagesBeforeSystem`) and `noSystemSinceDrain` (once system message processing begins after confirming empty, normal messages cannot be dequeued until the queue is confirmed empty again; negative control `PartialDrain`; Devin finding, PR #236). From Stage 2, `noHiddenSystemMessage` (any system message in an open mailbox either has the flag set or is being drained by a run that cleared the flag; negative control `ClearFlagAfterDrain`; §3.8 technique 5), until #2439 removed the flag |
| I12 | System messages are never lost: processed, queued, or dead letters. Remaining messages on close and arrivals after close go to dead letters (required for DeathWatch, where dead letters reply to `Watch` with `DeathWatchNotification`) | Same as upstream `Mailbox.scala:318-338`, `:503-505` | `systemMessagesConserved` |
| I13 | A mailbox in the pool always has work for that run, except when the scheduling caller read work in step 1 and it vanished before step 2 `fetch_or` (empty run that also occurs in Pekko; §3.10). Never schedule a suspended mailbox on normal messages | `can_be_scheduled` (reads queue, not flag) | `submittedWithWorkOrStaleRead` (from Stage 2; strong `submittedOnlyWithWork` remains outside `invariant` and is shown to fail in `staleReadSubmitsARunTest`) |
| I14 | When nothing is in flight (no sender mid-send, no active or queued run, no pending parent decision, no pending post-fatal system shutdown), an open mailbox has finished all doable work; it is suspended only if an external `Suspend` has not yet been matched by `Resume` | I3 and parent returning `Resume` on each failure | `settledMeansIdle` (ghost counter `externalSuspendsPending` increments on external `Suspend` and decrements on external `Resume`; re-review L5). From Stage 3, "nothing in flight" includes completion of system shutdown after an uncaught panic (upstream fatal; §11.11.7; upstream promises only system shutdown after fatal). Caught failures remain in flight until the parent decides, with no exception |
| I15 | A mailbox rejected by the executor does not retain the `scheduled` bit | §3.5 "When the executor rejects submission" | Add `reject` action and negative control to `mailbox_scheduling.qnt` before implementation in Stage 5 (re-review L4); combined with executor recreation in `dispatcher_lifecycle.qnt` (Stage 6) |
| I16 | Never run user code while holding a lock. `LockCell::with` closures never call `receive`, lifecycle hooks, function ref handlers, or `tell`, nor drop user types (move values out inside `with` and drop after). Take `ActorCell` at run start, run `receive` outside the lock, and restore before `set_as_idle`; use a drop guard to restore on panic unwind | §3.2 "Never run user code while holding a lock". `LockCell` is `pub(crate)` and passes only `&mut T` to closures | Not in Quint (lock sections are single spec steps). Verified in Stage 2 via types and a panic test when taking an absent cell |

### 4.2 State Names and Bit Layout

| State | Bits | Exit |
|:---|:---|:---|
| `idle` | `closed` clear, `scheduled` clear, `suspend = 0` | Becomes `scheduled` on sender or system message reservation |
| `scheduled` | `scheduled` set, in pool queue | Worker dequeues and enters `running` |
| `running` | `scheduled` set, thread inside `run` | Returns to `idle` on completion, or `scheduled` if work remains; enters `closed` upon handling `Terminate` |
| `suspended` | `suspend >= 1` (independent of `scheduled`) | Can become `scheduled` only for system messages; returns to `idle` once matching `Resume`s arrive |
| `closed` | `closed` set (other bits meaningless) | Terminal |

Pekko's status bits do not distinguish `scheduled` from `running`. `running` means "holds the `scheduled` bit and a thread is
inside `run`", distinguished in Quint by worker phases (`Running`, `Invoking`, `Finishing`).

### 4.3 Shutdown and Termination Ordering

When a single actor terminates (Pekko `finishTerminate` in `FaultHandling.scala:247`):

| Step | Order |
|:---|:---|
| T1 | Upon receiving `Terminate`, the actor first unwatches everyone it watches (upstream `FaultHandling.scala:185`, preventing `Terminated` buildup in dead letters), then sends `Terminate` to all children and waits until every child's `ChildTerminated` arrives. Does not process normal messages while waiting |
| T2 | Once all children finish, call `post_stop`, then close function refs |
| T3 | Unregister from dispatcher (decrement inhabitant count). Close mailbox and drain remaining normal messages, stash, and system messages to dead letters (I6, I12; do not drain shared Balancing queues) |
| T4 | Send `ChildTerminated` to parent and `Terminated` (`DeathWatchNotification`) to watchers (in that order if the parent is also a watcher) |
| T5 | Invoke termination callbacks (`on_termination`) |

Thus when a watcher receives `Terminated`, `post_stop` has already finished and the actor's mailbox is closed.

System shutdown:

| Step | Order |
|:---|:---|
| T6 | Stop everything under `/user` (deepest first via T1), then everything under `/system` |
| T7 | Once done, shut down all registered dispatchers: reject new tasks, let running tasks finish, and terminate worker threads |
| T8 | `is_terminated` becomes `true` when T6 finishes. The caller of `terminate` does not join threads to completion (calling `terminate` from an actor thread would self-join and deadlock). Verifying "threads eventually reach 0" as in `DispatcherShutdownSpec` is done by confirming all threads created by the pool finish joining, because a pool's own live-thread counter would miss leaked threads outside its accounting (design review L7) |

Dispatcher inhabitants and automatic shutdown (Pekko `AbstractDispatcher.scala:196-262`):

| Step | Order |
|:---|:---|
| T9 | Inhabitants equal the number of attached actors plus running closures. When it reaches 0, start the shutdown grace timer (`shutdown-timeout`) |
| T10 | If inhabitants increase during the grace period, do not shut down (3 states: `UNSCHEDULED`, `SCHEDULED`, `RESCHEDULED`) |
| T11 | If new work or inhabitants arrive at a shut-down dispatcher, recreate its executor (Pekko calls `executorServiceDelegate.copy()`). Count shutdowns via observer `shut_down` |

Because T9–T11 are state transitions, Stage 6 (§6) will add `dispatcher_lifecycle.qnt` (outline in §5.4).

## 5. Quint

### 5.1 Specification File

`crates/actor/bundle/specs/mailbox_scheduling.qnt` (included in this PR). Drives one actor's mailbox with 2 senders, 2 pool
threads, external control actions (`Suspend`, `Resume`, `Terminate`), and parent supervision decisions.

`Terminate` in this spec represents **the full termination of a childless actor**: the run handling it proceeds through
`finishTerminate`, unregisters from the dispatcher, and closes the mailbox. Actors with children wait in an "open and
suspended" state until all children finish (T1); that state is modeled in `actor_termination.qnt` (Stage 4a, §5.4).

| Spec Action | Corresponding Implementation |
|:---|:---|
| `send`, `register` | `ActorRef::tell` → `Mailbox::enqueue` inside gate → `MessageDispatcher::register_for_execution` |
| `control`, `decide` | Enqueue system message and schedule (external suspend, parent `Resume`); route to dead letters if closed |
| `take` | Pool thread pops one task from the queue |
| `processSystem` | `Mailbox::process_all_system_messages`. For childless `Terminate`, runs `finishTerminate` → `detach` → close, draining remaining normal and system messages to dead letters |
| `startInvoke`, `endInvoke`, `failInvoke` | Single `receive`; on failure, self-suspends and sends `Failed` to parent |
| `decideFinish`, `finishIdle`, `finishRegister` | End of `run`: `set_as_idle` and re-check reservation |
| `closeOutside` (from Stage 3; system shutdown only from Stage 4a, §11.12.11) | Synchronous executor stop and system shutdown (`stop_all`). Closes outside `run` and removes queued `Run`. Selected from the same `outside` branch as `control` (§11.11.7) |
| `yieldRun` (Stage 3) | `invoke` returns `Yield`, ending the run early (§11.11.2) |
| `failSystem` (from Stage 3) | Caught system message failure: keeps effect, suspends, sends `Failed` to parent, continues draining remaining queue (§11.11.2) |
| `panicInvoke`, `panicSystem` (from Stage 3) | Unwinding on uncaught panic (upstream fatal): guard restores cell, re-sets flag, clears bit, and reschedules; the message is lost and the system owes shutdown (§11.11.2) |

### 5.2 Alignment with CI Conventions

- The invariant is `invariant`, the conjunction of I1–I8 and I11–I14 in §4.1 (from Stage 2, I13 is `submittedWithWorkOrStaleRead` and `noHiddenSystemMessage` is added to I11)
- There are 38 `run`s (from Stage 3; 25 in Stage 2), all named ending in `Test`; no non-`run` identifier ends in `Test`
- Constants use `pure val` (`SENDERS`, `WORKERS`, `SENDS_PER_SENDER`, `THROUGHPUT`, `CONTROL_BUDGET`), not `const`
- Negative controls live in the same module switched by `mode` rather than separate files or `--main`. Because `init` is
  strictly `initWith(Fixed)`, CI `quint run --invariant=invariant` explores only the valid form. Faulty forms are verified
  on every `quint test` run via `run`s starting from `initWith(<fault>)` and ending in `.expect(not(<invariant>))`

### 5.3 Negative Controls (Faults Before Fixing)

Each represents a fault avoided by the design. We verify both that the faulty form violates the invariant and that the fixed
form satisfies it.

| Mode | Fault | Violated Invariant | Verifying `run` |
|:---|:---|:---|:---|
| `LostWakeup` | Does not re-check reservation after clearing the bit at end of run | `noStrandedMessage` | `lostWakeupStrandsAMessageTest` (fixed: `lateMessageIsRescheduledTest`) |
| `CheckThenAct` | Reading and setting the bit are 2 separate steps (not CAS) | `atMostOneRunner`, `scheduledMatchesTheRun` | `checkThenActRunsTheActorTwiceTest` (fixed: `racingSendersSubmitOnceTest`, `secondWorkerFindsNothingToTakeTest`) |
| `ExternalSuspend` | External suspend directly mutates the suspend count | `noInvokeWhileSuspended` | `externalSuspendInterruptsReceiveTest` (fixed: `suspendWaitsForTheRunnerTest`) |
| `LateEnqueue` | Checking `closed` and enqueuing are 2 separate steps | `closedHoldsNothing` | `lateEnqueueLeavesAMessageInAClosedMailboxTest` (fixed: `sendAfterCloseIsADeadLetterTest`) |
| `MessagesBeforeSystem` | Dequeues the next normal message without finishing pending system messages | `systemBeforeNormal` | `messagesBeforeSystemOvertakesTest` (fixed: `systemMessageGoesBeforeTheNextMessageTest`) |
| `PartialDrain` | Starts processing system messages arriving after confirming empty, then dequeues a normal message before draining them completely (the prior spec's `Fixed` allowed this; Devin finding, PR #236) | `noSystemSinceDrain` | `partialDrainLetsAMessageOvertakeTest` (fixed: `startedDrainIsFinishedBeforeTheNextMessageTest`) |
| `ClearFlagAfterDrain` | Runner drains the system message queue before clearing the flag (reversing §3.8 technique 5; added in Stage 2, removed with the flag in #2439) | `noHiddenSystemMessage`, `systemBeforeNormal` | `clearFlagAfterDrainHidesASystemMessageTest` (fixed: `systemMessageDuringTheDrainIsHandledTest`) |
| `DropSystemOnClose` | Drops remaining system messages on close and drops system messages arriving after close (fault in the first draft `e702bbe`; design review H2) | `systemMessagesConserved` | `dropSystemOnCloseLosesAWatchTest` (fixed: `remainingSystemMessagesAreDeadLettersTest`, `systemMessageAfterCloseIsADeadLetterTest`) |
| `CloseDuringRun`, `KeepQueuedRun`, `PanicKeepsScheduled`, `PanicDropsSysFlag`, `PanicAsRecoverable`, `SilentSystemFailure` | 6 controls added in Stage 3 (table in §11.11.7) | `noInvokeAfterClose`, `submittedWithWorkOrStaleRead`, `scheduledMatchesTheRun`, `noHiddenSystemMessage`, `settledMeansIdle`, `lossOnlyWhenFatal` | Table in §11.11.7 |

`LateEnqueue` is a drop that can happen even in Pekko (a message enqueued right after close disappears instead of going to
dead letters). In this design, checking and enqueuing inside the closing gate prevents it (I6). This narrows the choice
within the behavior permitted by Pekko's tests and docs rather than diverging semantically (example in
`docs/guides/porting-rules.md`). I6 is not documented as a public API guarantee (owner M1, 2026-11-26).

`DropSystemOnClose` must be avoided for DeathWatch. Upstream `Mailbox.scala:318-338` (`processAllSystemMessages`) states:
"if we closed the mailbox, we must dump the remaining system messages to deadLetters (this is essential for DeathWatch)."
Post-close `systemEnqueue` (`:503-505`) also routes to dead letters' mailbox, which replies to `Watch` with
`DeathWatchNotification`. Dropping them would lose a `Watch` queued behind `Terminate` in the same run, leaving the watcher
waiting forever for `Terminated` (`expect_terminated` times out).

We verified that random exploration catches violations in addition to scripted `run`s (§10 items 6, 10, 14). Random
exploration of faulty modes is a manual check outside CI (CI `quint run` checks only `init`, i.e., `Fixed`; `quint test`
checks faulty modes on every run via scripted `run`s). To run manually, change `action init = initWith(<mode>)` in a copy
and run `quint run --invariant=invariant`. As of Stage 3 (§11.11.10), 12 modes violated on all 3 runs at 20 steps / 10k
samples, while `LostWakeup` and `SilentSystemFailure` were seed-sensitive (violated on all 3 runs at 30 steps / 50k samples).
In the first Stage 3 draft, the added close transition ended traces early so `LostWakeup` and `PartialDrain` stopped triggering
at 20 steps / 10k samples (in re-review, `PartialDrain` depended on seed); grouping close under `outside` made `PartialDrain`
trigger reliably at 20 steps / 10k samples (§11.11.10). Records up to Stage 2: all 6 faulty modes violated under `quint run`
(20 steps / 10k samples); mutation R12 (external `Resume` after external `Suspend` ignored), missed in re-review, was caught
once the ghost variable became a counter; the 3 mutations missed in design review (scheduling while suspended, losing `Resume`,
not reporting `Failed` to parent) were caught once I13 and I14 were added. `Fixed` had zero violations at both CI settings
(20 steps / 10k samples) and 60 steps / 100k samples. The first draft also passed Apalache bounded verification up to 12 steps
(§10 item 8; not re-run on revised drafts).

### 5.4 Out of Scope for This Spec (Specs Written in Later Stages)

| Spec (Tentative) | Stage | State and Invariants | Negative Controls |
|:---|:---|:---|:---|
| `actor_termination.qnt` | Stages 4a, 4b | T1–T5: child set, "terminating, open, and suspended" state, `post_stop`, closed flag, notification order. From Stage 4b, failure and supervision (`Failed`, `Suspend`, `Resume`, `Recreate`, stash, all-for-one; §11.13.11) | Sending `Terminated` before `post_stop`; closing while children remain (child `ChildTerminated` hits a closed mailbox). Stage 4b controls in §11.13.11 |
| `dispatcher_lifecycle.qnt` | Stage 6 (I15 added earlier to `mailbox_scheduling.qnt` in Stage 5) | Inhabitant count, shutdown schedule (`UNSCHEDULED` / `SCHEDULED` / `RESCHEDULED`), executor liveness, shutdown count. Invariants: never shut down with inhabitants, recreate executor rather than rejecting post-shutdown work, rejected mailbox does not retain `scheduled` bit | Executor that does not recreate (post-shutdown work rejected); failing to clear bit after rejection (design review M2) |
| `balancing_team.qnt` | Stage 7a | Shared queue and team mailboxes. Invariants: each message processed by 1 actor, same actor never runs on 2 threads, if shared queue has work someone is scheduled or scheduling, stopping one member does not drain shared queue | Omitting `teamWork` on `unregister` (work scheduled for the departing member stays stranded in the shared queue; reason upstream `BalancingDispatcher.scala:100-104` calls `teamWork`); draining shared queue to dead letters when one member stops (M4) |

Priority ordering, memory visibility (I10), throughput deadline (second half of I7), and CallingThread reentrancy are verified
with unit tests, PBT, and stress tests rather than Quint (§7).

## 6. Phased Implementation Plan

Sizes are relative estimates using [PR #217](https://github.com/fraktor-io/fraktor-rs/pull/217) (#207: 3 kernel APIs + unit
tests, 8 files) as 2. Every stage with design deltas passes independent design review first, and includes "all existing tests
pass" in its completion criteria.

Prerequisites before starting: D2 is approved (§9.2). Stages 0 and 1 start in separate issues and PRs after this PR is
approved and merged. Measurement and reporting rules are fixed in §7.5. Stages 1, 3, 4, and 5 measure and report speed, but
speed does not block progress (`docs/guides/porting-rules.md`); only correctness criteria block progress.

| Stage | Issue Unit | Contents | Completion Criteria | Size |
|:---|:---|:---|:---|:---|
| 0 | Make kernel build under `no_std` (owner C4, 2026-11-26) | Do not split crates. Put `#![cfg_attr(not(feature = "std"), no_std)]` in `lib.rs` and gate `adaptor` behind the `std` feature (enabled by default; `lib.rs` is not in `kernel`, so it does not trigger `cfg-std-forbid`). Explicitly import `alloc` in kernel files. Switch the 3 `AtomicU64` sites (`NEXT_ID`, `NEXT_SPAWN`, `NEXT_LIST`) and other kernel atomics to `portable-atomic` (C1; each file imports `portable_atomic` directly without re-exporting from `kernel::sync`; keep switch's `AtomicBool` on `core` and defer non-CAS target replacement to Stage 0b (#243); post-Stage-0 fix, §11.9). Replace `AtomicU64::try_update` (`double_linked_list_value.rs`) with `fetch_update` since `portable-atomic` lacks `try_update` (re-review 3 L5). Route kernel `Arc` through `kernel::sync::Arc` (C3; stays `alloc::sync::Arc` on targets with CAS). Enable `portable_atomic` feature on `spin`. Move `getrandom` to adaptor-side dependencies. Prerequisite: record `portable-atomic` and `portable-atomic-util` licenses in #206 before the Stage 0 PR (draft entry in §7.4; owner, 2026-11-26) | All existing tests pass. Add `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` to CI and pass (CI setup lands in the Stage 0 PR; re-review 3 prototype hit 0 errors). Two warnings remain under `no_std` check (unused import `executor::next_actor_ref` and unused method `ActorRef::boundary_key`, both `pub(crate)` kernel hooks used only by `adaptor` and unused without `std`; left in Stage 0 because `cfg(feature = "std")` is forbidden in `kernel` and suppressions require human decision; cleaned up in Stage 1 per [Issue #249](https://github.com/fraktor-io/fraktor-rs/issues/249) comments, or Stage 0b (#243) with reason noted in #249; post-Stage-0 fix, §11.9). Basis in the 2026-11-26 section of `docs/guides/porting-and-design.md` | 3 |
| 0b | Make non-CAS targets (`thumbv6m`, RP2040) build (C3 construction; [Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243); owner M2, 2026-11-26) | Unify `Arc<dyn …>` construction to work on every target (`Arc::from(Box::new(x) as Box<dyn …>)` or a small macro doing the same; adds 1 allocation/copy on non-CAS targets) across `Props::new`, `FunctionBoundary`, `NoOpBoundary`, `SupervisorStrategy` decider/hook, `ActorSystemSetup`, `Logging/error.rs`, etc. Change the receiver of public traits taking `self: Arc<Self>` (`EventSink::into_any`). Both shapes decided in #243 design | Add `cargo check -p fraktor-actor --no-default-features --target thumbv6m-none-eabi` to CI with 0 errors. Document all public API changes (beyond `EventSink` receiver) in #243 design and PR. All existing tests pass | Estimated in #243 |
| 1 | Make `Send` (no behavior change), after this PR merges | Replacements in §2.3. Only the 4 `Arc` additions in §2.4. Reshape `ActorEventBus` per §2.4 so `publish` takes no lock. Acquire `spin::Mutex` via `try_lock` and panic on contention ("re-entrant or concurrent use", preserving current `RefCell` double-borrow panic). Add compile-time `Send + Sync` checks for `ActorSystem`, `WeakActorSystem`, and `EventStream` in `tests/`. Document in `ActorSystem` and `WeakActorSystem` rustdoc that concurrent cross-thread use panics before Stage 5 | Add compile-time checks first and confirm 9 `E0277` failures (red). After replacement, checks and all existing tests pass. Reentrancy test calling `WeakActorSystem` from `receive` panics rather than deadlocking (design review M3; verified on both base and Stage 1 in review prototype). Measure and report §7.5 S1–S4 and add §7.5 benchmark test. `tests/event_bus_spec.rs` and `tests/g0f_review_f_terminated_subscription.rs` pass unchanged (debug event timing and cleanup on subscriber termination) | 2 |
| 2 | Kernel mailbox (unwired) | `MailboxStatus`, `MessageQueue` and 4 queue types, `SystemMessage` and queue, closing gate, lock ports (`RawLock`, `LockCell`, `LockFactory`), `MessageQueueFactory`, `MailboxRun` (§3.2). Adopt §3.8 techniques 1, 2, 3 (port only), and 5. For 2 and 5, update `mailbox_scheduling.qnt` first (split scheduling into read + `fetch_or`, weaken I13, add system message flag and reversed-order negative control). Not wired yet. Per D1 condition 2, design types up front for shared Balancing queues and `std` locks | PBT P1–P3 in §7.3. Status operations match Quint's `st` subset. Unit test confirming closing one of two mailboxes sharing a queue does not drain the shared queue | 3 |
| Pre-3 | Ordering audit (D1 condition 1) | Identify existing tests relying on ordering that changes in Stage 3 (global FIFO to per-actor order) and Stage 4a (async child `pre_start`). Run existing tests on a prototype copy with Stage 3 and Stage 4a behavior and list failures. For each row, record upstream behavior (sync vs async, whether order is guaranteed). Sync/global ordering in the current single-threaded executor is accidental strength from differing from Pekko, treated as a structural divergence to fix per `docs/guides/porting-rules.md` | List posted in issue. Each row decided as "fix implementation to match upstream" or "fix test relying on stronger-than-upstream assumptions." Test edits follow porting rules (implementation step does not edit test files; never weaken ported tests) and route back to triage. Anything weaker than upstream goes to human judgment | 2 |
| 3 | Per-actor mailbox and Manual dispatcher | Replace `ShardQueue`'s single queue with per-actor `Mailbox` and `ManualExecutor`'s ready queue. Switch `ActorRef` target to §3.4. Switch testkit waiting to `WakeSignal` (since `tell` to cell actors bypasses the boundary and `await_envelope` receives nothing; design review L3). Keep the coarse executor lock and `&mut Executor` context for now | All existing tests pass (including fixes from the ordering audit). §3.4 condition 1 (`Arc` clone count; if unmet, report count and reason to owner via reviewer) and condition 4 (post-termination mailbox release test). Measure and report §7.5 S1–S7. Confirm testkit waiting does not fall back to `POLL_INTERVAL` sleeps (measure wait latency) | 5 |
| 4 | Move inter-actor operations to system messages (split into 3) | 4a: spawn and stop (`Create`, `Terminate`, child names, T1–T5, dead letters on close). 4b: failure and supervision (`Failed`, `Suspend`, `Resume`, `Recreate`, all-for-one). 4c: DeathWatch and termination callbacks, stop-and-reply, stash. Remove `&mut Executor` from context; borrow own cell and system-wide shared tables following §3.2 lock rules | All existing tests pass at each sub-stage (including ordering audit fixes). Add `actor_termination.qnt` in 4a. Measure and report §7.5 S1–S4 | 5, 5, 3 |
| 5 | `std` thread pool | `ThreadPoolExecutor`, fork-join-equivalent parallelism, Pinned, `Dispatchers` registry, thread names, `std` locks, `BlockingBoundedQueue`, per-dispatcher mailbox types, pool counter for maximum concurrently running mailboxes (for `ConsistencySpec` recording; §8), handling `execute` rejection (§3.5). Add `reject` and I15 to `mailbox_scheduling.qnt` before implementation (re-review L4) | §7.3 P4 (stress). Measure and report §7.5 S1–S7 and P1–P3 (cross-thread `tell`, scaling actor count; design review L1). Ready to port `ConsistencySpec` (#235), `DispatcherActorsSpec`, `PinnedActorSpec`, `DispatcherActorSpec` | 5 |
| 6 | Dispatcher lifecycle | Inhabitant count, auto-shutdown and recreation, stopping all dispatchers on system shutdown (T6–T11), observer hooks, closure execution API, external `suspend` / `resume`, kernel `Scheduler` port (shutdown grace period; design review L4) | `dispatcher_lifecycle.qnt` (including negative control that forgets to clear bit on rejection). Ready to port `DispatcherShutdownSpec`, `DispatcherModelSpec` | 3 |
| 7 | Balancing and CallingThread | 7a: Balancing (shared queue, `teamWork`) and `balancing_team.qnt`. 7b: testkit `CallingThreadDispatcher` (delivery lands before Stage 6 in #259; §11.15) | Ready to port `BalancingDispatcherSpec`, `BalancingDispatcherModelSpec`, `CallingThreadDispatcherModelSpec` | 3, 3 |
| 8 | Cleanup | Remove unused `ShardQueue`, tidy `ShardBoundary` responsibilities, update documentation | All existing tests pass | 2 |

Stage 1 alone achieves `Send` without altering existing behavior. Prototypes confirmed that those changes pass all existing
tests unchanged (§10 items 3, 9; re-review verified 1,150 tests including 2 new checks pass on a copy of `7ecb3f5`). Counts
will be re-measured on current `main` in the Stage 1 issue.

Porting the Specs themselves (#179 items 38–46 and #235) follows the stages above as per-node issues as usual. §8 lists which
cases become portable after each stage.

## 7. Breaking Inputs, Performance, and PBT

### 7.1 Breaking Inputs

| Category | Input | Expectation |
|:---|:---|:---|
| Boundary | `throughput` = 1, 5, `u32::MAX` (Pinned), 0 (Pekko uses `max(throughput, 1)`) | Treat 0 as 1 |
| Boundary | No deadline, 0, shorter than 1 message | Under 1ms equals "none" (`toMillis > 0` in `AbstractDispatcher.scala:372`). Even with a short deadline, process at least 1 message |
| Boundary | Bounded capacity 0, 1, exactly full, push timeout 0 and negative | When full with timeout >= 0, wait up to timeout then send to dead letters (`DeadLetter`); if negative, wait until space is available (upstream `Mailbox.scala:583-591`) |
| Boundary | `scaled_pool_size(1, 1.5, 2000)` on 1 core | 2 (`ceil(1.5)`); never 0 threads |
| Concurrency | Message arrives between final dequeue and clearing the bit | Picked up by end-of-run re-reservation (I3, `lateMessageIsRescheduledTest`) |
| Concurrency | 2 senders reserve concurrently | Enqueued in pool only once (I2) |
| Concurrency | Send while closing | Dead letters (I6) |
| Concurrency | External `suspend` during `receive` | Takes effect after `receive` (I4) |
| Concurrency | More `Resume`s than `Suspend`s; nested `Suspend`s | Count clamps at 0; nesting requires matching `Resume` count (Pekko `Mailbox.scala:160-196`) |
| Reentrancy | Sending to self inside `receive` or `pre_start`; CallingThread reentrancy | Actor is already running, so processed afterward |
| Failure | Panic on pool thread (`receive`, `post_stop`, `pre_start`) | Thread does not die; systems with multi-threaded dispatchers always have a catcher (default `UnwindCatcher`) |
| Shutdown | Calling `context.stop(self)` twice (`ActorModelSpec` "not double-deregister") | Unregistered only once |
| Shutdown | Stop before `Create` runs; stopping parent while child is being created | T1 barrier waits for child termination |
| Shutdown | `terminate` called from actor thread; `Drop` on pool thread | Never self-join (T8) |
| Shutdown | Shutdown while an actor blocks forever | `terminate` returns; thread stays alive until that actor returns (matches upstream) |
| Reuse | New actor or closure submitted to shut-down dispatcher | Recreate executor (T11) |
| Volume | Create and stop 10,000 actors 3 times (`ActorModelSpec` "handle waves of actors") | Measure time and memory in Stage 5 |
| Misuse | Assigning 2 actors to the same Pinned dispatcher | Reject the second registration (upstream `IllegalArgumentException`) |
| Misuse | Unregistered dispatcher id | §3.6 |
| Names | Unicode system name; dispatcher id containing `.` or `-` | Included verbatim in thread names |
| Concurrency | `Watch` queued behind `Terminate` in same run; `Watch` arriving after close | Both route to dead letters and reply with `Terminated` to watcher (I12) |
| Shutdown | `Terminate` sent to actor with children | Stays open and suspended until final `ChildTerminated` closes it (I5, T1) |
| Concurrency | Reservation to freshly stopped or pre-recreation dispatcher | Retry once; if still rejected, clear bit and return error (I15) |
| Balancing | One team member stops | Do not drain shared queue; remaining team members process messages addressed to the stopped member |
| Concurrency | More threads than cores contending on the same queue | Park via `std` lock (§3.2); do not spin-starve |

### 7.2 Performance Impact

- Stage 1: replacing `Rc` with `Arc` affects system handle cloning and `WeakActorSystem::upgrade` (§2.4).
  `RefCell` borrows become `spin::Mutex::try_lock`, adding 1 uncontended CAS per `ActorSystem` call.
  Locks are acquired per call, not per message; external `tell` does not touch the executor lock. Thus the ±3% in the initial
  measurement (§10 item 5) only confirmed a structure with no per-message cost (design review L1). Per-message overhead
  occurs only when testkit drives via `WeakActorSystem::run_one` (and ask waiting registered via `attach_wait_driver`; §2.4),
  adding an `upgrade` atomic pair and lock CAS. We measured that path with `try_lock` (§10 item 11): medians were
  80.2–81.0 ns baseline vs 81.5–82.2 ns Stage 1, an increase of 1–2 ns (1–2%) per message. One first run showed 92.6 ns on
  Stage 1, but all Stage 1 paths including lock-free ones were ~13% slower in that run, so it was excluded as host noise.
  Stages 3 and 5 measure message paths (cross-thread `tell`, scaling actor count) as completion criteria (§6)
- Stage 3: eliminates linear recipient scan (proportional to actor count) and enqueues directly to the target. Expected to get
  faster as actor count grows (current values: ~340 ns at 100 actors, ~4 µs at 1,000, ~39 µs at 10,000; §7.5 S5–S7). In
  exchange, each send acquires the queue lock once and performs 1 status CAS if the mailbox is idle
- Stage 5: crossing threads requires a `Condvar` wakeup (microsecond scale), amortized over multiple messages per wakeup via
  `throughput`. Queue locks sit behind the port from Stage 2, so multi-threaded dispatchers use parking `std` locks instead
  of `spin` (§3.2; re-review L3). Stage 5 records §7.5 P1–P3 in that configuration
- Memory: one `Arc<Mailbox>` per actor (status, 2 queues, cell lock), verified by Stage 5's 10,000-actor measurement

### 7.3 PBT Is Needed

| Property | Stage | Input Domain | Exclusions |
|:---|:---|:---|:---|
| P1 Sequence of `MailboxStatus` operations matches reference model (Rust translation of Quint's `st` state) in both return values and state | 2 | Sequences of length 0–64 over `set_as_scheduled`, `set_as_idle`, `suspend`, `resume`, `become_closed`, `should_process_message`, `can_be_scheduled`; suspend counts 0–5 | None |
| P2 Queue dequeue order: FIFO matches `VecDeque`; priority orders by priority (stable preserves enqueue order within equal priority); control-aware dequeues control FIFO first then remaining FIFO; bounded never exceeds capacity | 2 | Length 0 to capacity + 2, duplicate priorities, interleaved enqueue/dequeue | None |
| P3 Sends after close are rejected by the closing gate to dead letters; drained + processed + dead-letter counts equal sent count; closing one member never drains a shared queue | 2 | Sequences of enqueue, dequeue, close for both private and shared queues | None |
| P4 Stress: N senders send M messages each to K actors. Per-sender order is preserved at each actor, counts match, and no actor runs concurrently (guard like Pekko `DispatcherActor`'s `busy`) | 5 | 1, 2, 4, 8 threads; `throughput` = 1, 5, `u32::MAX`; seed recorded | None (random stress test, no shrinking) |

P4 is a seed-recorded stress test rather than a shrinking PBT. I10 (memory visibility) is checked by P4 and `ConsistencySpec`.
In Stage 2, `loom` testing can optionally be used for `MailboxStatus` (swapping kernel atomics under `cfg(loom)`); whether to
include it is decided in Stage 2 design.

### 7.4 Impact on Upstream, Persisted Data, Public API, and Guardrails

- Public API: `ActorSystem`, `WeakActorSystem`, and `EventStream` become `Send + Sync` (additive). `Actor: Send`, `+ Send` on
  `change_behavior` / `push_behavior` and `on_termination` closures, and `S: Send, D: Send` on `Fsm<S, D>` (narrowing; repo
  impact in §3.3). Existing `ActorSystem` method names and semantics stay unchanged. Lock ports (`RawLock`, `LockFactory`) are
  object-safe (`dyn`), keeping type parameters out of public APIs (§3.2). Systems created with registered dispatchers gain
  hooks for `LockFactory` and `MessageQueueFactory` (additive). Stage 0b (#243) changes the receiver of public traits taking
  `self: Arc<Self>` (`EventSink::into_any`, narrowing; full list prepared in #243)
- Dependencies: Stage 0 adds `portable-atomic` (`fallback`, `critical-section` features), puts `portable-atomic-util` under
  `[target.'cfg(not(target_has_atomic = "ptr"))'.dependencies]`, enables `portable_atomic` on `spin`, and moves `getrandom`
  to adaptor dependencies. `lock_api` from an earlier draft is not added (C2). If `parking_lot` is chosen for `std` parking
  locks, add it in Stage 2
- Draft addition to #206 license records: `docs/design/issue-206-license-policy.md` does not yet have a dependency license
  section. Proposed rows to ask #206's owner to add before the Stage 0 PR:

  | Crate | Stage | License | Usage |
  |:---|:---|:---|:---|
  | `portable-atomic` | Stage 0 | Apache-2.0 OR MIT | Kernel atomics (C1) |
  | `portable-atomic-util` | Stage 0 | Apache-2.0 OR MIT | `Arc` on non-CAS targets (C3) |

  Both licenses come from each crate's `Cargo.toml` `license` field and will be re-verified via `cargo metadata` in the Stage 0 PR
- Decision docs: updated ownership model decision (D2, condition 5); added Pekko-semantics-first decision; added settled
  `no_std` kernel requirement to crate-structure comparison decision
- Persisted data: none
- Upstream: none (local to this repository)
- Guardrails: CI `quint` job gains 1 spec. Locally with 3 other specs, total script runtime went from 4.3 s to 8.6–10.4 s
  (post-review version, 2 runs). Types in §3.2 follow `syn-check` rules (`type-per-file`, `cfg-std-forbid`,
  `port-adaptor-boundary`), one type per file and `std` code in `adaptor`

### 7.5 Speed Measurement and Reporting Protocol (Fixed Before Implementation)

Per the owner's guideline (2026-11-26, owner-approved; `docs/guides/porting-rules.md`), speed does not block work.
Even if slower, we prioritize semantics and match Pekko's thread model. Speed is measured at every stage with numbers and
explanations reported; only correctness criteria block work ("Blockers" below). Fixing the protocol here prevents cherry-picking
favorable metrics later.

**What to measure**: 7 scenarios on the manual dispatcher (`ActorSystem::new` default, single-threaded), reported as time per
message. Baseline values were measured on `7ecb3f5` (§10 item 13):

| Scenario | Description | Baseline (Median, 3-Run Range) |
|:---|:---|:---|
| S1 External `tell` | 200k external `tell`s to 1 actor, driven by `run_until_idle` | 97.0–101.7 ns |
| S2 Self `tell` | Actor sends to self inside `receive`, 200k messages | 80.2–82.0 ns |
| S3 Testkit driving | S2 driven by `WeakActorSystem::run_one` loop (same path as testkit) | 81.1–87.8 ns |
| S4 Two-actor ping-pong | 2 actors reply to `sender`, 200k messages | 80.1–95.5 ns (in re-review 2, 8 runs on same host stayed within 80.1–82.7 ns) |
| S5 100 actors | 200k messages round-robin across 100 actors | 335.8–358.5 ns |
| S6 1,000 actors | 200k messages round-robin across 1,000 actors | 3,960.6–4,119.5 ns |
| S7 10,000 actors | 100k messages round-robin across 10,000 actors | 38,636.1–39,016.5 ns |

S5–S7 are large because the current executor linearly scans recipients (~3.9 ns per actor); Stage 3 removes that scan and
should speed them up. Reference points: `ractor` actors ~100 ns/msg, raw `tokio` channels ~12 ns/msg (§3.8).

**Host**: measured on the owner's machine (Apple M4 Pro, 14 cores, 64 GB), not shared CI runners. This machine is also shared
with other bots and workers (1-minute load average was 21–28 when measuring `7ecb3f5`, causing 8% spread on S3 and 19% on S4
on the same revision), so report interleaved ratios rather than raw absolutes, always recording timestamp and load average.

**Repetitions**:

1. Build baseline A (the `main` commit right before the stage) and candidate B with identical `--release` settings. Also
   measure `7ecb3f5` (A0) every time to track cumulative drift across stages
2. Each run measures each scenario 7 times and takes the median
3. Run 8 interleaved executions in order A, B, B, A, A, B, B, A (4 pairs). Compute B/A per pair and take the median of the
   4 ratios (average of the middle 2) per scenario
4. If a pure-compute control loop (not touching the executor) drifts by >= 5% within a pair, discard that pair as host noise
   and re-measure (one re-run on `7ecb3f5` had all scenarios shift by 13%; §7.2). Cap retries at 2 per stage; beyond that,
   report as unmeasurable at that time (re-review 2 L2)

In re-review 2, an 8-run A/A check with identical binaries yielded median ratio 0.994 on both S2 and S4, within ±2.5% per
pair. When adding the harness in Stage 1, record one A/A ratio to attach the noise band to reports (re-review 2 L3).

**What to report**: in every stage PR, report 3 items to the owner:

- Ratios of S1–S7 against A and A0 (Stage 5 also reports thread-pool P1: 1 sender to 1 actor, P2: 8 senders to 64 actors, and
  P3: `ConsistencySpec` wall time)
- Explanation of what drove any ratio moving outside the A/A noise band (never report unexplained numbers)
- Any discarded pairs and why

**Blockers**: only correctness criteria block work:

- Ownership model revision conditions 2–4 (weak/id back-references, drain to dead letters on close, mailbox freed on drop)
- Quint invariants (`mailbox_scheduling.qnt` and specs added per stage)
- Ported Specs (`ConsistencySpec`, etc.) and existing tests

Revision condition 1 (`Arc` clone count) stays: verify the count in Stage 3 tests and, if unmet, report count and reason to
the owner via the reviewer (condition 1 is part of the owner-approved scope; re-review 3 L1).

**Mapping to stages**:

| Stage | Measured | Completion Criterion |
|:---|:---|:---|
| 1 | S1–S4 | Measure and report (prototype in §7.2 showed +1–2%) |
| 3 | S1–S7, revision condition 1 (`Arc` clone count) and condition 4 (release test) | Measure and report S1–S7; condition 4 blocks; verify and report condition 1 |
| 4a–4c | S1–S4 | Measure and report |
| 5 | S1–S7 (manual dispatcher) and P1–P3 | Measure and report |

Harness: the benchmark used on `7ecb3f5` lives in a scratchpad copy. In Stage 1, add it as an `#[ignore]` test in
`crates/actor/bundle/tests/` (run via `cargo test --release -- --ignored`) and put the interleaved runner in a small script
under `scripts/`.

## 8. Which Upstream Specs Become Verifiable

"Stage" is the §6 stage that unlocks porting each case. "Human judgment" denotes candidates for exclusion or `not_built`,
decided by humans; this design only proposes and does not edit the ledger.

| Spec (Case Count) | Cases | Stage | Notes |
|:---|:---|:---|:---|
| `ConsistencySpec` (1) | provide memory consistency | 5 | Actor count uses upstream formula (`scaled_pool_size(1, 1.5, 2000) + 1`), `throughput = 1`. Owner approval condition (confirming >= 2 concurrent threads) recorded via pool counter of max simultaneously running mailboxes >= 2 using `Relaxed` atomics untouched per message (#230 re-review: measurement must not mask visibility bugs) |
| `DispatcherActorsSpec` (1) | not block fast actors by slow actors | 5 | |
| `PinnedActorSpec` (2) | support tell, support ask/reply | 5 | |
| `DispatcherActorSpec` (4) | support tell, support ask/reply, respect the throughput setting, respect throughput deadline | 5 | Fixed 1-thread pool |
| `ControlAwareDispatcherSpec` (2) | unbounded, bounded | 5 | Queue in Stage 2 |
| `PriorityDispatcherSpec` (2) | unbounded, bounded | 5 | Same as above |
| `StablePriorityDispatcherSpec` (2) | unbounded, bounded | 5 | Same as above |
| `MailboxConfigSpec` (multiple classes) | 8 `MailboxSpec` cases × Default, Priority, StablePriority, ControlAware, SingleConsumerOnly; 1 `CustomMailboxSpec`; 2 `SingleConsumerOnlyMailboxVerificationSpec` | 2, 5 | Standalone queue cases in Stage 2; bounded push wait, overflow `DeadLetter`, and multiple consumers in Stage 5. `SingleConsumerOnly` assumes Pekko's `AbstractNodeQueue`; whether to build an equivalent queue or propose `do_not_port` / case exclusion is human judgment (it is an internal Pekko data structure, so not `not_built`; design review L2) |
| `DispatcherShutdownSpec` (1) | eventually shutdown when used after system terminate | 6 | Upstream counts thread names via JVM `ThreadMXBean`. Rust has no equivalent, so verify by confirming all pool-created threads finish joining. Premise difference requiring human judgment; note that a pool's own live count would miss leaked threads (design review L7) |
| `ActorModelSpec` common cases (9 definitions) | dynamically handle its own life cycle | 6 | Observer `shut_down` count |
| | process messages one at a time, handle queueing from multiple threads | 6 | Observer |
| | not process messages for a suspended actor | 6 | External `suspend` is an internal API; place in unit tests per porting rules and record in ledger `rust.cases_outside_test_file` |
| | handle waves of actors | 6 | `boss` is Pinned |
| | continue to process messages when exception is thrown | 6 | Stage 4b restart |
| | not double-deregister | 6 | |
| | continue to process messages when a thread gets interrupted and throws an exception | — | JVM `Thread.interrupt`; human judgment (exclusion or `not_built` candidate) |
| | continue to process messages without failure when a thread gets interrupted and doesn't throw an exception | — | Same as above |
| `DispatcherModelSpec` (9 common + 1) | process messages in parallel | 6 | |
| `BalancingDispatcherModelSpec` (9 common + 1) | process messages in parallel | 7a | Common cases also 7a |
| `BalancingDispatcherSpec` (1) | have fast actor stealing work from slow actor | 7a | Upstream reads actor internals (`invocationCount`); port via shared counter |
| `CallingThreadDispatcherModelSpec` (9 common) | `ActorModelSpec` common cases | 7b | Same 2 interrupt cases as above |
| `DispatchersSpec` (22) | use specific id, have only one default dispatcher, provide lookup of dispatchers by id, provide lookup of aliased dispatchers, complain about missing aliased dispatchers, complain about missing config, get the correct types of dispatchers, use defined properties | 5 | Configuration provided in code |
| | include system name and dispatcher id in thread names (5: fork-join, thread-pool, default, pinned, balancing) | 5, 7a | `balancing` in 7a |
| | throw `ConfigurationException` if type does not exist | — | Code-built config uses an enum so invalid types are unrepresentable; human judgment (`not_built` candidate) |
| | get config for dispatcher, aliased, return empty config ×2 (4) | Deferred | Until configuration layer (§1.3) |
| | use dispatcher in deployment config ×2, pool-dispatcher router, balancing-pool router (4) | Deferred | After deployment and routers |
| `ExecutionContextSpec` (14) | 4 `SerializedSuspendableExecutionContext` cases | After 6 | Portable if that type is built; decided in porting issue |
| | be able to use Batching, continue the outer batch after reentrant batch execution, be able to avoid starvation when Batching is used and Await/blocking is called (3) | After 6 | Tests Pekko's own `BatchingExecutor` (`dispatch/BatchingExecutor.scala`, mixed into `MessageDispatcher` in `AbstractDispatcher.scala:139-142`); portable if built (design review M6) |
| | run parasitic future callbacks on the dispatcher thread completing the promise (1) | 6 | Checks `system.dispatcher.execute` runs off the calling thread; portable with Stage 6 closure execution API |
| | work with same-thread dispatcher plus blocking, work with same-thread dispatcher as executor with blocking (2) | 7b | Covers CallingThread reentrancy and using `CallingThreadDispatcher` as an executor |
| | be instantiable, work with tasks that use blocking{} multiple times, work with tasks that block inside blocking, work with same-thread executor plus blocking (4) | — | Scala `ExecutionContext.fromExecutor`, `blocking {}`, `ExecutionContext.parasitic`; human judgment (`do_not_port` candidate) |
| `SystemMessageListSpec` (6) | 6 cases | — | Targets upstream intrusive linked lists `LatestFirstSystemMessageList` and `EarliestFirstSystemMessageList`. This design used a locked `VecDeque` and did not create those types (D4 in §9.3). #2439 builds both (`sync/atomic_list/`) and ports the 6 cases (`sync/system_message_list_spec_test.rs`) |

## 9. Decisions

### 9.1 Decided

**D1: Migration strategy is (A) — replace the internals of the existing executor in stages (§3.1).** Decided by owner
(2026-11-26) with the 2 conditions recommended by independent design review:

| Condition | Details | Where Documented |
|:---|:---|:---|
| 1 | Before designing Stage 3, compile a list of existing tests relying on execution order and how to update them | "Ordering audit" before Stage 3 in §6 |
| 2 | Shape Stage 2 types to support shared Balancing queues and `std` locks | "Closing gate" and "Lock port" in §3.2, Stage 2 in §6 |

Alternative (B) (building a second executor alongside and migrating tests at the end) was rejected because it leaves the new
executor unverified by existing tests for too long.

### 9.2 D2: Approved (Owner, 2026-11-26)

**D2: Revise the ownership model decision document to allow an `Arc` exception on the hot path for the mailboxes of all cell
actors (including the manual dispatcher, as required for multi-threaded execution).** Approved by owner (2026-11-26,
owner-approved), stating "So it becomes a thread model similar to Pekko. Approved." The revision was added to
`docs/guides/porting-rules.md` ("Revision (2026-11-26)" section) in this PR. Scope and conditions are in §3.4.

| Option | Details | Outcome |
|:---|:---|:---|
| (A) | Revise decision doc: `ActorRef` points to `Arc<Mailbox>` with §3.4 conditions 1–5 | Adopted (matches independent design review recommendation) |
| (B) | Keep decision doc unchanged: `ActorRef` stays id + generation and looks up a concurrent table on every delivery | Rejected (requires table lock, lookup, and generation check for stopped actors on every `tell`) |

Stage 1 implementation runs in a separate issue and PR after this PR is approved and merged (owner, 2026-11-26). The 4 sites
where `Arc` increases in Stage 1 (§2.4) are recorded in the revision section as control-plane sharing.

### 9.3 Items Safe to Proceed as Recommended

All are reversible later.

| ID | Question | Recommendation | Conditions |
|:---|:---|:---|:---|
| D3 | When to raise dispatcher Spec cases needing human judgment ("—" in §8) | Propose them in each Spec's porting issue | Fix factual premises now: `ExecutionContextSpec` split (M6), category corrections (L2), `DispatcherShutdownSpec` measurement (L7) — all incorporated in §8 |
| D4 | Handling `SystemMessageListSpec` | Use `VecDeque` for the system message queue; submit this Spec as a `do_not_port` or case-exclusion candidate | Not `not_built` (L2): the ledger schema defines `not_built` as helpers solely for upstream Java/Scala, whereas `SystemMessageList` is an internal Pekko data structure. Switch to an intrusive linked list if performance demands it. #2439 did so, to match Pekko's execution model, and ports the Spec |
| D5 | Behavior when Stage 1 lock acquisition fails | Panic (matching current `RefCell` double-borrow) | Add a test to Stage 1 completion criteria verifying reentrancy panics instead of deadlocking; document in `ActorSystem` and `WeakActorSystem` rustdoc that concurrent cross-thread use panics before Stage 5 (M3) |

## 10. Commands Run and Results

All prototypes ran on scratchpad copies. Items 1–8 ran before review; 9–12 ran after review. Item 3 ran on a copy of `main`
`d842842`; items 1, 2, 5 ran on the previous commit `d435d7b` (the diff between them only added `glob`, `pretty_duration`,
and `switch` to kernel without touching `executor`, `actor_system`, `event`, or `actor`). Only the 2 files of this PR were
modified in the working tree.

| # | Command | Result |
|:---|:---|:---|
| 1 | Placed `assert_send::<ActorSystem>()`, `WeakActorSystem`, `EventStream`, `assert_sync::<ActorSystem>()`, `ActorRef`, `Props` in copy's `tests/` and ran `cargo check -p fraktor-actor --test zz_send_probe` | 9 `E0277` errors caused by `Rc<RefCell<Executor>>`, `rc::Weak<RefCell<Executor>>`, and `Rc<RefCell<StreamSetup>>`. `ActorRef` and `Props` pass |
| 2 | Placed `assert_send::<Executor>()` etc. in copy's `executor_value.rs` and ran `cargo check -p fraktor-actor --lib` | 8 `E0277` errors: `dyn Actor`, `become` frames, termination callback, `EventStream` internals |
| 3 | Applied §2.3 replacements (`Arc<spin::Mutex<_>>`, `Send` bounds) to copy and ran `cargo test --workspace` | On `main` `d842842` copy: 1,078 tests across 92 binaries passed, 0 failed (baseline: 1,077 across 91; +1 is check #1, which passes). Only 2 unit test files edited (5 `borrow` → `lock`) |
| 4 | `bash scripts/quint-check-specs.sh` (with `quint 0.32.0` installed via `npm ci` in repo copy) | Exit 0. `mailbox_scheduling.qnt`: 14 passing, `[ok] No violation found`, `Trace length statistics: max=21`. Existing 3 specs also pass |
| 5 | Baseline and copy with item 3 changes (both `d435d7b`): `cargo test --release --test zz_stage1_bench` (median of 7 × 200k messages) | External `tell`: 97.9 → 99.5 ns; self `tell` via `run_until_idle`: 83.6 → 84.3 ns; `run_one` loop: 88.1 → 85.0 ns |
| 6 | Added `initLostWakeup` etc. to spec copy and ran `quint run --init=init<Mode> --invariant=invariant --max-steps=30 --max-samples=20000` | All 4 modes reported `[violation] Found an issue` (seeds: `LostWakeup` `0x1b40dfc978df975a`, `CheckThenAct` `0xf34588dfe384ca9a`, `ExternalSuspend` `0xcf8dec869c26a400`, `LateEnqueue` `0x92d5e3a0950a5673`) |
| 7 | `Fixed` with `quint run --invariant=invariant --max-steps=60 --max-samples=100000` | `[ok] No violation found`, `max=45` |
| 8 | (First draft `e702bbe`) `timeout 1500 quint verify --invariant=invariant --max-steps=12` (Apalache 0.56.1, `Fixed`) | `The outcome is: NoError` (all 8 invariants hold across all states up to 12 steps). Took ~25 min; hit `timeout` right after printing result (exit 124). Not added to CI (per `quint-in-ci.md`) |


Commands run after review (9–12):

| # | Command | Result |
|:---|:---|:---|
| 9 | Applied Stage 1 replacement with `try_lock` (panicking with `already borrowed: re-entrant or concurrent use`) to `main` `d842842` copy and ran `cargo test --workspace` | 1,078 tests across 92 binaries passed, 0 failed (matches review prototype 2) |
| 10 | On revised spec: `quint test`, `bash scripts/quint-check-specs.sh`; `quint run --init=init<Mode> --invariant=invariant --max-steps=20 --max-samples=10000` for 5 faulty modes; `quint run` (20 steps / 10k samples) for review mutations M4 (schedule while suspended), M5 (`Resume` fails to decrement), M6 (failure not reported to parent); `Fixed` at 60 steps / 100k samples | `quint test`: 17 passing; script exit 0 (`No violation found`, `max=21`, other 3 specs pass). All 5 modes `[violation]`. M4–M6 all `[violation]` (previously missed as `[ok]`; M4 was still `[ok]` when I13 used `canBeScheduled` and was caught after switching to `hasWork`). `Fixed`: `[ok]`, `max=53` |
| 11 | Baseline and item 9 copy (both `d842842`): `cargo test --release --test zz_stage1_bench` (median of 7 × 200k) 4 times each in alternating order, adding `WeakActorSystem::run_one` | `WeakActorSystem::run_one`: baseline 80.3, 80.2, 81.0, 80.6 ns; Stage 1: 92.6, 81.8, 82.2, 81.5 ns. Run 1 had all Stage 1 paths ~13% slower (even lock-free `run_until_idle` 79 → 90 ns). Other paths stayed within noise (external `tell`: baseline 95.7–104.6 ns, Stage 1: 96.0–109.8 ns) |
| 12 | `quint verify` on revised spec | Not run (first draft took 25 min; policy excludes from CI) |


Commands run after re-review (13–15):

| # | Command | Result |
|:---|:---|:---|
| 13 | On `git archive 7ecb3f5` copy, ran §7.5 S1–S7 via `cargo test --release --test zz_bench` 3 times (median of 7 per scenario) on Apple M4 Pro, 14 cores, 64 GB | Values in §7.5 table; 1-min load average 21–28 (shared with other bots and workers) |
| 14 | On revised spec: `bash scripts/quint-check-specs.sh` (all 6 specs on `main`); `quint run` (20 steps / 10k samples) on 6 faulty modes; `quint run` (20 steps / 10k) and `quint test` on mutations R4–R6 and R12 (drop external `Resume` after external `Suspend`); `Fixed` at 60 steps / 100k | Script exit 0 (`mailbox_scheduling.qnt` 20 passing, `No violation found`, `max=21`, other 5 specs pass). All 6 modes `[violation]`. R4–R6 and R12 all `[violation]` (`quint test` 18–19/20). `Fixed`: `[ok]`, `max=53` |
| 15 | `cargo test --workspace` on `7ecb3f5` | 1,148 tests across 101 binaries passed, 0 failed |
| 16 | On copy of `mailbox_scheduling.qnt` with 2-step sender scheduling (`register` read + `fetchOr` checking only `closed` and `scheduled`), ran `quint run --invariant=…` for strong I13, no I13, and weakened I13 (`submittedWithWorkOrStaleRead`) (30 steps / 30k, 60 steps / 100k); each other invariant individually (30 steps / 20k); 6 faulty modes and mutations R4, R5, R6, R12, R13 (30 steps / 20k) | As shown in §3.10 table: only strong I13 fails on `Fixed`; dropping I13 misses R4; weakened I13 passes `Fixed` and catches all mutations including R4 and all 6 modes |
| 17 | Ran Devin's scenario via `quint test --match=devinRepro` on prior spec (`cc4b4d4`) and revised copy; `bash scripts/quint-check-specs.sh` (all 7 specs on `main`); `quint run` (30 steps / 20k) on 7 faulty modes; `Fixed` at 60 steps / 50k | Prior spec: scenario passes (`startInvoke` runs with pending `Suspend` while `invariant` holds). Revised spec: `startInvoke` blocked (`Tests failed`). Script exit 0 (`mailbox_scheduling.qnt` 22 passing, `No violation found`). All 7 modes `[violation]`. `Fixed`: `[ok]`, `max=53` (default `rust` backend; in re-review 5, running >25 steps on `rust` backend sometimes hit `Error: invalid type: null, expected usize`, while `--backend=typescript` was `[ok]` at 30 steps / 30k and 60 steps / 2k; tooling bug not affecting CI's 20 steps) |

| 18 | On Stage 2 (#250) revised spec: `bash scripts/quint-check-specs.sh`; re-run table in §3.10 (copy with `init<Mode>` and comparison invariants via `quint run --backend=rust` and `--backend=typescript`) | Script exit 0 (`mailbox_scheduling.qnt` 25 passing, `No violation found`). Results in §3.10 table |

No 429, rate limit, or overloaded errors occurred.
## 11. Disposition of Independent Design Review Findings

### 11.1 First Review Findings

Review: pinned `e702bbe`, Claude Opus (uninvolved in design or implementation), 2026-11-26. Verdict: changes requested
(2 high, 8 medium, 8 low). The report is recorded in `pr236-design-review.md`. Every finding was verified against primary
sources (upstream, decision docs, code) before disposition.

| Finding | Action | Sections Changed |
|:---|:---|:---|
| H1 D2 is not a confirmation; it overturns the accepted ownership model | Fix | Rewrote §3.4 (relevant decision doc passages, spike relationship, 4 conditions for option (A), option (B)). Made §9.2 D2 a decision on revising the decision doc, pending owner judgment (subsequently owner-approved; §11.2). Added §2.4 listing where `Arc` increases in Stage 1 |
| H2 Closing drops remaining system messages (breaks DeathWatch) | Fix | Spec: on `Terminate`, move remaining system messages to `sysDeadLettered`, and route post-close `control` to dead letters; added invariant `systemMessagesConserved` (I12), negative control `DropSystemOnClose`, and 3 `run`s. Design: §3.2 closing gate table, §4.1 I6 and I12, §5.1, §5.3 |
| M1 "Close inside the run handling Terminate" contradicts T1 and upstream | Fix | Documented at top of spec and in §5.1 that `Terminate` models `finishTerminate` of a childless actor. Fixed §4.1 I5 to "close in `finishTerminate`." Added "terminating, open, suspended" state and negative control to §5.4 `actor_termination.qnt` |
| M2 When `execute` rejects, the `scheduled` bit stays set | Fix | Added retry-once then clear bit and report error in §3.5. Added I15 in §4.1, invariant and negative control in §5.4 `dispatcher_lifecycle.qnt`, and input in §7.1. Implemented in Stage 5 |
| M3 Stage 1 turns compile-time-rejected concurrent use into a runtime panic | Fix | Added reentrancy test to Stage 1 completion criteria and rustdoc warning to Stage 1 contents in §6. Made it a condition on §9.3 D5. Re-measured §7.2 with `try_lock` |
| M4 Storing closed state in the queue conflicts with shared Balancing queues | Fix | §3.2: removed closed state from `MessageQueue` and moved it to `Mailbox`'s closing gate; split close behavior between private and shared queues. Added unit test to §6 Stage 2 |
| M5 Hardcoding `spin` into kernel queues; missing lock ordering | Fix | §3.2: parameterized lock with `lock_api::RawMutex` so `std` adaptor supplies a parking lock; added lock-ordering table and rule against calling `tell` under lock (later replaced with closed-interval kernel port in §11.4 C2) |
| M6 Lumping all 10 `ExecutionContextSpec` cases under "Scala features" | Fix | Split §8 into 3 portable with `BatchingExecutor`, 3 portable in Stages 6/7b, 4 Scala features, and 4 `SerializedSuspendable` |
| M7 Handling of order-dependent tests not tied to porting rules | Fix | Added "Pre-3: Ordering audit" to §6 with listing requirement and resolution paths (send back to triage; human judgment for anything weaker). Also D1 condition 1 |
| M8 Gaps in Quint invariants (scheduled with no work; lack of progress) | Fix | Added `submittedOnlyWithWork` (I13) and `settledMeansIdle` (I14, using ghost `externalSuspendIssued`, later changed to a counter in re-review L5). Wrote I13 without `canBeScheduled` (sharing the definition weakens the check alongside bugs; initially missed mutation M4). Review mutations M4–M6 now caught by exploration (§10 item 10) |
| L1 Benchmark did not measure the changed path | Fix | Stated explicitly in §7.2. Added measurement of testkit path (`WeakActorSystem::run_one`, where `upgrade` runs per message in Stage 1). Added message-path measurements to Stage 3 and Stage 5 completion criteria |
| L2 D4's `not_built` does not match the ledger definition | Fix | Changed §9.3 D4 and §8 to `do_not_port` or case-exclusion candidates. Applied the same fix to `SingleConsumerOnly` in `MailboxConfigSpec` |
| L3 In Stage 3, `await_envelope` receives nothing and testkit waiting falls back to sleep | Fix | Moved `WakeSignal` forward to Stage 3 (§3.2, §3.6, §6 Stage 3) |
| L4 Auto-shutdown needs a `Scheduler` port | Fix | Added kernel `Scheduler` port in §3.2 and dependency in §6 Stage 6 |
| L5 I7 includes deadline in the invariant, but the spec models only `throughput` | Fix | Clarified in §4.1 I7 that the spec checks `throughput` only and deadline is verified in unit tests |
| L6 T1 missing initial `unwatchWatchedActors` | Fix | Added to §4.3 T1 (upstream `FaultHandling.scala:185`) |
| L7 Verifying `DispatcherShutdownSpec` via pool's own counter misses leaks | Fix | Updated §4.3 T8 and §8 to verify via thread join completion, with note to include when presenting to human |
| L8 `ActorEventBus` stays `!Send` after Stage 1 | Fix | Documented in §3.3 |

Owner decided D1 as (A) (2 conditions; §9.1) and approved D2 (§9.2).

### 11.2 Re-review Findings

Re-review: pinned `7ecb3f5`, Claude Opus (uninvolved in design or implementation), 2026-11-26. Verdict: approved (excluding
D2), with 7 new low findings. Report recorded in `pr236-design-rereview.md`. All 7 set to "Fix".

| Finding | Action | Sections Changed |
|:---|:---|:---|
| L1 Merging `main` shifted cited line numbers | Fix | Switched repository code references from line numbers to function, type, and field names (resilient to future license-header edits) in §2.1, §2.2, §2.3, §2.4, §3.2, §3.4, §3.6. Kept line numbers for pinned upstream commit |
| L2 Stale test count | Fix | Updated §3.1 to 1,148 tests across 101 binaries on `7ecb3f5` (§10 item 15). Added note in §6 to recount on current `main` in the Stage 1 issue |
| L3 §7.2 Stage 5 wording on `spin` contradicts §3.2 | Fix | Fixed §7.2 Stage 5 to state queue locks use the port from Stage 2 and multi-threaded dispatchers do not use `spin` |
| L4 I15 implemented in Stage 5, spec in Stage 6 | Fix | Stated in §4.1, §5.4, and §6 that `reject` and I15 are added to `mailbox_scheduling.qnt` before Stage 5 implementation |
| L5 I14 ghost variable misses R12 | Fix | Changed ghost variable from boolean `externalSuspendIssued` to counter `externalSuspendsPending` (+1 on external `Suspend`, -1 on external `Resume`), added `externalSuspendThenResumeHandlesTheMessageTest`, and confirmed exploration catches R12 (§10 item 14) |
| L6 Where lock type parameter `R` is chosen and added dependencies | Fix | Documented in §3.2 that `R` sits only on queues, erased behind `dyn MessageQueue`, chosen in dispatcher config factory, while system-wide tables stayed on `spin`. Documented added dependencies and #206 record in §3.2 and §7.4 (later switched tables to the port too in §11.4 C2) |
| L7 Lock overlap in Balancing | Fix | Added to §3.2 lock rules that Balancing sends without taking the gate, so gate and shared queue locks are never held simultaneously |

Additionally, per owner instructions (2026-11-26), added 3 items:

- Recorded D2 approval in §3.4, §9.2, and the header; appended "Revision (2026-11-26)" to the ownership model decision doc
- Fixed speed measurement and blocking criteria before implementation in §7.5 and linked them to Stages 1, 3, 4, and 5
  (later changed in §11.4 per owner guideline to "measure and report; only correctness criteria block")
- Added invariant `systemBeforeNormal` (I11) and negative control `MessagesBeforeSystem` to the spec (previously I11 was only
  partial and not checked in CI)

### 11.3 Re-review 2 Findings

Re-review 2: pinned `29908ed`, Claude Opus (uninvolved in design or implementation), 2026-11-26. Verdict: minor changes
requested (docs only). Report recorded in `pr236-design-rereview2.md`. All 8 set to "Fix".

| Finding | Action | Sections Changed |
|:---|:---|:---|
| (a) / M1 `ActorEventBus::publish` locks subscription table on every event | Fix | Reshaped Stage 1 to remove locking from `publish` (§2.3, §2.4, decision doc "Out of Scope"). Review suggested deferring both cleanup and debug event until next op, but `event_bus_spec.rs` "unsubscribe subscriber when it terminates" expects the debug event immediately on termination; sharing only the watched set preserves debug event timing |
| (b) / M5 Ask waiting missing from per-message `upgrade` paths | Fix | Added `attach_wait_driver` ask waiting to decision doc "Out of Scope" and design §2.4 and §7.2 (remains out of scope) |
| M2 Condition 1 wording broken by sender handle clones | Fix | Placed the owner's 2 exact sentences (2026-11-26) verbatim into decision doc Condition 1 and design §3.4 Condition 1; added the 4-vs-3 counting breakdown in §3.4 verification |
| M3 Inconsistent phrasing of exception scope | Fix | Unified to "the mailboxes of all cell actors (including the manual dispatcher, as required for multi-threaded execution)" across decision doc header, remaining-sites list, revision heading/scope, and design §3.4 and §9.2 |
| M4 S5–S7 "<= 1.00" blocks on noise alone | Fix | Changed §7.5 to Stage 3 <= 1.00 vs A (= A0) and Stage 4+ <= 1.05 vs A and <= 1.00 vs A0 (later removed speed blockers altogether in §11.4) |
| L1 Median of 4 ratios | Fix | Clarified "average of the middle 2" in §7.5 |
| L2 Cap on re-measurements | Fix | Added "cap at 2 per stage; beyond that, report as unmeasurable to owner" in §7.5 |
| L3 Baseline range of S4 | Fix | Added re-review 2 S4 range in §7.5 and added recording one A/A ratio in Stage 1 |

### 11.4 Owner Decisions and Design Guidelines Reflected (2026-11-26)

| Item | Decided By | Sections Changed |
|:---|:---|:---|
| C1 Route atomics through `portable-atomic` | Owner | §3.2 C1 and `MailboxStatus` row, §6 Stage 0, §7.4 dependencies |
| C2 Closed-interval kernel lock port; system-wide tables use it too; never run user code inside `with` | Owner | §3.2 C2, "Lock port", "Never run user code while holding a lock", "Lock ordering", §4.1 I16; take cell before running `receive` (replacing earlier `try_lock` check) |
| C3 `Arc` via `kernel::sync::Arc` alias; non-CAS targets in scope | Owner | §3.2 C3, §2.3 note, ownership model decision doc "Exception Scope" |
| C4 Stage 0 (make kernel build under `no_std`); do not split crates | Owner | §3.2 intro, §6 Stage 0, 2026-11-26 addition to crate-structure decision |
| §3.7 Building `tokio` and `embassy` adaptors | — | Added §3.7 |
| 6 techniques from Rust actor implementations | Owner (within approved scope) | §3.8: adopt 1 (Stages 2–3), 2 (Stage 2, update spec first), 3 (Stage 2 port, Stage 5, `embassy` adaptor), 5 (Stage 2, update spec first), 6 (first done, second Stage 5); defer 4 (untyped layer; revisit in typed layer) |
| Process up to `throughput` N messages per run (owner correction) | Owner | §3.9; only `run_one` stays at 1 message per existing public API |
| Prioritize Pekko semantics over speed | Owner | New decision `docs/guides/porting-rules.md`; rewrote §7.5 to "measure and report; only correctness blocks"; updated §3.4 and ownership model decision doc Condition 5; updated §6 completion criteria |
| #206 license records | Owner | Drafted rows for `portable-atomic` and `portable-atomic-util` in §7.4 without editing #206's doc directly |

The 1-line addition to `docs/guides/porting-rules.md` lands in separate PR #239, so this PR does not touch it.

### 11.5 Re-review 3 Findings and Owner Approval Conditions

Re-review 3: pinned `0415893`, Claude Opus (uninvolved in design or implementation), 2026-11-26. Verdict: minor changes
requested. Report recorded in `pr236-design-rereview3.md`. Owner decided M1 and M2 (2026-11-26).

| Finding | Action | Sections Changed |
|:---|:---|:---|
| M1 "Fix guarantees stronger than Pekko too" in `pekko-semantics-first.md` contradicts I6 | Fix (owner decision) | Tightened decision text to owner's words (narrowing within permitted behavior is not divergence; adding promises is; structural divergences are fixed); noted provenance; do not document I6 in public API docs; aligned §5.3, §3.8 technique 2, and §6 Pre-3 |
| M2 Stage 0 `thumbv6m` does not pass with listed fixes alone | Fix (owner decision) | Scoped Stage 0 completion to `thumbv7em` only; added Stage 0b (#243) covering `Arc<dyn …>` construction and `EventSink::into_any` receiver, with `thumbv6m` `cargo check` 0 errors and public API diff list; aligned §3.2, §3.7, §7.4, crate-structure decision, and ownership model decision doc; C3 policy unchanged |
| M3 I16 and cell take/restore | Fix | §3.2: `Drop` under lock, restore cell before `set_as_idle`, restore via drop guard on unwind, CallingThread reentrancy detection; added cell take/restore to §3.5 run order; §4.1 I16 |
| L1 Reporting path for Condition 1 | Fix | Changed to "to owner via reviewer" (§7.5, §6 Stage 3, ownership model decision doc) |
| L2 When `RunOutcome::Idle` may be returned | Fix | §3.2 `MailboxRun`, §3.5 step 6 |
| L3 `embassy` channel capacity | Fix | §3.7: set N >= max sum of live mailboxes and pending closures |
| L4 `RawLock` unwind and poisoning | Fix | §3.2 "Lock port" |
| L5 `try_update` | Fix | Added switching to `fetch_update` in §6 Stage 0 |
| Owner approval condition: align I13 with Pekko | Fix | Added §3.10 verifying weakened I13 passes and catches R4; cited Pekko 2.0.0 `Mailbox.scala` in §3.8 technique 2 |
| Owner approval condition: `run_one` | Fix | §3.9: clarified `run_one` is a testkit stepping API distinct from a mailbox run, drafted rustdoc, and noted N-message tests must bypass `run_one` |
| Owner approval condition: `portable-atomic` license record | Fix | Added prerequisite in §6 Stage 0 to record in #206 before Stage 0 PR |

### 11.6 Re-review 4 Low Findings (Fixed When Opening Stage Issues)

Re-review 4: pinned `17be79b`, 2026-11-26. Report recorded in `pr236-design-rereview4.md`. One wording alignment (matching
M1 verbatim to owner's words) and low L4 ("iteration of step 2" → "step 3" in §3.5) were fixed in this PR. The remaining 4
low items are fixed when opening each stage issue:

- L1: add 1 line distinguishing structural divergence from intentional narrowing (accidental strength users may unknowingly
  rely on is divergence; intentional narrowing is not) when opening the Pre-3 ordering audit issue
- L2: in Stage 2, split all scheduling paths (sender, end of run, post-system-message) into 2-step read → `fetch_or`, define
  `sawWork` via `hasWork` instead of `canBeScheduled`, and re-run §3.10 table when opening Stage 2 issue
- L3: a run that closes on `Terminate` drops the cell outside the lock after leaving `with` rather than restoring it in §3.5
  step 4; fix when opening Stage 4a issue
- L5: unwind drop guard restores the cell but leaves `scheduled` bit set; either clear the bit in the guard or state that a
  system without a catcher must not be reused after panic escapes; fix when opening Stage 3 issue

### 11.7 Devin Review (PR #236, After Marking Ready)

| Thread | Action | Sections Changed |
|:---|:---|:---|
| `mailbox_scheduling.qnt:304` (BUG): starting to process a system message arriving after confirming empty still lets a normal message run under the old confirmation | Fix. The reported trace (`drainDone`, `control(Resume)`, `control(Suspend)`, `processSystem`, `startInvoke`) passed on the prior spec, entering `receive` with `Suspend` pending. Upstream `processAllSystemMessages` drains until empty, so the spec was wrong | Spec: clear `drained` in `processSystem`; added ghost `drainMark`, invariant `noSystemSinceDrain`, negative control `PartialDrain`, and fixed `startedDrainIsFinishedBeforeTheNextMessageTest` (22 runs). Design: §4.1 I11, §5.2, §5.3 (I11's "at most 1 overtake" unchanged) |
| §3.2 closing gate (line 240): full-queue blocking send holding the gate stalls close and dequeue | Fix | §3.2: release gate while waiting, re-check closed state inside gate on wake before enqueuing (Stage 5) |
| §3.2 `MailboxRun` (line 212): adaptor re-acquiring reservation after `Again` is blocked by its own set bit | Fix | §3.2: return `Again` with reservation already won; adaptor does not touch bit and simply re-submits |
| §3.9 `run_one` (line 494): returning `false` on a system-message-only run makes testkit enter wait | Fix | §3.9: return `false` only when ready queue is empty; keep driving subsequent mailboxes after system-message-only runs; added 1 sentence to rustdoc draft (still delivers 1 normal message) |

### 11.8 Re-review 5 Low Findings (Fixed When Opening Stage Issues)

Re-review 5: pinned `b6d15d9`, 2026-11-26, verdict: approved. Report recorded in `pr236-design-rereview5.md`. The 3 low items
are fixed when opening stage issues (L1 backend note also added to §10 item 17):

- L1: document `--backend=typescript` for deep spec runs (default `rust` backend can hit a quint runtime error past 25 steps;
  does not affect CI's 20 steps); fix when opening Stage 2 issue
- L2: a sender waking from full-queue wait re-checks both closed state and available capacity inside the gate, waiting again
  for remaining time if still full; closing wakes waiting senders; fix when opening Stage 5 issue; Stage 5b (#1223) design
  is in [`issue-1223-blocking-bounded-queue.md`](issue-1223-blocking-bounded-queue.md)
- L3: note in the `MailboxRun` row that `Rejected` on re-submitting `Again` follows §3.5 (retry once, then clear bit and
  error); fix when opening Stage 2 issue

### 11.9 Post-Stage-0 Adjustments

Four divergences between Stage 0 ([PR #262](https://github.com/fraktor-io/fraktor-rs/pull/262), merged to `main`) and this
design were aligned in the design doc by owner decision without a separate design review. [Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263)
notes were updated at the same time.

| Item | Change Made | Sections Changed |
|:---|:---|:---|
| Divergence 1: do not re-export atomic types from `kernel::sync` | `pub(crate) use portable_atomic::…` violates `syn-check` `module-wiring` (re-export from non-direct-child), so Stage 0 imports `portable_atomic` directly in each file; `kernel/sync.rs` holds only `Arc` and `Weak` aliases and is declared with private `mod sync;` in `kernel.rs` | §3.2 C1, §3.2 `sync.rs` row, §6 Stage 0 |
| Divergence 2: keep switch's `AtomicBool` on `core` | Unit tests construct and pass `core` `AtomicBool`, so switching to `portable-atomic` would violate "no edits to existing tests." `thumbv7em` has 32-bit CAS so Stage 0 passes; non-CAS target replacement deferred to Stage 0b ([Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243)) | §3.2 C1, §6 Stage 0 |
| Divergence 3: 2 warnings remain under `no_std` check | Unused import `executor::next_actor_ref` and unused method `ActorRef::boundary_key` (both `pub(crate)` kernel hooks used only by `adaptor`, unused without `std`; `cfg(feature = "std")` is forbidden in `kernel` and suppressions need human approval). Cleaned up in Stage 1 ([Issue #249](https://github.com/fraktor-io/fraktor-rs/issues/249) comment) or Stage 0b (#243) with reason noted in #249 | §6 Stage 0 completion criteria |
| Divergence 4: place `portable-atomic-util` under target `cfg` dependency | Put under `[target.'cfg(not(target_has_atomic = "ptr"))'.dependencies]` to avoid `unused_dependencies` warnings on `thumbv7em` and host | §7.4 dependencies |
| #263: "same as core" in §3.7 table was wrong | Corrected to note 64-bit atomics on `thumbv7em` use a spinlock inside `portable-atomic` that deadlocks on interrupt reentrancy ([Issue #263](https://github.com/fraktor-io/fraktor-rs/issues/263)) | §3.7 `embassy` column of "Atomics and `Arc`" |
| #263: completion criteria for `embassy` adaptor stage | Added closing #263 (interrupt sends do not deadlock) to the `embassy` adaptor stage completion criteria; sending from interrupts is standard in `embassy` (owner) | §3.7 (after `embassy` prerequisites) |

### 11.10 Decisions Made in Stage 2 Implementation

In Stage 2 ([Issue #250](https://github.com/fraktor-io/fraktor-rs/issues/250)), details left unspecified in this design were
settled as follows without changing any approved invariant (I13 uses §3.10; I16 holds without exception, see priority and
control-aware functions below). Findings from independent review (pinned `b5e68e9`, changes requested, 0 high, 3 medium,
3 low) are incorporated in the table; low 1 (`ThroughputDeadline` addition overflow) was fixed by saturating at `Duration::MAX`.

| Item | Decided Shape | Rationale |
|:---|:---|:---|
| What scheduling step 1 reads | Reads normal and system message queues directly rather than the flag (does not use Pekko's `canBeScheduledForExecution` hint) | Reading the flag or hint causes empty runs wider than stale reads (§3.10). Spec `register` reads queues and weakened I13 assumes it. Read the status word once: skip queues if closed, read only system queue if suspended (independent review low 3; do not skip reads on `scheduled` bit or LostWakeup occurs) |
| When system message flag is set (until #2439 removed the flag) | Immediately after enqueue inside the gate lock | Queue readers never observe the message before the flag; corresponds to spec `control` step |
| `RawLock` | `unsafe trait`. Safety contract: run closure once per call; enforce mutual exclusion across threads, interrupts, and same-thread reentrancy (reentrant `lock` may panic or block, never enter); establish acquire/release visibility between critical sections; release on unwind. Ignoring poison to continue is a kernel behavioral requirement, not a safety invariant | `LockCell` passes `&mut T` inside the section, so broken exclusion causes UB from safe code (like `lock_api::RawMutex`). `embassy-sync` `CriticalSectionRawMutex`, `ThreadModeRawMutex`, and `critical_section::with` permit same-thread reentrancy (`embassy-sync::Mutex` is sound because it only yields `&T` and delegates borrow checking to `RefCell`), so `embassy` adaptors must add a per-lock in-section guard before entering (independent review medium 2, PR #273) |
| Visibility of `kernel::sync` | Changed from private `mod sync;` (§3.2) to `pub mod sync;` | Exposes `RawLock` and `LockFactory` ports for adaptors; atomic types still not re-exported |
| Actor held by `Mailbox` | Parameterized as `Mailbox<C: MailboxCell>` with `invoke` and `system_invoke` (the 2 entry points of Pekko `ActorCell`) | Stage 2 is unwired so `ActorCell` cannot be plugged in yet; Stage 3 instantiates `C = ActorCell` |
| Gate and queue lock nesting | For private queues, acquire queue lock inside gate lock (never reverse) in `enqueue` and `close` `drain`; shared queues do not take gate | Queue is swappable via `Arc<dyn MessageQueue>`, so it cannot share one lock with the gate; fixed as sub-ordering inside §3.2 lock order 3. Draining inside gate prevents anyone from seeing a closed private queue with leftover messages or a second `close` returning empty ahead of the first (independent review low 2) |
| Priority and control-aware classifier functions | Invoked outside all locks. Split `MessageQueue` enqueue into `classify` (outside locks; may call user function to produce `ClassifiedEnvelope`) and `enqueue_classified` (under queue/gate lock; moves values only). `Envelope::drop` on panic also runs outside locks. Public docs state only "pure function of the message" like Pekko `PriorityGenerator`, without promising sending inside it | Preserves I16 without exception (independent review medium 1; prior draft called it under gate lock). Upstream `PriorityBlockingQueue` runs comparator under queue lock but makes no promises about side effects; running outside locks stays within permitted upstream behavior without adding promises (`docs/guides/porting-rules.md`) |
| `std` lock | `std::sync::Mutex` (`StdLockFactory`) | Avoids adding dependencies (no `parking_lot`; §7.4) |
| Throughput, deadline, priority | Dedicated types `Throughput` (0 → 1), `ThroughputDeadline` (< 1ms → none), `MessagePriority` (smaller number first; ordering treats higher priority as greater) | Domain-primitive porting rule (do not pass values with special rules as raw primitives); Devin finding, PR #273 |
| Bounded priority and control-aware | Not added in Stage 2 | Added in Stage 5 with blocking-full wait (per-dispatcher mailbox types) |
| Visibility of dispatch types | Made `Mailbox`, `MailboxCell`, `MailboxRun`, `RunOutcome`, `SystemMessage`, etc. `pub` in Stage 2; public rustdoc omits unpromised guarantees like I6 and puts gate details in internal comments | Unwired Stage 2 would warn `dead_code` if `pub(crate)` (suppressions require human approval). Stage 3 restores `pub(crate)` on `Mailbox`, `MailboxCell`, `SystemMessage` and makes adaptor-facing `MailboxRun` non-generic ([#252 comment](https://github.com/fraktor-io/fraktor-rs/issues/252#issuecomment-7193760572) item 4). Until then, `Mailbox::suspend`, `resume`, and `close` assume only the running thread calls them (independent review medium 3) |

### 11.11 Decisions for Stage 3 ([Issue #252](https://github.com/fraktor-io/fraktor-rs/issues/252))

Design delta for Stage 3, reviewed independently before implementation (§6 intro). Covers the 5 items carried over from Stage 2
review ([#252 comment](https://github.com/fraktor-io/fraktor-rs/issues/252#issuecomment-7193760572)), §11.6 L5, consolidating
per-actor executor state from the owner's audit, and the Stage 3 scope (§6 Stage 3 row).

**Unchanged**: coarse executor lock (`ActorSystem`'s `spin::Mutex<Executor>` with `try_lock`), `&mut Executor` in
`ActorContext`, synchronous spawn/stop/supervision/DeathWatch in the executor (moved to system messages in Stages 4a–4c),
existing `ShardBoundary` trait methods and `Envelope::new` signature (implemented and called by tests), and the names
`run_one`, `run_until_idle`, `await_envelope`. Multi-threaded dispatchers wait for Stage 5.

#### 11.11.1 Overall Shape

| Item | Current (`main` `7eb9d30`) | Stage 3 |
|:---|:---|:---|
| Message storage | Executor `ShardQueue` (1 global queue) and system boundary | Per-actor `Mailbox<ActorCell>` normal queue (kernel `UnboundedQueue`); boundary remains only for cell-less targets (guardians, function refs, other boundaries, unresolved paths) and external `ActorSelection` |
| Ready queue | None (deliver from front of queue) | `ManualExecutor<C>` (kernel `dispatch/manual_executor.rs`): FIFO `LockCell<VecDeque<ManualTask<C>>>` where `ManualTask<C>` is `Run(MailboxRun<C>)` or `Envelope(Envelope)` (from boundary or rejected by closed mailbox). Parameterized by `C` to match `Mailbox<C>` (11.11.4 back-reference); Stage 3 instantiates only `ManualExecutor<ActorCell>` |
| `ActorRef` target | `boundary: Arc<dyn ShardBoundary>` | `endpoint: Endpoint`, where `pub(crate) enum Endpoint { Mailbox(Arc<Mailbox<ActorCell>>), Boundary(Arc<dyn ShardBoundary>) }` (tentative name from §3.4 kept). Equality and hashing stay id + generation only |
| `tell` | `post` to boundary, or to `ShardQueue` from inside executor | For `Mailbox`: `Mailbox::send` enqueues inside gate and calls `register_for_execution` (pushing `Run` to `ManualExecutor` if it wins). Does not call `Envelope::new`; enqueues only message and sender without cloning recipient handle (Condition 1; splits out current `Envelope::new(self.clone(), …)`). If rejected (closed or bounded full), only then clones recipient handle and pushes `Envelope` to `ManualExecutor`, which routes it through existing dead-letter rules ("Undelivered envelopes" below; count in 11.11.7). For `Boundary`: unchanged via `Envelope::new` |
| `Envelope` | Recipient, message, sender | Recipient becomes `Option<ActorRef>`, present only across boundaries (`Envelope::new`) and when rejected back to executor; omitted inside mailboxes (mailbox is the recipient, matching Pekko `Envelope` having only message and sender). Serves Condition 1 (11.11.5 below) |
| Executor table | `cells: Vec<ActorCell>` and parallel per-actor maps | `actors: BTreeMap<(u64, u32), ActorEntry>` keyed by id and generation. `ActorCell` itself lives inside the mailbox rather than `ActorEntry` (11.11.3 below) |
| Removed | — | Delete `ShardQueue` (pulled forward from §6 Stage 8; unused in Stage 3 and would trigger `dead_code`). Tidying `ShardBoundary` stays in Stage 8 |

**Undelivered envelopes**: Currently, envelopes for stopped actors are also enqueued to the boundary or `ShardQueue` and routed
to dead letters when `Executor::deliver` finds no cell. Stage 3 keeps the same delivery timing so dead-letter subscribers do
not receive notifications before `run_until_idle` on the sender's thread. Mailboxes hold no back-reference to dead letters
(Condition 2).

**`run_one` and `run_until_idle`** (§3.9): Both first pull at most 1 item from the boundary and append it to the back of the
`ManualTask` queue (matching current "pull 1 from boundary before delivering" so the queue is not starved even under continuous
boundary traffic), then pop from the front:

- `run_one`: runs `Run` with `throughput = 1` and returns `true` once 1 normal message is delivered; if a run handles only
  system messages or is empty (§3.10 stale read), continues to the next task; delivers (or dead-letters) 1 `Envelope` and
  returns `true`; returns `false` when the queue is empty
- `run_until_idle`: runs `Run` with configured `throughput` (default 5 for manual dispatcher, matching Pekko
  `reference.conf:622`) until both boundary and queue are empty
- Rewrite rustdoc of `ActorSystem::run_one` and `WeakActorSystem::run_one` per §3.9

**Inter-actor ordering**: Global FIFO changes to per-mailbox FIFO plus ready-queue FIFO (in `throughput` batches). Same-sender
to same-recipient order (I9) is preserved, which is the only guarantee upstream makes (`message-delivery-reliability.md:109-130`).
The 2 Stage 3 rows from #251's audit are fixed in a dedicated red-phase commit as planned; any unlisted test failing due to
order is verified against upstream without editing tests and escalated to operations (#251's prototype used "oldest envelope
of the most recently enqueued target", which differs from Stage 3's order).

#### 11.11.2 One Run and `&mut Executor` Context (Carryovers 3 & 5, L5)

Add a context associated type to `MailboxCell` and have `invoke` return whether to continue:

```rust
pub(crate) trait MailboxCell: Send + Sized {
  /// What a run lends the cell: the executor in stage 3.
  type Env: ?Sized;
  fn invoke(&mut self, env: &mut Self::Env, mailbox: &Mailbox<Self>, envelope: Envelope) -> Next;
  fn system_invoke(&mut self, env: &mut Self::Env, mailbox: &Mailbox<Self>, message: SystemMessage);
}

pub(crate) enum Next { Continue, Yield }

impl<C: MailboxCell> MailboxRun<C> {
  /// `budget` overrides the throughput of the mailbox (`run_one` passes 1).
  pub(crate) fn run(self, env: &mut C::Env, budget: Option<Throughput>) -> RunReport<C>;
}

pub(crate) struct RunReport<C> { pub(crate) outcome: RunOutcome<C>, pub(crate) delivered: usize }
```

In Stage 3, `ActorCell::Env` is `Executor`. The executor pops a `Run` from `ManualExecutor` and drives it with itself as
context (`run.run(self, budget)`). `ActorCell::invoke` handles the `receive` portion of current `Executor::deliver` (special
message recognition, catcher, `ActorContext`, `become` frames).

**`Yield` (Stage 3 bridge, distinct from 11.6 L5)**: Today `deliver` puts the cell back in the table after `receive` before
doing post-message work for that actor: failure handling (restart/stop), `stop_and_reply`, `Kill`, `PoisonPill`, and
`finish_boundary` stops and `ChildTerminated` notifications. All assume the cell is in the table (since `stop_with_sender`
skips running cells). In Stage 3, the run holds the cell, so `invoke` cannot run those directly. Instead, `invoke` returns
`Yield` and records the follow-up in `ActorEntry::after_run`. The run stops taking further normal messages (ending like
exhausted throughput: §3.5 steps 4–6, draining pending system messages first; Quint `yieldRun`), and after `run` returns with
the cell back in the mailbox, the executor performs the recorded work. Normal deliveries with no follow-up return `Continue`
up to `throughput`. Once Stage 4 moves these to system messages handled inside the run, `Yield` is removed.

`after_run` has 3 variants:

```rust
/// What a run left for the executor, to do once the run has returned (11.11.2).
enum AfterRun {
  /// `receive` failed under the catcher. `message` is the cause, `sender` the
  /// sender of the failed message, which `apply_failure` hands to the hooks as
  /// `sender()` (its `original_sender`).
  Failed { message: String, sender: ActorRef },
  /// `Kill`: the parent decides for a killed child (`handle_kill`).
  Kill,
  /// A stop: by `stop_and_reply`, or by `PoisonPill`. `sender` is the sender
  /// of the failed message when the message also failed, as today.
  Stop { sender: Option<ActorRef> },
}
```

`invoke` chooses `Next` and `after_run` by the table below (higher rows take precedence), mirroring current `deliver`
branches and timing:

| Message and Outcome | `Next` | `after_run` | Current `deliver` |
|:---|:---|:---|:---|
| `Kill` | `Yield` | `Kill` (does not call `receive`; suspends like failure handling below) | `handle_kill` |
| `PoisonPill` | `Yield` | `Stop { sender: None }` (does not call `receive`) | `stop_at_boundary` |
| Failed and actor has registered `stop_and_reply` | `Yield` | `Stop { sender: Some(original_sender) }` (stop beats failure; does not call `apply_failure`) | `deferred_stop` in `Failed` branch |
| Failed | `Yield` | `Failed { message, sender }` | `apply_failure` |
| Succeeded and actor has registered `stop_and_reply` | `Yield` | `Stop { sender: None }` | `self.stop` in `Completed` branch |
| Succeeded with executor boundary work pending | `Yield` | None | Per-message `finish_boundary` |
| Succeeded with nothing pending | `Continue` | None | `finish_boundary` is a no-op |

"Boundary work pending" means that after `invoke` exits its frame (`exit_frame`), at least one of `pending_stops`,
`pending_decider_failures`, or `pending_child_terminated` is non-empty (when all 3 are empty, `finish_boundary` is a no-op).
Thus `Continue` matches exactly when `finish_boundary` does nothing, so `context.stop` called in `receive` still takes effect
before the next message: even with `throughput = 5` and 4 messages queued behind a message that stops another actor, message
2 runs after that target has stopped.

Messages recognized by `invoke` are `Kill`, `PoisonPill`, and DeathWatch notifications (`Arc<PendingTermination>`). Stale
notifications absent from the executor table are skipped with `Continue` but still counted in `delivered` (current `run_one`
returns `true` for them). `ActorSelectionMessage` and `StopDeadLetterListener` traverse the boundary and stay on
`ManualTask::Envelope`.

Messages queued behind `Kill` and `PoisonPill` are not processed in the same run (since `Yield` ends it): after `Kill`, they
wait for parent decision (default decider `Stop` drains them to dead letters on `close`); after `PoisonPill`, `close` drains
them to dead letters. Both match current behavior.

At most one `after_run` arises per run because `Yield` stops further normal messages, so a single `Option` suffices. Overlap
between failure and stop within one message is resolved by `invoke` per the table above. System message failures (below)
record only when `after_run` is empty (if `Failed` or `Kill` is already present, later failures are ignored as in upstream
`isFailed`; if `Stop` is present, stop wins).

**Executor work after `run` returns**: Before taking the next `ManualTask`, the executor runs in order:

1. `take` the actor's `after_run`
2. Run `handle_kill` for `Kill`, `apply_failure` for `Failed`, or `stop_with_sender` for `Stop`, taking the cell via
   `try_take_cell` (must succeed since `run` returned; panic like I1 if absent)
3. For `Kill` and `Failed`, if the mailbox is still open after applying the decision, send 1 `Resume` system message
   ("Failure handling" below)
4. Call `finish_boundary` unconditionally (matching end of current `deliver`)

**Failure handling (with catcher; upstream `NonFatal`)**: Upstream `ActorCell.invoke` (`ActorCell.scala:568-581`) catches
`NonFatal` per message and calls `handleInvokeFailure` (`FaultHandling.scala:215-234`), which suspends the actor and sends
`Failed` to its parent so no normal messages run until the parent's system message (`Resume`, `Recreate`, `Stop`) arrives.
Stage 3 adopts the same shape:

- `ActorCell::invoke` wraps `receive` in the catcher as today; on failure, suspends its own mailbox (inside the run, obeying
  I4, via Stage 2's `Suspend` hook) and returns `Yield`. Because it is suspended, end-of-run re-reservation will not win on
  normal messages alone (Quint `failInvoke`)
- After `run` returns, the executor applies the parent's decision via `apply_failure` (`Restart`, `Stop`, all-for-one, or
  parent failure on decider panic). If the failed actor's mailbox is still open afterward, it sends 1 `Resume` system message
  (`Mailbox::system_enqueue` + schedule; Quint `decide`). Sent after `Restart` or when the child survives an escalated parent
  failure; not sent if `Stop` closed it. (Upstream lifts suspend via parent `Resume`, `finishRecreate`'s `resumeNonRecursive`,
  or `faultResume`'s `resumeChildren`; fraktor's `Directive` has only `Restart` and `Stop`)
- Although Stage 3 applies decisions synchronously right after `run` returns (so suspend only guards the remainder of the run
  and pre-decision reservations), keeping the exact Quint `failInvoke` + `decide` shape avoids rewriting it when Stage 4 moves
  decisions to system messages. Each failure adds 1 run for `Resume` (failures are rare and excluded from speed reports)
- System messages are also wrapped per message in the catcher (upstream `systemInvoke` `invokeAll`). On failure, keep that
  message's mailbox effect (counter changes precede user code), suspend as above, record `Failed` if `after_run` is empty,
  and keep draining remaining system messages (Quint `failSystem`). `post_stop` failures during `Terminate` (Stage 4a) only
  publish as in current `run_post_stop` and termination proceeds to completion (upstream `finishTerminate`). Stage 3 only sends
  `Resume`, which runs no user code, so this path activates in Stage 4
- Even if an actor fails on every message, only 1 failure occurs per run (`Yield`), followed by parent decision; `RestartLimit`
  caps restarts and turns excess into `Stop`, so `run_until_idle` always terminates

Rejected alternatives:

- Force `throughput = 1` on manual dispatcher in Stage 3: preserves post-work timing but violates §3.9's owner correction
  (up to `throughput` N per run) until Stage 4
- Have `invoke` pass `&mut ActorCell` to executor for post-work: would rewrite `apply_failure`, `stop`, `restart_cell`, and
  all-for-one only to rewrite them again for system messages in Stage 4
- Skip suspending on failure and rely on synchronous decision: indistinguishable in Stage 3, but diverges from Quint
  `failInvoke` and leaves the "next message runs before parent decision" bug (re-review high 2) when Stage 4 moves to system
  messages

**`RunReport::delivered` (carryover 5)**: tells `run_one` whether a normal message was delivered.

**Unwinding (no catcher; upstream `fatal`; §11.6 L5 and carryover 2)**: Without a catcher, panics in `receive`, system
messages, lifecycle hooks, or function ref handlers unwind out, matching upstream uncaught fatal exceptions. Upstream's
`Mailbox.run` `finally` calls `setAsIdle` and reschedules, while the uncaught exception handler terminates the system (or JVM
if `jvm-exit-on-fatal-error` is enabled) with no recovery promised. Stage 3 matches this:

1. The mailbox guard (`MailboxRun::run`) mirrors upstream `finally`: restore cell (or drop outside lock if closed; carryover 1),
   re-set system message flag if queue is non-empty (preventing stranded system messages on mid-drain panic), clear `scheduled`
   bit (`set_as_idle`), re-check reservation, and push `Run` to `ManualExecutor` via `Weak::upgrade` if won (unwind path
   only). The mailbox preserves I2, I3, and I11 regardless of what follows (Quint `panicInvoke`, `panicSystem`)
2. The executor treats the panic as fatal. Funnel `ActorSystem` and `WeakActorSystem` executor borrows through one closure
   helper that sets a clean-return flag only on normal exit. If the lock releases without the flag (unwinding), mark the
   executor `fatal` and clear `running` and `boundary_active` without running user code (stash extracted `ActorRef`s to drop
   during shutdown rather than running user `Drop` during unwind). The panic still propagates to the caller (`run_until_idle`, etc.)
3. The next call entering a `fatal` executor first terminates the system (`stop_all`, matching upstream handler `terminate()`),
   then behaves like any terminated system (`run_until_idle` is a no-op, spawning rejected). `ActorSystem::drop` still calls
   `stop_all`, ensuring cleanup even without another call (Condition 4). Unlike upstream's handler calling `terminate()` at
   fatal time, Stage 3 defers termination until the next call because the executor cannot be safely invoked during unwind and
   the manual executor has no background handler thread. Stage 5's design will specify which thread/call drives termination on
   pool threads

Under this shape, a mailbox rescheduled by the guard never runs again (the system terminates first), preventing delivery from
continuing with stalled pending stops or decider failures (re-review high 2 item 1) and preventing infinite panic loops in
`run_until_idle` (high 2 item 2). Messages and system messages lost to panic are counted in Quint as `lostToFatal` and
`sysLostToFatal`, not processed (making loss explicit in I8 and I12).

Stage 5 pool threads follow the same rule: a panic unwinding a thread terminates the system (matching upstream). An earlier
draft rejected "do not reuse a catcher-less system after panic" on the grounds that one dying pool thread shouldn't stop other
mailboxes, but upstream terminates the system on fatal too, so that objection added an unpromised guarantee and is withdrawn.

Difference from today: today a system can continue after an uncaught panic with that actor's cell lost; from Stage 3, the next
call terminates the system. No existing test continues using a catcher-less system after panic (verified 2026-11-27 via
`grep -rn catch_unwind crates/`: all tests wrapping `run_until_idle` in `catch_unwind` have a catcher and assert no panic
escapes).

**Start of run (carryover 1)**: `run` checks `is_closed()` before taking the cell; if closed, skips processing and runs only
§3.5 steps 5–6 (reservation on a closed mailbox always loses, returning `Idle`).

#### 11.11.3 Consolidating Per-Actor State (Owner Audit, #278 Item 4)

Currently `Executor` stores per-actor facts across parallel maps keyed by actor. Stage 3 consolidates them into `ActorEntry`:

```rust
struct ActorEntry {
  mailbox: Arc<Mailbox<ActorCell>>,            // the actor's mailbox; the cell lives inside it
  stash: Vec<(u64, Envelope)>,                 // was Executor::stashes
  capacities: (CapacityLimit, CapacityLimit),  // was Executor::actor_capacities
  supervision: ParentEntry,                    // was Executor::parents (strategy, children, stopping)
  deferred_replies: Vec<DeferredReply>,        // was Executor::deferred_replies
  after_run: Option<AfterRun>,                 // what a Yield left (11.11.2)
}
```

- Stored in `BTreeMap<(u64, u32), ActorEntry>` keyed by `ActorRef` id and generation, eliminating almost all linear scans
  (`cells.iter().position`, helping S5–S7). `ActorRef` points directly to the mailbox via `Endpoint`
- Preserves "running cell is absent from table": `Mailbox::try_take_cell` returns `None` while the actor is running (cell held
  by run or outer frame), matching `cells.iter().position` returning `None`. The entry stays in the map until stopped (so
  `is_live` no longer needs to inspect `running`)
- Child iteration follows map order (id order = creation order), whereas current `Vec` pushes cells back on delivery and
  shuffles order. Any test relying on that order is handled per 11.11.1 "Inter-actor ordering"
- Not consolidated: pairwise relationship tables (`watchers`, `watch_messages`, `pending_terminations`, `function_refs`,
  `function_parents`, `function_watching`, `user_children`), where one side may be a function ref or foreign handle without an
  entry. Upstream keeps these in cell DeathWatch (`watching`, `watchedBy`), so they move into cells in Stage 4c
- Moving `ActorEntry` inside `ActorCell` (closer to upstream `ActorCell`) is not done in Stage 3 because the executor reads
  and writes `stash` etc. during `receive` while the run holds the cell; they move into the cell in Stage 4 once context
  borrows its own cell (§6 Stage 4)

#### 11.11.4 Type Visibility and Mailbox Back-References (Carryover 4, Condition 2)

- Return `Mailbox`, `MailboxCell`, `MailboxRun`, `RunOutcome`, and `SystemMessage` to `pub(crate)` (made `pub` in Stage 2 only
  to avoid unused `dead_code` warnings; §11.10). Keep `MessageQueue`, `MessageQueueFactory`, the 4 queues, `RunLimits`,
  `Throughput`, `ThroughputDeadline`, `MessagePriority`, and `ClassifiedEnvelope` `pub` as adaptor ports
- Do not create the non-generic adaptor-facing `MailboxRun` in Stage 3: Stage 3's `run` takes `&mut Executor`, so adaptors
  cannot call it yet. Build it alongside `TaskExecutor` in Stage 5 (wrapping `Arc<Mailbox<ActorCell>>` once Stage 4 settles
  context). Carryover 4's de-genericization moves to Stage 5 for this reason
- Mailbox holds only one outward edge: `Weak<ManualExecutor<C>>` (Condition 2; parameterized by `C` matching `Mailbox<C>`,
  only `C = ActorCell` used in Stage 3; 11.11.1), used for both submitting `Run` and forwarding undelivered envelopes. If
  `upgrade` fails (system gone), drop without pushing. No edges to system or dead letters. Since #101 a mailbox on a pool
  also keeps an `ExecutorLink` until it closes (the exception to Condition 2 that the owner approved on 2026-12-26)
- Keep Stage 2's `Mailbox::new` and `Mailbox::sharing` without back-references for Stage 2 unit tests; actor mailboxes use a
  separate constructor taking the back-reference
- For `Mailbox` targets, the `ask` driver key (currently boundary address) upgrades `Weak<ManualExecutor>` to read the system
  key (same boundary address). Same-system check (currently `shares_boundary_with`) compares `Weak::as_ptr` (no atomics)
- Add `enqueue_first` (default returning unsupported) to `MessageQueue`, implemented by kernel `UnboundedQueue`, for
  `unstash_all` to replace `ShardQueue::prepend_locally` (Pekko `DequeBasedMessageQueue.enqueueFirst`)

#### 11.11.5 Stopping and Release (Carryover 1, Conditions 3 & 4)

Every actor has a strong cycle `Arc<Mailbox>` → cell → `self_ref` (`ActorRef`) → `Arc<Mailbox>`, plus references from queued
envelope senders, behavior-held `ActorRef`s, the executor table, and `ManualExecutor`'s queue. Broken as follows:

| Point | Action |
|:---|:---|
| Actor stop (`stop_with_sender`, preserving order) | Take cell via `try_take_cell` and run `post_stop` (matches `cells.remove`). Call `Mailbox::close` at the current `queued_to_dead_letters` point and route returned normal messages to dead letters (Condition 3; convert `PendingTermination` to `Terminated` as today). Remove any queued `Run` for this mailbox from `ManualExecutor` (Quint `closeOutside` below). Remove entry from map and drop cell and entry outside all locks (I16) |
| End of run (guard) | If closed, do not restore cell; drop outside lock (does not occur in Stage 3 since stops run outside runs, but enforces Stage 4a's §11.6 L3 in types ahead of time) |
| System shutdown (`stop_all`) | Close all mailboxes, take and drop cells, clear `ManualExecutor` queue; boundary handling unchanged. Post-panic shutdown (11.11.2 unwind step 3) also uses this path |

**Stopping when cell cannot be taken (running actor)**: All Stage 3 stops run outside runs. Stops requested while running
(`context.stop`, `stop_and_reply` follow-up, decider failure stop) queue into `pending_stops` as today and run in
`finish_boundary`, which runs only when active frames are empty — i.e., after `run` returns and restores the cell (11.11.2
step 4). Self-stop runs as `after_run` `Stop` at the same point. `complete_child_stops_of` leaves running children for
`finish_boundary` as today.

Therefore `stop_with_sender` seeing `None` from `try_take_cell` happens only if that rule is broken, and panics like I1
(dropping the stop would lose name release and watcher `Terminated`, and blocking would deadlock single-threaded). Quint's
`closeOutside` closing only when all workers are `Free` models this rule (negative control `CloseDuringRun`). In Stage 4a,
stops become `Terminate` system messages executed inside the actor's own run, removing this rule.

If external callers keep holding an `ActorRef`, the empty closed mailbox shell remains while its contents are freed. Condition
4 tests obtain a `Weak` to the mailbox via `cfg(test)` and verify: (a) after stopping the actor, dropping handles, and calling
`run_until_idle`, `upgrade` fails; (b) after shutting down a system with mutually-referencing actors and queued messages, all
`upgrade`s fail.

#### 11.11.6 Testkit Waiting (`WakeSignal`)

- Add port `WakeSignal: Send + Sync` in kernel `dispatch/wake_signal.rs` with `notify(&self)` and `wait(&self, max) -> bool`.
  `notify` sets a flag and wakes waiters; `wait` waits until the flag is set or timeout expires and clears it (never losing a
  `notify` preceding `wait`)
- `ManualExecutor` calls `notify` when the queue transitions from empty to non-empty (not on every push). `FunctionBoundary`
  calls `notify` after running its handler (when a message reaches a test actor; §3.6)
- Receive the signal from the boundary passed to `ActorSystem::new(name, boundary)` by adding a defaulted method
  `wake_signal(&self) -> Option<Arc<dyn WakeSignal>>` (default `None`) to `ShardBoundary`. Adaptor `ChannelBoundary` creates
  and returns `CondvarSignal` (`WakeSignal` implementation) and notifies it in `post`, unifying boundary arrivals, ready-queue
  work, and test-actor deliveries behind one wait without adding arguments to `ActorSystem::new` (existing tests and testkit
  construct `ActorSystem::new(name, ChannelBoundary)` and receive signaling unchanged)
- `await_envelope(max)`: returns `true` immediately if boundary or queue has work. If a signal exists, loops `wait(remaining)`
  and re-checks until deadline (`now + max`), returning `true` if work appears or `false` on deadline. Spurious wakes from
  unrelated work loop with remaining time rather than returning `false` early (preventing testkit `expect_msg` from timing out
  prematurely). Boundaries without a signal (custom test boundaries) fall back to `poll_within(max)`. Testkit `await_one`
  call sites stay unchanged
- Verification: unit test where another thread sends after 50 ms and `await_envelope(5s)` returns promptly (otherwise waits 5 s),
  plus reporting testkit `expect_msg` wait latency distribution (send to receive)
#### 11.11.7 Invariants and Quint

Ownership model revision conditions (§3.4):

| Condition | Stage 3 Shape | Verification |
|:---|:---|:---|
| 1 | Counts in "Condition 1 counts" below: satisfied on delivered paths, and exceeded on rejected paths (closed or bounded full) | "Condition 1 counting" below |
| 2 | Only the single `Weak<ManualExecutor<C>>` in 11.11.4 | Inspected in types |
| 3 | Drain what `close` returns to dead letters on stop in 11.11.5 | Existing stash and dead-letter tests plus 11.11.5 (b) |
| 4 | 11.11.5 | 11.11.5 (a) and (b) |

**Condition 1 counts**: Revision Condition 1 requires two things: (1-1) do not clone the mailbox `Arc` per message handled;
clone it at most once per scheduling transition (`idle` to `scheduled`), and keep sender handle cloning into `Envelope` within
the current `ActorRef` clone count; (1-2) atomic operations per message must not exceed the current baseline (4 `Arc` clones
across recipient and sender handles). The verification column in §3.4 counted Stage 3 as "2 for sender handle (`path` and
`mailbox`) plus 1 for scheduling, totaling 3" (owner-decided wording). We do not alter that count. An earlier draft added the
back-reference `Weak::upgrade` and rewrote it as "worst case 4", which is withdrawn because a stage design must not overwrite
approved counting rules. Here we separate `Arc` clones (counted by 1-1 and §3.4's "totaling 3") from atomic operations
(counted by 1-2: clones plus strong-refcount increments from `upgrade`). Counts measure per-message increments only (drop
decrements match the baseline 4-for-4 and are omitted from comparison).

| Path | Sender Handle | Recipient Handle | Scheduling `MailboxRun` | Back-Ref `upgrade` | `Arc` Clones | Atomic Ops |
|:---|:---|:---|:---|:---|:---|:---|
| Current (`main`), all paths | 2 | 2 | — | — | 4 | 4 |
| Delivered, sender does not win scheduling (recipient running or scheduled: S1 batch send, S2/S3 self-send) | 2 | 0 | 0 | 0 | 2 | 2 |
| Delivered, sender wins scheduling (recipient idle: S4 ping-pong, testkit external 1-msg + `run_one`) | 2 | 0 | 1 | 1 | 3 | 4 |
| Delivered through a pool, sender wins scheduling | 2 | 0 | 1 (moves into the executor) | 0 (the mailbox knows its executor) | 3 | 3 |
| End-of-run re-reservation (`RunOutcome::Again`), driven by hand | — | — | 0 (moves `MailboxRun`) | 0 (driver holds `ManualExecutor`) | 0 | 0 |
| End-of-run re-reservation (`MailboxRun::leave_idle`) on a pool | — | — | 0 (moves `MailboxRun` into the executor) | 0 (the mailbox knows its executor) | 0 | 0 |
| Rejected (closed or bounded full) | 2 | 2 (`Envelope` forwarded to executor needs recipient) | 0 | 1 | 4 | 5 |

Effect of driving mode: counts depend on whether the sender wins scheduling, not on `run_until_idle` vs `run_one`. In a
system driven by hand, end-of-run re-reservation moves `MailboxRun` without cloning under either of the two. An actor
continuously sending to itself under `run_one` (throughput 1, S3) costs 2 per message; testkit sending 1 external message
then calling `run_one` finds the recipient idle every time and costs 4 atomic ops. Condition 1-1 ("do not clone mailbox
`Arc` per message") holds because the sender winning scheduling corresponds to "once per reservation."

On a pool, end-of-run re-reservation moves the mailbox handle into the executor again. A refusal gives the task back, so no
clone is kept for it (#2480), and a message of a long batch costs 2 clones and 2 atomic ops.

The two rows for a pool leave out the handles of the `ExecutorLink`. The numbers since #101 below count them.

Verdict:

- Delivered paths satisfy Condition 1: at most 3 `Arc` clones (matching §3.4 "totaling 3") and at
  most 4 atomic ops (within current 4)
- A send that wins scheduling through a pool satisfies Condition 1 as well: 3 `Arc` clones and 3 atomic ops (see the
  numbers since #101 below). The clones are the sender's handle, the mailbox `Arc` once for the reservation, and the
  `ExecutorLink` once for the hand-over. The thread that runs the mailbox takes the mailbox's own `ExecutorLink` out of its
  slot and puts it back before the mailbox becomes idle, which counts nothing. #2480 brought the path there in two steps,
  from 4 clones and 5 atomic ops to 4 and 4, and then to 3 and 3. The handle of the `MailboxRun` moves into the executor as
  the mailbox itself, as in Pekko (`Dispatcher.scala:146-171`). A refused task gives its run up itself
- Rejected paths do not satisfy Condition 1: 4 `Arc` clones (cloning recipient handle clones mailbox `Arc` per message,
  violating 1-1) and 5 atomic ops (exceeding current 4 by 1, violating 1-2). Reason: keeping dead-letter delivery timing
  identical to today (11.11.1) attaches the recipient and forwards to the executor, which requires `upgrade` on the `Weak`
  back-reference (Condition 2)
- Per the decision doc, operations reports these counts and reasons to the owner via the reviewer, noting 2 fixes not taken
  in Stage 3:
  - Move `path` into `Mailbox` (making `ActorRef` id + generation + endpoint): delivered becomes 1–3 and rejected becomes 3,
    but storing `path` in `Mailbox<C>` broadly changes Stage 2 types and unit tests
  - Publish rejected messages to dead letters on the sender's thread: 4 `Arc` clones (2 sender + 2 `DeadLetter` recipient),
    4 atomic ops, 0 `upgrade` — satisfies 1-2, violates 1-1 via recipient endpoint clone (recorded for owner). An earlier
    draft's "becomes 2" failed to count upstream `DeadLetter(message, sender, receiver)` holding the recipient handle (#286,
    operational decision 2026-11-27). Upstream `DeadLetterMailbox` also publishes on the sender's thread, but subscribers
    would observe dead letters before `run_until_idle`, shifting current timing; requires auditing tests relying on timing first

  The 4 / 4 / 0 `upgrade` numbers above are scoped counts (clarified in PR #295 review): they count only the instrumented
  sites (`ActorRef`/`Endpoint` clones, scheduling, `Mailbox::executor` `upgrade`) from `tell` through finishing dead-letter
  delivery on the sender's thread with no subscribers. Subsequent `EventStream` publishing is excluded: publishing adds a
  weak-table `upgrade` (`EventStreamBusWeak::publish`), per-subscriber handle clones, and a dead-letters handle clone when
  wrapping `SuppressedDeadLetter`. Those already existed on the publish side under executor-driven delivery and are read
  separately per publish rather than as a cap on the rejected path.

**Counts since #101**: an `ActorRef` is one `Arc` to an immutable core, and the sender of a message that nobody sent is a
handle without a core. The table above keeps the counts that Stage 3 was approved with. The gate now expects these:

| Path | `Arc` clones, with a sender | `Arc` clones, without one | Back-ref `upgrade` |
|:---|:---|:---|:---|
| Delivered, sender does not win scheduling | 1 | 0 | 0 |
| Delivered, sender wins scheduling, driven by hand | 2 | 1 | 1 |
| Delivered, sender wins scheduling through a pool | 3 (1 for the `ExecutorLink`) | 2 (1 for the `ExecutorLink`) | 0 |
| One more message of a batch through a pool, at throughput 5 | 1.2 (0.2 for the `ExecutorLink`) | 0.2 | 0 |
| Rejected, published on the sender's thread | 2 | 2 | 0 |

A rejected message clones its recipient for the `DeadLetter`. When it has no sender, it clones the dead letters too, which
the `DeadLetter` names instead (`AbstractDispatcher.scala:51`).

**Condition 1 counting**: kernel `sync::Arc` aliases standard `Arc` (or `portable_atomic_util::Arc` without CAS) and has no
built-in clone counter, and reading `strong_count` misses temporary clones dropped beforehand. Without placing test counters
in production code (#985), Rust verifies via 2 mechanisms while Quint maintains the table upper bounds:

- Confine clone sites: keep `Arc<Mailbox<ActorCell>>` private inside `Endpoint`, `MailboxRun`, and
  `ActorEntry`; permit clones only in manual `Endpoint::clone` (1 line per variant), in `Mailbox::try_schedule`
  (1 scheduling site), of the `ExecutorLink` in `Mailbox::link` (each hand-over), and in `Mailbox::enter_slot` (only when a timer is due or a ticket is parked at the end of a run). The first hand-over to a pool makes one more, once in the life of a mailbox. Creation clones (into map and `ActorRef`) happen outside the
  send/receive window
- The counts are those of the sites listed here, not of every atomic operation. They leave out what a ticket holds besides
  the mailbox (the `Weak` handle of the system, which the worker upgrades, and the handles of the slot and of its
  executor) and the mailbox handle of a run on the calling-thread dispatcher (`run_on_calling_thread`)
- Rust (per-message counts): `scripts/condition_one_coverage.py` runs kernel tests (`kernel/tests/ownership.rs`) built with
  `-C instrument-coverage` at N = 1,000 and N = 2,000 and divides the execution-count delta by 1,000 (setup/teardown cancels
  out). Counts (a) the clone of the core in `ActorRef::clone` (1 `Arc`), (b)
  `Endpoint::clone` (split by `Mailbox`, `Boundary` variants, `Routed`; only a change to a shared handle makes one), (c) `MailboxRun` clone on scheduling, (d) `ExecutorLink` clone in `Mailbox::link` and `Mailbox::enter_slot` (#101, #2480), and (e) back-reference `upgrade` (`Mailbox::executor`). Lock acquisitions
  (`LockCell::with`) are reported for visibility only, not gated. Run in CI job `condition-one-coverage` against the
  table above, capturing temporary clones too
- Rust (retained refs): the same test checks `strong_count` after send, inside `receive`, and at idle to verify queued
  envelopes carry no recipient, an active run holds 1 mailbox ref, and no clones leak
- Quint: `crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt` models per-path steps (lose scheduling, win scheduling,
  win scheduling on a pool, rejected) for a message with a sender and without one, and the table bounds (`withinTheTable`, `releasedAtTheEnd`).
  `scripts/quint_condition_one_mutants.py` confirms 5 mutations (extra temp clone, retained recipient, double back-ref
  `upgrade`, back-ref `upgrade` on a pool, dead letters held for a missing sender) produce counterexamples in CI `quint` specs;
  the model checks table bounds while the Rust coverage test ties them to code
- Test rows cover S1 (batch external send + `run_until_idle`), S3 (self-send + `run_one`), testkit (1 external send per
  `run_one`), S4 (2-actor ping-pong), a pool (1 external send per task of the executor), a batch through a pool (N external
  sends, then every task), rejected (N sends to stopped actor), and rejected to default dead-letter listener. S1, testkit and
  rejected also run without a sender

In Stage 3, I1 is upheld by single-threaded execution and the coarse lock, panicking if cell cannot be taken. I16 is upheld
by taking the cell before `receive` and dropping outside locks. I9 is verified by P5 below.

Added Stage 3 transitions to `mailbox_scheduling.qnt` (until Stage 4a, when `closeOutside` is removed after stops become
`Terminate` system messages):

| Action | Corresponding Implementation | Invariants Preserved |
|:---|:---|:---|
| `closeOutside` | Synchronous executor stop and system shutdown (`stop_all`, including post-panic shutdown). Closes only when no run holds the mailbox (coarse lock + deferring running-actor stops; 11.11.5) and removes queued `Run` from `ManualExecutor`. Selected from `outside` alongside `control` (11.11.10) | `noInvokeAfterClose`, `submittedWithWorkOrStaleRead` (I13 unchanged) |
| `yieldRun` | `Yield` in 11.11.2 | All (`noStrandedMessage` via end-of-run re-reservation) |
| `failInvoke` (existing), `failSystem` | 11.11.2 "Failure handling": caught failures suspend and await parent decision; system message failure keeps its effect and continues draining | `settledMeansIdle` (not settled until parent decides), `systemMessagesConserved` |
| `panicInvoke`, `panicSystem` | 11.11.2 unwind (no catcher, upstream fatal): guard restores cell, re-sets flag, clears bit, reschedules; message is lost (`lostToFatal`, `sysLostToFatal`) and system owes shutdown (`fatal`) | `scheduledMatchesTheRun`, `noHiddenSystemMessage`, `noStrandedMessage`, `messagesConserved`, `systemMessagesConserved`, `lossOnlyWhenFatal` |

I14 (`settledMeansIdle`) was restored without exceptions. An earlier draft allowed suspend whenever any system message had
been lost to an uncaught panic (ghost `panickedSystemMessages`), which never decremented regardless of message kind and
exempted the mailbox from suspend checks for life — letting lost `Resume` (permanently suspended) and lost `Terminate`
(never stops) slip past I14 and I12 (re-review high 1). The fixed form splits into upstream's 2 cases:

- With catcher (`NonFatal`): failures are `failInvoke` and `failSystem`, both suspending and awaiting parent decision
  (`pendingDecision`). Not settled until decided, so no exception is needed and system message effects are never lost
- Without catcher (`fatal`): upstream terminates the system with no recovery promised. The spec counts lost messages in
  `lostToFatal` / `sysLostToFatal` (included in I8/I12 conservation) and sets `fatal`. Because `settled` requires post-fatal
  shutdown (closed), I14 makes no claim between fatal and close; `closeOutside` models system termination, and
  `lossOnlyWhenFatal` verifies no non-fatal transition loses messages

Because the spec has no executor-call boundary, traces may let another worker pick up a guard-rescheduled mailbox after
`panicInvoke`/`panicSystem` before `closeOutside` runs; in implementation, the next call terminates the system first so the
mailbox never runs again (11.11.2 unwind step 3). Invariants still hold (`settled` stays false until closed, losses are
counted), so this is an abstraction gap rather than unsoundness; Stage 5 will consider modeling executor state.

The trace `quint run` found against exception-free I14 in the prior draft (lost `Resume` leaving suspend) still happens, but
only post-fatal before shutdown, which is not `settled` (`fatalPanicOwesTheTerminationTest`).

Added 6 negative controls (verified on every `quint test` via `run`s starting from `initWith(<fault>)`):

| Mode | Fault | Violated Invariant | Verifying `run` |
|:---|:---|:---|:---|
| `CloseDuringRun` | Close from outside while a run holds the cell | `noInvokeAfterClose` | `closeDuringRunInvokesAClosedActorTest` (fixed: `closeOutsideWaitsForTheRunTest`) |
| `KeepQueuedRun` | Leave queued `Run` in queue on external close | `submittedWithWorkOrStaleRead` | `keepQueuedRunSubmitsAClosedMailboxTest` (fixed: `closeOutsideTakesTheWaitingRunTest`) |
| `PanicKeepsScheduled` | Restore cell on unwind without clearing bit (Stage 2 guard) | `scheduledMatchesTheRun` | `panicKeepsTheBitAndStrandsTheMailboxTest` (fixed: `panicInReceiveReschedulesTheRestTest`) |
| `PanicDropsSysFlag` (removed with the flag in #2439) | Do not re-set flag on mid-drain unwind | `noHiddenSystemMessage` | `panicDropsTheFlagAndHidesASystemMessageTest` (fixed: `panicInTheDrainRaisesTheFlagAgainTest`) |
| `PanicAsRecoverable` | Continue as normal after uncaught panic (prior draft; owes no shutdown) | `settledMeansIdle`, `lossOnlyWhenFatal` | `panicAsRecoverableLosesAResumeTest` (fixed: `fatalPanicOwesTheTerminationTest`) |
| `SilentSystemFailure` | Drop caught system message failure without effect, suspend, or parent notification | `settledMeansIdle` | `silentSystemFailureLeavesTheActorSuspendedTest` (fixed: `failedSystemMessageAsksTheParentTest`) |

Added 7 positive `run`s in Stage 3 (including `yieldedRunReschedulesTheRestTest`, `fatalPanicOwesTheTerminationTest`,
`failedSystemMessageAsksTheParentTest`), bringing total `run`s to 38 (results in 11.11.10).

#### 11.11.8 Tests

| Category | Details |
|:---|:---|
| 2 Stage 3 rows from #251 audit | `stopping_a_parent_stops_its_child_first_and_tells_the_child_watcher` and `stopping_a_function_ref_stops_its_child_first_and_tells_both_watchers`. Today both check "child stopped first" by the arrival order of `Terminated` at 2 different watchers, which upstream does not guarantee. Instead, record a marker in the child's `post_stop` and assert it precedes `Terminated` arriving at the parent's (or function ref's) watcher — a causal order guaranteed by upstream (T1–T4). Keep assertions that both watchers receive once and `existence_confirmed` unchanged (no weakening). Committed separately before implementation |
| Stage 2 unit tests | Mechanical signature update for `MailboxCell::Env`, `Next`, and `run` arguments (`type Env = ()`, return `Continue`, `run(&mut (), None)`) without changing tested properties or assertions; separate commit from implementation. Add assertions for clearing bit, re-scheduling, and re-setting flag on unwind (`mailbox_run_test.rs`) |
| New unit tests | Condition 1 counts (every row in 11.11.7 table, including reporting 5 on rejected path), Condition 4 (a)/(b), `await_envelope` waking on signal and continuing to wait until deadline on unrelated wake, `run_one` not returning `false` on system-message-only runs, closed mailbox `Run` not taking cell, stop removing queued `Run`, unwind bit/flag |
| `Yield` and `after_run` timing (per row of 11.11.2 table) | (1) Failure: next message does not run before restart; mailbox suspends after failure and processes remainder after post-restart `Resume`. (2) `Kill`: trailing messages do not run in same run; under default decider they go to dead letters without calling `receive`. (3) `PoisonPill`: trailing messages go to dead letters. (4) Failure + `stop_and_reply`: stop wins, no restart, `post_stop` `sender()` is failed message's sender. (5) Boundary work: with `throughput = 5` and 5 messages, if message 1 stops another actor via `context.stop`, message 2 sees `is_actor_terminated`. (6) Plain messages continue up to `throughput` in one run without `Yield` |
| Uncaught panic (11.11.2 unwind) | (1) `receive` panic propagates to `run_until_idle` caller. (2) Next `run_until_idle` delivers nothing and `is_terminated` is true. (3) Condition 4 `upgrade` fails afterward. (4) Same for `pre_start` panic during spawn (outside run). (5) User type `Drop` does not run during unwind (counted by `Drop` behavior) |
| Stopping when cell cannot be taken (11.11.5) | Stopping self and another actor from `receive` both execute after `run` returns. The impossibility of `stop_with_sender` hitting a running actor is guarded by panicking on `None` from `try_take_cell` (no test triggers it because no path reaches it) |
| PBT (P5) | Exhaustive sequences of length 0–8 (plus seed-recorded random longer sequences, same pattern as Stage 2 P1 with no new dependencies) mixing 1–6 actors, external sends, sends/forwards inside `receive`, `run_one`, and `run_until_idle`. Properties: per-(sender, recipient) FIFO order (I9); every sent message is delivered once or dead-lettered (I8). No exclusions |
| Existing tests | All pass; any unlisted failure due to ordering is escalated per 11.11.1 |

#### 11.11.9 Breaking Inputs and Impact

| Category | Input | Expectation |
|:---|:---|:---|
| Concurrency | Cross-thread `tell` to manual actor while test thread waits | Enqueued in mailbox; signal wakes waiter; `ManualExecutor` queue protected by lock |
| Spawn | Sending to self or child in `pre_start` | Enqueued and scheduled; runs after outer delivery finishes (cell is inserted into mailbox only after spawn finishes; single-threaded outside `run_one`, so earlier `Run` cannot execute) |
| Stop | Sending to stopped actor, sending during `post_stop`, stopping with queued `Run` | Rejected sends route via executor to dead letters; in-progress sends drain on `close`; queued `Run` removed |
| Restart | Restart with messages remaining in queue | New instance processes remainder on same mailbox and handle (unchanged) |
| Stash | Prepending via `unstash_all`, bounded capacity calculation | Prepend via `enqueue_first`; capacity uses `number_of_messages` (replacing `count_addressed_to`) |
| Shutdown | Shutdown with queued work; sending to handle after shutdown | Queue cleared; closed mailbox rejects and drops when system is gone (matches closed boundary today) |
| Panic | Uncaught `receive` panic (upstream fatal) | 11.11.2 unwind: mailbox rescheduled, panic propagates to caller, next call terminates system |
| Failure | Caught `receive` failure, `Kill`, actor failing every time | 11.11.2 failure handling: suspend + `Yield`, parent decides after `run`, `Resume` if still open; at most 1 failure per run |
| Scale | 10,000 actors (S7) | Linear scan eliminated |
| Foreign system | `tell` to actor in another system | Enqueues directly to that system's mailbox and `ManualExecutor` (currently crosses boundary) |

Public API impact: `Mailbox` etc. become `pub(crate)` (11.11.4; no external callers); 1 defaulted method added each to
`ShardBoundary` and `MessageQueue` (existing implementors compile unchanged); `WakeSignal` becomes a public port; internal
fields only change in `ActorRef` and `Envelope`; `run_one` rustdoc rewritten; catcher-less systems terminate on the next call
after an uncaught panic (11.11.2; currently reusable, no tests rely on reuse). No impact on upstream or persisted data.

Speed: measure §7.5 S1–S7 by adding S5–S7 to Stage 1's benchmark (`tests/actor_system_send_stage1_bench.rs` and
`scripts/stage1-bench.sh`) and reporting interleaved ratios vs A (`main` before stage) and A0 (`7ecb3f5`). Non-blocking.

#### 11.11.10 Commands Run and Results (Design Time, 2026-11-26)

Records before fixes (`0be3b17`); post-fix records follow below.

| Check | Result |
|:---|:---|
| `scripts/quint-check-specs.sh` (same as CI: typecheck, 34 `run`s, `quint run` 20 steps / 10k samples) | All passed |
| `quint run --invariant=invariant` (`Fixed`, `rust` backend, 25 steps / 50k samples, 3 runs) | 0 violations on all 3 runs (max trace length 26) |
| `quint run --backend=typescript --invariant=invariant --max-steps=60 --max-samples=20000` | 0 violations (max 61 steps, seed `0x1d835d64a7e5db`). At 100k samples the `typescript` backend crashed in `getTraceStatistics` (`Math.max` stack limit) — tooling issue, not spec violation |
| `quint run` from the 4 newly added faulty modes (20 steps / 10k samples) | All 4 found violations |
| Prior 7 faulty modes (same settings) | `CheckThenAct`, `ExternalSuspend`, `LateEnqueue`, `DropSystemOnClose`, `MessagesBeforeSystem`, `ClearFlagAfterDrain` violated; `LostWakeup` and `PartialDrain` stopped triggering at 20 steps / 10k (triggered at 30 steps / 50k; on `main` spec, 20/10k hit `LostWakeup` 2/3 and `PartialDrain` 3/3) because `closeOutside` ended traces early. CI random search checks only `Fixed`, and `quint test` checks every faulty mode deterministically |
| First draft (exception-free I14) | `quint run` found violation (lost `Resume` on panic leaving suspend); initially patched with an I14 exception, later withdrawn per review high 1 (11.11.7, 11.11.11) |

After fixing independent design review findings (11.11.11; 2026-11-27, `quint 0.32.0`):

| Check | Result |
|:---|:---|
| `scripts/quint-check-specs.sh` (CI settings: typecheck, 38 `run`s, `quint run` 20 steps / 10k) | Exit 0 (`mailbox_scheduling.qnt` 38 passing, `quint run` 0 violations) |
| `quint run --invariant=invariant` (`Fixed`, `rust` backend, 20 steps / 10k, 3 runs) | 0 violations on all 3 runs; mean trace length 13.2–13.4 (`main` `7eb9d30`: 20.8; pre-fix draft: 9.8) |
| `quint run --invariant=invariant` (`Fixed`, `rust` backend, 25 steps / 50k, 3 runs) | 0 violations on all 3 runs (max 26, mean 14.7–15.0) |
| `quint run --backend=typescript --invariant=invariant --max-steps=60 --max-samples=20000` | 0 violations (max 61, mean 20.5, seed `0x5d643e5349a4f`) |
| `quint run` from all 14 faulty modes (20 steps / 10k, 3 runs each) | 12 modes violated 3/3 (including `PartialDrain`). `LostWakeup` and `SilentSystemFailure` were seed-sensitive at 20/10k (re-review observed `LostWakeup` 2/3, `SilentSystemFailure` 0/3 then 2/5), and both violated 3/3 at 30 steps / 50k. CI checks faulty modes via scripted `quint test` `run`s (`silentSystemFailureLeavesTheActorSuspendedTest`, etc.), not random search (§5.3) |

Exploration thinned in the pre-fix draft because `closeOutside` was an independent branch of `step` enabled on every open idle
state, cutting mean trace length in half (9.8). Grouping it under `outside` (1/4 alongside the 3 `control` system messages)
restored mean length to 13.3 (still below `main`'s 20.8 because traces end once sender/control budgets exhaust after close,
proportional to the extra close path in Stage 3). Deep states were also verified via 25 steps / 50k and 60-step `typescript` runs.

#### 11.11.11 Independent Design Review Findings (2026-11-26 Review of `0be3b17`)

Verdict: changes requested; overall shape (per-actor mailboxes, `ManualExecutor`, `ActorEntry`, `pub(crate)`, stop cleanup)
assessed as sound. Per-finding disposition:

| Finding | Decision | Action |
|:---|:---|:---|
| High 1: I14 exception too broad; spec omits effects of system messages lost to panic, letting lost `Resume`/`Terminate` pass I14 and I12 | Fix | Split into upstream's 2 cases (11.11.2, 11.11.7): with catcher (`NonFatal`), wrap both `receive` and system messages per message, suspend on failure, await parent decision, preserve system message effect (`failInvoke`, `failSystem`); without catcher (`fatal`), terminate system like upstream handler. Removed I14 exception and `panickedSystemMessages`, included post-fatal shutdown in `settled`, counted losses in `lostToFatal`/`sysLostToFatal` (`lossOnlyWhenFatal`), and added `PanicAsRecoverable` and `SilentSystemFailure`. Adopted review option (b) for caught failures and close to (c) for uncaught (terminating system rather than single mailbox because upstream terminates system-wide and executor cannot be safely invoked to drain dead letters during unwind). Rejected (a) (narrowing ghost to `Resume`) since it still allows silent loss on `NonFatal` |
| High 2: Guard rescheduling diverges from upstream; stale running frame blocks `finish_boundary`; repeated panics prevent `run_until_idle` from returning | Fix | (i) Funnel executor borrows through one closure helper; on unwind, clear `running` and `boundary_active` and terminate system on next call (11.11.2 unwind steps 2–3) so rescheduled mailbox never runs again. (ii) Caught failures suspend and receive `Resume` after parent decision (11.11.2 failure handling). (iii) Caught failures occur at most once per run and terminate via `RestartLimit`; uncaught panics propagate once and end the system. Deleted "unpromised as today" and withdrew prior pool-thread objection |
| High 3: `AfterRun` unspecified; priority of failure vs deferred stop, `Kill`/`PoisonPill` timing, deferring `finish_boundary` across `Continue` | Fix | Specified `AfterRun` (`Failed`, `Kill`, `Stop`), carried fields, precedence table mirroring current `deliver`, `Yield` condition (any of the 3 boundary tables non-empty, matching when `finish_boundary` does work), post-`run` order, and why single `Option` suffices in 11.11.2. Added per-row tests in 11.11.8. Not added to Quint (spec models 1 mailbox without executor tables; `yieldRun` still drains pending system messages first) |
| Medium 1: Unannounced change to Condition 1 counting; 5 on rejected path; always 4 under `run_one`; counting method unspecified | Fix (partial reject) | Restored §3.4 "totaling 3" and added per-path table separating `Arc` clones from atomic ops (11.11.7): delivered passes (<= 3 clones, <= 4 atomics), rejected exceeds (4 clones, 5 atomics); report counts, reasons, and 2 unchosen fixes to owner via reviewer. Specified counting method (confined clone sites + 4 `thread_local!` counters + `strong_count` backup) and per-row tests; clarified mailbox `tell` bypasses `Envelope::new` (11.11.1). Rejected "always 4 under `run_one`": `RunOutcome::Again` moves `MailboxRun` without cloning, so cost depends on winning scheduling (self-send S3 = 2, external 1-by-1 testkit = 4) |
| Medium 2: Random exploration of negative controls thinned, breaking §5.3 claims | Fix | Updated §5.3 to document that faulty-mode random search is manual outside CI and how to run it; fixed thinning in spec (`closeOutside` under `outside`). At 20/10k, 12 modes violate 3/3 while `LostWakeup` and `SilentSystemFailure` depend on seed (3/3 at 30/50k; 11.11.10; corrected earlier "all 14 3/3" per re-review medium 1). Documented trace-length shift in 11.11.10 |
| Medium 3: Stop when cell cannot be taken (running actor) | Fix | Documented in 11.11.5: stops during run route to `pending_stops` or `after_run` `Stop` and execute after `run` returns; `stop_with_sender` seeing `None` panics like I1 |
| Low: `ManualExecutor` type parameter mismatch between 11.11.1 and 11.11.4 | Fix | Aligned as `ManualExecutor<C>` and `ManualTask<C>` (only `C = ActorCell` in Stage 3) |
| Low: Comment error on `ActorEntry::mailbox` | Fix | Fixed to "the actor's mailbox; the cell lives inside it" |
| Low: Whether `await_envelope` keeps waiting after unrelated wake | Fix | Decided to keep waiting until deadline (11.11.6) and added test (11.11.8) |

#### 11.11.12 Re-review Findings (2026-11-27 Review of `7c39c48`)

Verdict: approved, with 1 medium and 2 low items remaining; none change the design shape.

| Finding | Decision | Action |
|:---|:---|:---|
| Medium 1: "All 14 modes violated 3/3 at 20 steps / 10k" in 11.11.10 does not reproduce | Fix | Updated 11.11.10 and 11.11.11 medium 2 to match measurements (`LostWakeup` and `SilentSystemFailure` seed-sensitive at 20/10k, 3/3 at 30/50k; CI relies on scripted `quint test`) |
| Low 1: Post-fatal shutdown deferred until next call | Record | Documented reason in 11.11.2 unwind step 3 and noted Stage 5 design will specify which thread/call performs it |
| Low 2: Spec lacks call boundary, allowing guard-rescheduled mailbox to run before close after fatal | Record | Documented as doc-vs-spec abstraction gap in 11.11.7; revisit in Stage 5 when adding executor state |

#### 11.11.13 Decisions Made in Stage 3 Implementation

Details settled during implementation ([PR #284](https://github.com/fraktor-io/fraktor-rs/pull/284)) without changing any
approved invariants:

| Item | Decided Shape | Rationale |
|:---|:---|:---|
| Resolving `ActorSelection` targets | Resolve live actor paths on the sender's thread via a separately locked `LiveActors` (path → handle) table outside the executor and enqueue directly to the mailbox. Non-live paths (function refs, guardians, missing paths) still cross the boundary and resolve on delivery; paths missing at send time go to dead letters even if created later (matching upstream `EmptyLocalActorRef`; Devin finding, PR #284) | Upstream `ActorSelection.tell` calls `deliverSelection` on the sender's thread and `tell`s the resolved actor (`ActorSelection.scala:208-260`), so a later direct send from the same sender never overtakes a selection send. Routing live paths through the boundary broke `selection_message_is_not_overtaken_by_a_later_direct_send`. 11.11.2's "crosses boundary" now applies only to non-live paths |
| Unwinds classified as `fatal` | Only unwinds from `Executor::lend` while a frame is active, during mailbox execution (`run` or post-run work), or during boundary work | Executor-thrown rejections (spawning on terminated system, spawning under stopped parent — upstream caller exceptions) happen before mutating state; marking them fatal broke `a_weak_unnamed_child_of_a_stopped_parent_is_refused`. Scoped 11.11.2 unwind step 2 to these 3 cases |
| Envelopes for live actors arriving from boundary | Enqueue to the actor's mailbox and, if scheduling wins, run that mailbox in the same step | Custom test boundaries producing envelopes for actors expected same-step delivery; merely enqueuing left the boundary producing duplicates before delivery (`run_until_idle_delivers_from_the_boundary_while_the_queue_keeps_filling`). Route to dead letters if full (Stage 3 actor queues are unbounded) |
| `PoisonPill` stop | Invoke `stop_at_boundary` from `after_run` `PoisonPill` (keeping `stop_with_sender` for `stop_and_reply`) | Prevents nested stops and duplicate termination callbacks if a child's termination hook requests stopping the same actor mid-stop (Devin finding, PR #284) |
| Scope of `fatal` for boundary envelopes | Treat processing any `ManualTask` (`Run` or `Envelope`) as "mid-execution" | Ensures panics in function ref handlers during envelope delivery are also treated as fatal (matching 11.11.2; Devin finding, PR #284) |
| Storage of `after_run` | Single field on `Executor` (actor key + `AfterRun`) rather than on `ActorEntry` | At most one per run, taken right after `run` returns (11.11.2); per-run rather than per-actor state |
| Cell container | `Option<Box<C>>` in mailbox slot | Moving the full cell by value copied it twice per run; boxing dropped S3 from 240 ns to 174 ns |
| Visibility of `SystemMessage` | Kept `pub` (instead of `pub(crate)` in 11.11.4) | Stage 3 sends only `Resume`; making it `pub(crate)` triggered `dead_code` on other variants; change to `pub(crate)` in Stage 4 |
| Wrapping system messages in catcher (11.11.2) | Not wrapped in Stage 3 | Stage 3 sends only `Resume` (no user code); wrap in Stage 4 when adding user-code system messages (`Create`, `Terminate`, etc.) |
| Stage 2 `Mailbox::new`, `Mailbox::sharing`, and test-only accessors | Gated behind `cfg(test)` | Making `Mailbox` `pub(crate)` caused `dead_code` on test-only functions; no behavioral change |
| `CondvarSignal` | Atomic flag; acquire lock to notify only when waiters are present | Executor notifies whenever ready queue becomes non-empty (11.11.6); unconditional locking hurt every message in S3 and S4 |
| Arrival signal for function refs | Counter `ArrivalNotice` on executor incremented by function ref boundary after running handler; `await_envelope` treats increment as arrival | Deliveries to test actors leave nothing in boundary or ready queue; without a counter, `await_envelope` could not distinguish them from unrelated wakes (11.11.6) and waited until deadline |
| Unwind tests (11.11.8 Stage 2 unit test row) | Added as new tests in `mailbox_unwind_test.rs` instead of editing existing tests | Preserves existing tests unchanged while checking the same properties (bit cleared, rescheduled, flag re-set) |
| 7 tests using `tell` to cell actors to populate boundary | In a separate red-phase commit, switched only the enqueueing target to a mailbox-less handle (`resolve_actor_ref` on a missing path, matching upstream `EmptyLocalActorRef`) without changing assertions (operational decision, 2026-11-27) | Cell actor `tell` bypasses the boundary in Stage 3 (11.11.1): 3 failed and 4 passed without ever touching the boundary. `has_pending` in `actor_system_scala213_plus_spec.rs` was added by fraktor; upstream `Scala's Using automatically terminates ActorSystem` checks only `whenTerminated.isCompleted` |

#### 11.11.14 Stage 3 Implementation Measurements (2026-11-27)

Protocol §7.5 (`scripts/stage1-bench.sh`, A = `main` before stage `b591452`, B = `37d350c`, A0 = `7ecb3f5`), starting 02:01 JST,
1-min load average 26–32 (shared host). All 4 pairs passed the control check. Non-blocking.

| Scenario | B/A | B/A0 | A/A Pair Ratios | Driver |
|:---|:---|:---|:---|:---|
| S1 | 0.942 | 0.919 | 1.006, 1.003, 1.124 | Within noise |
| S2 | 0.892 | 0.957 | 0.984, 1.008, 1.010 | Self-sends hit per-actor mailbox instead of shared queue and run with `throughput = 5` |
| S3 | 1.341 | 1.409 | 0.995, 1.050, 0.949 | 9 kernel lock sections per message (ready queue push/pop, cell take/restore, queue push/pop, gate, 2 scheduling reads) vs 0 before |
| S4 | 1.528 | 1.509 | 1.009, 1.013, 1.051 | Same as S3, 11 per message (peer is idle each time, so sender wins scheduling and pushes to ready queue) |
| S5 | 0.268 | 0.325 | 1.001, 1.017, 1.070 | Linear recipient scan eliminated |
| S6 | 0.033 | 0.044 | 1.006, 1.022, 0.990 | Same as above |
| S7 | 0.003 | 0.004 | 1.013, 0.997, 1.032 | Same as above (~53 µs down to ~160 ns) |

Lock counts come from `LockCell::with` in the Condition 1 counting test. Boxing the cell mid-benchmark reduced S3 from 240 ns
to 174 ns (11.11.13).

Testkit waiting (`crates/actor-testkit/bundle/tests/wait_latency_bench.rs`, cross-thread send to `expect_msg` return, 200 samples):
direct to test actor median 10 µs, p99 59 µs, max 0.15 ms; via actor to test actor median 14 µs, p99 0.22 ms, max 0.39 ms.
Does not fall back to `POLL_INTERVAL` (10 ms) sleep.

### 11.12 Decisions for Stage 4a ([Issue #253](https://github.com/fraktor-io/fraktor-rs/issues/253))

Design delta for Stage 4a, reviewed independently by a separate model family before implementation (§6 intro). Covers §6 Stage
4a (`Create`, `Terminate`, child names, T1–T5, dead letters on close), §11.6 L3, wrapping user-code system messages in the
catcher (deferred from §11.11.13), 2 depth-1 recovery-overlap cases from #251's audit, and 2 items deferred from Stage 3
review (#253 comments).

**Unchanged**: failure and supervision decisions (`receive` failure, `Kill`, all-for-one, decider panic) still run in the
executor after `run` (moved to `Failed`/`Recreate` system messages in Stage 4b); DeathWatch and termination callback tables,
stash, and `stop_and_reply` replies stay in executor tables (Stage 4c); `MailboxCell::Env` stays `Executor` and `ActorContext`
keeps `&mut Executor` (removed at end of Stage 4); system shutdown (`stop_all`, T6–T8) stays unchanged (Stage 6); manual
single-threaded dispatcher only (multi-threaded in Stage 5).

#### 11.12.1 Overall Shape

| Item | Current (Stage 3, `main` `74d8872`) | Stage 4a |
|:---|:---|:---|
| Spawn | `spawn_at` inserts cell and runs `create_initial` (`pre_start`) synchronously, handling start-failure decisions and retries in a loop | `spawn_at` reserves name (upstream `Children.makeChild` `reserveChild` + `initChild`), inserts cell, and enqueues `Create` to child's system message queue and schedules (`Dispatch.init`, `start`); `pre_start` runs when child handles `Create` (`ActorCell.create`) |
| Stop | `stop_with_sender` synchronously stops children, runs `post_stop`, closes, and notifies; stops for running actors queue in `pending_stops` for `finish_boundary` | All stops merely enqueue `Terminate` to target mailbox (upstream `ActorCell.stop`, `Children.stop`), processed by target's own run (11.12.3); only function refs (no mailbox) are stopped by executor |
| Child names | Recorded after successful start; removed immediately by `forget_child` on stop | Reserved at spawn and removed when parent processes child's `ChildTerminated` (upstream `removeChildAndGetStateChange`); anonymous children (`$n`) also recorded in parent's table |
| Child termination hook | `run_child_terminated_hook` runs synchronously (or queues in `pending_child_terminated` if parent is running) | Enqueue `ChildTerminated` to parent mailbox; parent's run removes name, runs hook, and resumes waiting continuation (11.12.4); mailbox-less parents (guardians, function refs) handled in place by executor inside child's run |
| Restart waiting on children | `complete_child_stops_of` stops children stopped in `pre_restart` synchronously | Wait for `ChildTerminated` from children stopped in `pre_restart` and run `post_restart` on the final one (upstream `Recreation`; 11.12.5) |
| `AfterRun` | `Failed`, `Kill`, `Stop`, `PoisonPill` | `Failed`, `Kill`, `StartFailed`; `Stop` and `PoisonPill` become self-sent `Terminate` and are removed |
| When `Yield` is returned | Failure, `Kill`, `PoisonPill`, `stop_and_reply`, boundary work (`pending_stops`, `pending_decider_failures`, `pending_child_terminated`) | Failure, `Kill`, or non-empty `pending_decider_failures`; `Continue` otherwise |
| Removed | — | `create_initial` loop, `pending_stops`, `request_stop`, `drain_pending_stops`, `complete_child_stops_of`, `pending_child_terminated`, `flush_ready_child_terminated`, `stop_at_boundary`, `AfterRun::Stop`, `AfterRun::PoisonPill`; shrink `finish_boundary` to `pending_decider_failures` only |
| `SystemMessage` | `pub`, 11 variants | `pub(crate)`, keeping only the 4 variants sent in 4a (`Create`, `Resume`, `Terminate`, `ChildTerminated`; 11.12.9) |
| Quint | `mailbox_scheduling.qnt` | Add `actor_termination.qnt` (11.12.11); update comments only in `mailbox_scheduling.qnt` |

#### 11.12.2 Spawn (`Create`)

**Spawn procedure** (upstream `Children.makeChild`, `Dispatch.init`, `start`):

1. Return existing synchronous rejections in existing order (name validation, terminated system, stopping parent, duplicate
   name, config checks), matching upstream `actorOf` throwing synchronously to caller
2. Reserve name in parent table (`ParentEntry.children`, using generated `$n` for unnamed children, plus `user_children` for
   top-level). Create `ParentEntry` with default strategy if absent on a live parent or guardian (parent's `Create` overwrites
   strategy via `register_parent_strategy` while preserving children). Reject on stopped parent as today
   (`spawn_named_child_with_strategy`)
3. Create mailbox and `ActorCell::pending`, insert into map and `LiveActors` (unchanged)
4. Enqueue `Create` to child's system message queue and schedule (`Mailbox::system_send`), then return handle

`actor_of` returns without waiting for `pre_start` (matching upstream; 13 cases in #251 relied on synchronous `pre_start`).

**Handling `Create`** (inside child's run; upstream `ActorCell.create`, `FaultHandling.faultCreate`, `finishCreate`):

| Cell State | Action |
|:---|:---|
| Terminating (after handling `Terminate`) | No-op (upstream stashes `Recreate` arriving while waiting for children and drains to dead letters on close; same result of not starting creation) |
| Already created | No-op (2nd of 2 back-to-back retry `Create`s when 1st succeeded; see below) |
| Start failed and failure is still undecided (earlier `Create` in same run failed again) | No-op; at most 1 retry per decision (see below) |
| Start failed with children remaining from prior attempt | Send `Terminate` to all those children and enter "waiting for children (reason: `Creation`)" (`faultCreate`); perform "create" below when final `ChildTerminated` arrives |
| Otherwise | Create: if recovering from start failure, lift 1 failure suspend first (`finishCreate` `resumeNonRecursive`), then under catcher instantiate from `Props`, register strategy, and run `pre_start` (current `ActorCell::create`, same frame/`ActorContext` setup as `create_initial`). On failure, suspend mailbox (`handleInvokeFailure` `suspendNonRecursive`), record start-failed on cell, and record `StartFailed` if `after_run` is empty |

**Start-failure decision** (run by executor after `run`; moves to parent `Failed` in Stage 4b): move `create_initial`'s
branches out of the loop. Publish failure (`ActorInitializationException`), apply strategy, and mark the cell's start-failed
record as "decided" (read by table above and 11.12.5; corresponds to parent receiving `Failed`). While parent is suspended,
defer decision (11.12.6 "Child failure while parent is suspended").

| Decision | Action |
|:---|:---|
| `Restart` (within limit) | Enqueue `Create` to child; do not send `Resume` (that `Create` lifts suspend per table above) |
| `Restart` (limit exceeded), `Stop` | Enqueue `Terminate` to child; stops while suspended (`Terminate` is a system message); `post_stop` does not run since no instance exists |
| All-for-one | Same decision as `apply_all_for_one`: on restart, `Create` to failed child and 11.12.5 restart for siblings; on stop, `Terminate` to all |
| Decider panic | Fail parent (`fail_supervisor`); child waits suspended; if parent restarts, second half of parent's restart sends `Create` (11.12.5); if parent stops, T1 `Terminate` stops child |

**Two back-to-back retry `Create`s**: `Create` has 2 senders — `Restart` decision on child start failure (table above) and
second half of parent restart (11.12.5, sending to children with decided start-failed records). Both can target child `c1` if
`c1` fails start, gets `Restart` (`Create` queued), and before `c1` runs the parent restarts and queues a second `Create`
(independent design review high 1). Because `c1`'s next run drains all system messages (11.12.8), both run together; without
protection, if the first fails again, the second would retry undecided, losing the second failure outside `after_run`'s single
slot, corrupting restart counts, and letting the first decision hit a recovered child.

4a closes this on the receiver side ("failure still undecided" row above): only a decided start failure retries; any `Create`
arriving for an undecided failure is a no-op. If the 1st succeeds, the 2nd hits "already created"; if the 1st fails, the 2nd
is a no-op and the post-run decision drives the next retry. Regardless of how many senders enqueue `Create`, there is 1 retry
per decision and 1 recorded start failure per run (11.12.8), verified by Quint `oneRetryPerDecision` and negative control
`RetryUndecided`.

Relation to upstream: upstream retries via `faultRecreate` falling through to `faultCreate` when no instance exists, so 2
`Recreate`s can also queue in upstream (`Restart` + parent `finishRecreate`), and since `Recreate` is not `StashWhenFailed`
the 2nd also retries; upstream stays intact because each failure sends a separate `Failed` and parent `handleInvokeFailure`
sends `Suspend` to match counts. Because 4a has 1 `after_run` slot and no `Suspend` (11.12.9), retrying the 2nd would lose a
record; dropping the 2nd loses nothing observable — in upstream it merely overtook the undecided `Failed` whose decision
subsequently restarted or stopped the child anyway, whereas 4a retries after that decision.

Two rejected review alternatives:

- **Skip sending retry `Create` from parent restart if one is already queued** (option a): requires tracking pending `Create`
  and coordinating across senders, which breaks whenever another sender is added (e.g., Stage 4b `Recreate`); receiver-side
  gating is sender-independent
- **Leave trailing `Create` in queue on failure** (option c): breaks full system-message draining (I11, `systemBeforeNormal`)
  for `Create` alone and shifts decision-to-retry alignment by 1

**Child already stopped at decision time**: If start failure and `Terminate` queue in the same run (e.g., spawned then
immediately stopped), the child is closed when `run` returns. Upstream processes `Failed` before `DeathWatchNotification` and
still decides while the child is in the parent's table (`FaultHandling.handleFailure`). 4a matches: publish and decide
(`Restart`/`Stop` are no-ops on closed child; decider panic fails parent), storing the failure-time restart count in
`StartFailed` and `Failed` since the cell is gone.

**When parent strategy is read**: Child start-failure decisions read parent's `ParentEntry` strategy. Under 4a's FIFO manual
dispatcher, the parent's `Create` is always queued and run before the parent can spawn children, so the strategy is already
registered. Moving decisions into the parent's run in Stage 4b removes even this assumption (parent's `Create` precedes
`Failed` in its own queue).

**Do not send `Supervise`**: Upstream `init` sends `Supervise` to parent, but for synchronous `actorOf`, `makeChild`'s
`initChild` has already registered the child and `supervise` only logs debug (`handleSupervise` acts only for async spawn).
Fraktor has no async spawn, so `Supervise` is omitted from `SystemMessage`.

**Normal messages to a cell with no instance**: Current `ActorCell::receive` is a no-op without an instance. In 4a, `Create`
precedes normal messages (I11) and failed-start cells stay suspended (table above and 11.12.6), so this branch is unreachable
(verified by Quint `noReceiveWithoutInstance` and `failedStartStaysSuspended`); the branch itself stays as-is.

#### 11.12.3 Stop (`Terminate`) and T1–T5

**Stop entry points**: All simply enqueue `Terminate` to the target (upstream `ActorCell.stop`, `context.stop`, `system.stop`):

| Entry Point | Current | Stage 4a |
|:---|:---|:---|
| `ActorContext::stop`, `ActorSystem::stop`, `WeakActorSystem::stop` | Queue in `pending_stops` or sync `stop_at_boundary` | Enqueue `Terminate` to target; self-stop queues on own mailbox and runs after current message (I11) |
| `PoisonPill` | `after_run` `PoisonPill` → `stop_at_boundary` | Enqueue `Terminate` to self and return `Continue` (upstream `autoReceiveMessage` `self.stop()`); trailing messages drain to dead letters on close |
| `stop_and_reply_after_termination` | Record reply; on success, `after_run` `Stop` | Record reply and enqueue `Terminate` to self; reply sent at T5; stop beats failure with no supervision decision (unchanged) |
| Decision `Stop`, all-for-one `Stop`, exceeded `Restart`, `Kill` `Stop` | Sync `stop_with_sender` | Enqueue `Terminate` to target |
| T1 child stop, `pre_restart` child stop (`stop_children`), pre-retry child stop | Sync stop | Enqueue `Terminate` to children |
| Function ref | Executor synchronously closes, stops children, notifies | Executor closes as today; if it has children, sends `Terminate` to them and notifies watchers upon receiving final `ChildTerminated` (preserves T1–T4 for `stopping_a_function_ref_stops_its_child_first_and_tells_both_watchers`) |

`Terminate` arriving at a closed mailbox (stopping a stopped actor again) does nothing as today ("Dead letters on close"
below; silently dropping stops to removed entries diverges from upstream — see #444 in differences list). `Terminate` arriving
at a terminating actor re-attempts stopping all children each time (upstream `terminate` `children.foreach(stop)`,
`dungeon/FaultHandling.scala:188`; aligned with upstream in #348, 11.13.24 item 5). If already in `Termination`, do not add
another suspend (upstream `wasTerminating`, `:198-205`), and termination still completes only once on the final
`ChildTerminated`, preventing duplicate termination callbacks (`a_poison_pill_stops_an_actor_once_when_its_hook_asks_to_stop_it_again`,
`a_second_stop_of_a_stopping_actor_reaches_its_descendants_again`).

**Handling `Terminate`** (inside target's run; upstream `FaultHandling.terminate`):

1. If already waiting for children with reason `Termination`, repeat steps 2 and 3 (re-attempt stopping all children) without
   adding suspend in step 4; completion still occurs once on the final `ChildTerminated` (upstream `:188`, `:198-205`;
   11.13.24). If waiting for another reason (`Creation`, `Recreation`), switch reason to `Termination` per 11.12.4, widen the
   wait set to all children, and proceed from step 2 (upstream `setChildrenTerminationReason`)
2. T1: unwatch everyone this actor watches (entries in `watchers`, `watch_messages`, `pending_terminations`,
   `function_watching` where self is watcher — moved forward from the top 4 lines of `finish_termination`; upstream
   `unwatchWatchedActors`, preventing `Terminated` buildup in dead letters while waiting)
3. Send `Terminate` to all children in parent table. While a child's entry still exists, `Terminate` enters its mailbox and
   any queued before close publishes as `SuppressedDeadLetter(Terminate)` on close
   (`a_second_stop_of_a_stopping_actor_reaches_its_descendants_again`). If the child already closed and its entry was removed
   while `ChildTerminated` is still in self's queue, `Executor::stop` returns silently (upstream sends to closed local refs
   and emits suppressed dead letter, `dispatch/Mailboxes.scala:62-63`; #444 in differences list)
4. If children remain, enter "waiting for children (reason: `Termination`)" and suspend mailbox (`suspendNonRecursive`) so no
   normal messages run while waiting; if none remain, go straight to step 5
5. `finishTerminate` (table below)

**`finishTerminate`** (in the run handling childless `Terminate` or final `ChildTerminated`; upstream
`FaultHandling.finishTerminate`, reordering the second half of `stop_with_sender`):

| Step | Action | Current Function |
|:---|:---|:---|
| T2 | If instance exists, run `post_stop` under catcher (publish failure and continue); `sender()` is failed message's sender if any, else dead letters | `run_post_stop` |
| T2 | Close function refs (twice, before and after `post_stop`, as today) | `stop_function_refs_of` |
| T3 | Drain stash to dead letters, close mailbox, drain remaining normal messages to dead letters (Condition 3); remove from `LiveActors`; no queued `Run` exists (inside own run) | `stash_to_dead_letters`, `queued_to_dead_letters` |
| T4 | Send `ChildTerminated` to parent (remove name in place for mailbox-less parent; 11.12.4), then send `Terminated` to watchers | `notify_watchers` |
| T5 | Run termination callbacks (`on_termination`) and send `stop_and_reply` replies | Remainder of `finish_termination`, `flush_deferred_replies` |
| — | Remove entry from map; end-of-run guard drops cell outside lock (§11.6 L3) | — |

Order change at T4: today watcher notifications run before parent hook synchronously; 4a sends `ChildTerminated` to parent
first, so when parent is also a watcher, `ChildTerminated` (system message) processes before `Terminated` (normal message)
(upstream `finishTerminate` comment: "if a parent is also a watcher then ChildTerminated and Terminated must be processed in
this specific order").

**Failed message sender**: Today `stop_with_sender(target, sender)` passes the sender by argument. Because 4a stops via
`Terminate`, the cell stores the failed message's sender so `post_stop` and `pre_restart` read it as `sender()`, matching
upstream leaving `currentMessage` set on failure (`ActorCell.invoke`). Cleared on next message or after restart; `Terminate`
carries no sender (as in upstream).

**§11.6 L3**: A run that closes on `Terminate` drops the cell outside the lock after leaving `with` rather than restoring it.
Stage 3's `RunGuard` already implements this (unreachable in Stage 3); 4a exercises it and verifies it in a unit test (11.12.12).

**Dead letters on close**:

| Remaining Item | Stage 4a |
|:---|:---|
| Normal messages (`PendingTermination` converted to `Terminated`) | Dead letters as today (Condition 3) |
| Stash | Dead letters before normal messages as today |
| System messages (remaining on close or arriving after close) | Dropped (below) |
| `stop_and_reply` replies | Sent at T5 as today |

Upstream routes remaining and post-close system messages to `deadLetterMailbox` (`Mailbox.processAllSystemMessages`,
`Mailboxes.deadLetterMailbox`), which replies `DeathWatchNotification` to `Watch` and publishes others as `DeadLetter`. In 4a,
only `Terminate` (duplicate stop), `Resume` (post-decider-panic resume; 11.12.6), and `Create` (retry overlapping stop) can
remain (`ChildTerminated` never remains since parent waits for all children before closing; Quint `noLostChildTerminated`).
4a drops these as today (matching Stage 3 `queued_to_dead_letters`), avoiding shifting dead-letter counts in existing tests;
Stage 4c decides dead-letter routing when `Watch` becomes a system message. `sysDead` and `deadLettered` in
`actor_termination.qnt` only count items hitting closed mailboxes without constraining invariants; I12 conservation for a
single mailbox remains verified by `mailbox_scheduling.qnt` `systemMessagesConserved`.
#### 11.12.4 Child Names and `ChildTerminated`

**Parent table** (current `ParentEntry`; upstream `ChildrenContainer`):

```rust
struct ParentEntry {
  parent: ActorRef,
  strategy: SupervisorStrategy,
  /// Every child, named or not, from its creation until the parent has
  /// handled its `ChildTerminated` (Pekko's ChildrenContainer).
  children: Vec<(String, ActorRef)>,
  /// What the parent waits for its children for, and the children it waits
  /// for (Pekko's TerminatingChildrenContainer).
  waiting: Option<Waiting>,
}

struct Waiting {
  to_die: Vec<ActorRef>,
  reason: WaitReason,
}

/// Pekko's ChildrenContainer.SuspendReason without UserRequest: a child that a
/// user stops leaves nothing to go on with once it has gone.
enum WaitReason {
  Creation,
  Recreation(/* what the second half of the restart needs: the failure */),
  Termination,
}
```

- Replace current `stopping: bool` with waiting reason `Termination` (upstream `isTerminating`); child spawn rejection
  conditions stay identical
- `Termination` overwrites any other wait reason and widens the wait set to all children (upstream
  `setChildrenTerminationReason`)
- Child lists (T1 stops, all-for-one siblings, `stop_children`) read from this table rather than current `children_of`
  (scanning cells in the entry map would miss running children)

**Handling `ChildTerminated`** (inside parent's run; upstream `FaultHandling.handleChildTerminated`):

1. Remove child from parent table (freeing name), and from `user_children` if parent is user guardian — only when the
   `ChildTerminated`'s `ActorRef` (id and generation) matches the table entry (upstream `childrenRefs.getByRef`; Quint
   `handleChildTerm` checks generation too). Removing by name alone could let a stale notice erase a recreated child
2. If parent is created, run child termination hook under catcher (using the run's cell). Failures and rejecting child spawns
   under a stopping parent publish `IllegalStateException("handleChildTerminated failed")` once as today (upstream also fails
   parent via `handleInvokeFailure`; handled in Stage 4b)
3. If waiting and `to_die` becomes empty, continue: `finishTerminate` for `Termination`, create for `Creation` (11.12.2), or
   second half of restart for `Recreation` (11.12.5)

**Mailbox-less parents**: user guardian, system guardian, root guardian, and function refs (parent of testkit
`child_actor_of`) have no queue for `ChildTerminated`. The executor runs step 1 in place inside the child's `finishTerminate`
(neither guardians nor function refs run hooks, matching `is_created` in `execute_child_terminated_hook`), plus step 3 if a
function ref is waiting on children for its own stop (11.12.3). Unlike upstream guardians (real actors handling notices in
their own run), names under fraktor guardians free in place during child `finishTerminate` — never slower than waiting for a
parent run, and sometimes earlier than upstream.

> Since #2508 nothing is below a function ref, so only the guardians are mailbox-less parents. What this document says
> about function refs as parents describes the code before that.

**`LiveActors` (selection table)**: Still inserted on spawn and removed on close. In upstream, a closed child remains visible
to `getChild` until the parent processes its notice and routes through its closed mailbox to dead letters; in 4a, the path
fails to resolve and routes via an empty handle to dead letters. Revisit alongside child-table layout when adding wildcard
expansion in Stage 4c (11.12.9).

#### 11.12.5 Restart Waiting on Children (`Recreation`)

Restart itself (`restart_cell`) still runs in the executor after `run` (moved to `Recreate` system message in Stage 4b). With
async stops in 4a, children stopped in `pre_restart` have not stopped yet at `post_restart`; upstream waits for their
`ChildTerminated` before `finishRecreate` (`setChildrenTerminationReason(Recreation(cause))`). 4a matches this, as required
by `UidClash` helper tests (`a_restart_completes_the_stop_of_the_grandchild_before_post_restart_replaces_it`, etc.).

Split `restart_cell` into two halves:

| Half | Action | Where |
|:---|:---|:---|
| First half (upstream `faultRecreate`) | Unstash and run `pre_restart` under catcher as today; record children stopped by `pre_restart` (children sent `Terminate` still in parent table) as `to_die` | Executor applying decision (as today) |
| Second half (upstream `finishRecreate`) | Create new instance, run `post_restart` (current `ActorCell::restart`), lift 1 suspend (11.12.6), synchronously restart surviving `Kill` children as today (becomes `Recreate` in 4b), and send `Create` to children awaiting parent restart after decided start failure | Immediately after first half if no children to wait for; otherwise inside the actor's run handling the final `ChildTerminated` |

Sending `Create` instead of synchronously running `create_initial` for uncreated children in the second half is the key to
keeping recovery nesting depth at 1 (11.12.7). Do not send to children that have not yet processed their initial `Create`.

**Suspend while waiting**: The actor must not process normal messages while waiting. A failed actor already holds its failure
suspend. Actors restarted without failing themselves (all-for-one siblings, parent failed by decider panic, surviving `Kill`
children) are suspended by the executor at the start of the first half and resumed in the second half (matching upstream
`suspendFirst` and `handleInvokeFailure` suspend). Mutating suspend outside a run departs from I4, but 4a is single-threaded
manual and the executor holds the cell during the first half so no race occurs; Stage 4b moves this into the run via
`Recreate`.

**System messages arriving while waiting**: Upstream stashes `Recreate`, `Suspend`, `Resume`, and `Failed` during child wait
(`StashWhenWaitingForChildren`). In 4a, only `Terminate` (overwrites reason to `Termination`; 11.12.4), `ChildTerminated`
(handled), and `Create` (no-op if terminating; 11.12.2) can arrive — `Resume` is not sent (11.12.6). Stashing lands in Stage
4b when `Suspend` etc. are introduced; Quint negative control `ResumeOnRestart` shows what breaks if `Resume` arrives while
waiting.

`complete_child_stops_of` is deleted; pre-stopping children from `pending_stops` is unnecessary once stops are `Terminate`.

#### 11.12.6 Counting `suspend` and `Resume` (Revising Stage 3's `resume_if_open`)

Stage 3 always sends `Resume` after applying a failure or `Kill` decision if the mailbox is open (`finish_run`
`resume_if_open`). With async stop and restart second half in 4a, that causes 3 bugs:

- If decider panic stops the parent, child's `Terminate` arrives later from parent T1 while `Resume` arrives immediately,
  letting the child process trailing messages before stopping (upstream keeps child suspended). For `Stop`, `Resume` would
  queue behind `Terminate` harmlessly, but omitting it keeps accounting uniform
- If `Restart` waits on children, `Resume` runs during the wait and lets normal messages execute (Quint `ResumeOnRestart`)
- Sending `Resume` on start failure double-resumes alongside retry `Create`, leaving suspend at 0 without an instance after a
  second start failure (Quint `ResumeAfterStartFailure`)

4a's rule: "1 suspend per failure, lifted once when the decision's effect completes," matching upstream:

| Failure | Decision | What Lifts Suspend | Upstream |
|:---|:---|:---|:---|
| `receive` failure, `Kill` | `Restart` | Second half of restart | `finishRecreate` `resumeNonRecursive` |
| Same | `Stop` | Never lifted (handles `Terminate` while suspended and closes) | Stays suspended until stop |
| Same | Decider panic (parent failure) | Executor sends `Resume` only if parent survives via restart; not sent if parent stops (child stops via T1) | Surviving child gets `Recreate` from parent restart or `resumeChildren` in `faultResume` |
| Start failure | `Restart` | Retry `Create` (11.12.2) | `finishCreate` `resumeNonRecursive` |
| Same | `Stop` | Never lifted | Same |
| Same | Decider panic | `Create` sent by second half of parent restart (11.12.5) | Uncreated child gets `Recreate` → `faultCreate` |
| Restarted without own failure | — | Second half of restart (lifts first-half suspend) | `suspendFirst` and `finishRecreate` |

"Parent survived" is determined by whether the parent's decision was `Restart`; update `fail_supervisor`, `apply_failure`,
and `handle_kill` to return the outcome.

**Child failure while parent is suspended**: In 4a a parent can stay suspended across runs (awaiting own failure decision,
awaiting start-failure retry, waiting for children). Applying another child's failure during that time could let a decider
panic fail a waiting or uncreated parent and nest a second restart (breaking depth 1 in 11.12.7). Since decider panic is
unknown until invoked, stash all decisions while parent is suspended:

- Apply child failures (`receive`, `Kill`, start failure) only when parent is not suspended; otherwise stash in parent's
  `ParentEntry` while child stays suspended
- Drain stashed failures in arrival order once parent's suspend returns to 0 (checked after parent runs and after parent
  decisions)
- Discard stashed failures if parent closes (children stop via T1; upstream also discards stashed `Failed` on close)
- Apply a stashed failure only if the child is still in parent's table with matching `ActorRef` id and generation; otherwise
  discard without calling decider (parent's `pre_restart` or pre-retry stop may have removed the child while stashed; matches
  upstream `FaultHandling.handleFailure` `getChildByRef` / UID check, `FaultHandling.scala:305-323`). 11.12.2's "stopped at
  decision time" applies only to direct `Failed` preceding `DeathWatchNotification`, not stashed ones
- Mirrors upstream `Failed` stashing under `StashWhenFailed` and `StashWhenWaitingForChildren` (`shouldStash`); moves into
  parent's queue stashing in Stage 4b
- No effect on Stage 3 (decisions were synchronous)

Modeled in Quint as a precondition on `decide` (parent closed or parent suspend == 0). Added while fixing medium 1 after
noticing the prior spec only gated decider panics during child wait (`canRestart`); implementation cannot predict decider
panics, so it stashes all decisions.

#### 11.12.7 Recovery Nesting Depth 1 (2 Cases from #251)

`repeated_child_recovery_failures_obey_parent_retry_limit` and `repeated_child_recovery_failures_do_not_nest_parent_recovery`
in `executor_value_test.rs` must pass unmodified with depth 1 (#253 completion criterion, owner decision 2026-11-26).

**Why #251's prototype reached depth 2**: Parent spawns child, child `pre_start` fails, child strategy decider panics, failing
parent; grandparent restarts parent. Parent's `pre_restart` puts `RecoveryScope` in the old behavior frame (alive until
restart finishes). Because the prototype ran `create_initial` synchronously in the second half of parent restart, the child's
second `pre_start` failure and decider panic triggered `finish_boundary` inside the unfinished parent restart, nesting a
second parent restart (`post_restart` observed depth 2). Upstream runs each step (`Create`, `Failed`, `Recreate`, `faultCreate`)
as separate system messages in separate runs, never nesting.

**4a rule**: Creation (instantiating and running `pre_start`) occurs only when the child handles `Create` in its own run.
Both start retries and parent restart's second half simply send `Create` (11.12.2, 11.12.5), so child `pre_start` never runs
inside parent restart and the child's second failure occurs after the old frame is dropped.

Trace of `run_recovery(failures = 3, max_retries = 3)` (`do_not_nest`):

1. Parent handles `"go"` and spawns `bob` (reserves name, enqueues `Create`)
2. `bob`'s run handles `Create`, `pre_start` fails, suspends, records `StartFailed`
3. Executor decides: decider panics → parent fails; grandparent restarts parent synchronously (parent not running). `pre_restart`
   sets scope depth 1; no stopped children → second half runs immediately, `post_restart` records depth 1, sends `Create` to
   `bob` (decided start failure); restart returns, old frame drops, depth returns to 0
4. `bob`'s next run repeats steps 2–3 (attempts 2 and 3); attempt 4 succeeds. Result: 4 attempts, 3 restarts, depth 1

In `run_recovery(failures = 3, max_retries = 2)` (`obey_parent_retry_limit`), the 3rd restart exceeds the limit so parent gets
`Stop` (`Terminate` queued; neither `Resume` nor `Create` sent to `bob`; 11.12.6). Parent T1 stops `healthy` and `bob`,
closes after both `ChildTerminated`s. Result: 3 attempts, 2 restarts, depth 1, parent and children stopped, 1 termination hook
for `bob` (created parent's hook still runs while stopping; upstream `actor != null`).

In Quint, `actor_termination.qnt` `recoveryNotNested` and negative control `CreateInsideRestart` model this: each actor
tracks active restarts (`restarting`, +1 at first half, -1 at second half) and `recoveryNotNested` asserts depth never exceeds
1. `CreateInsideRestart` models #251's prototype (synchronous child retry in second half keeping parent restart active across
failure decision → depth 2). In `Fixed`, a restarting actor waiting on children is suspended so child decisions are stashed
(11.12.6), maintaining depth 1.

#### 11.12.8 Wrapping User-Code System Messages in Catcher (from §11.11.13)

| System Message | User Code | With Catcher (Upstream `NonFatal`) | Without Catcher (Upstream `fatal`) |
|:---|:---|:---|:---|
| `Create` | `Props` factory, `supervisor_strategy`, `pre_start` | Suspend on failure, record `StartFailed` if `after_run` is empty, continue draining queue (§11.11.2 `failSystem`) | Stage 3 unwind: guard cleans up, next call terminates system (`in_run` set → fatal) |
| `Terminate` (`finishTerminate`) | `post_stop` | Publish and continue termination as in current `run_post_stop` | Same |
| `ChildTerminated` | Child termination hook | Publish `IllegalStateException("handleChildTerminated failed")` once and continue as today | Same |
| `Resume` | None | — | — |

When `after_run` is non-empty (`receive` already failed in the same run), ignore later failures (upstream `isFailed`;
§11.11.2). At most 1 failure is recorded per run in 4a: failure suspends normal messages, retrying `Create` requires a
post-run decision, and a 2nd `Create` on an undecided failure is a no-op (11.12.2).

#### 11.12.9 Two Items Deferred from Stage 3

**1. Make `SystemMessage` `pub(crate)`** (#253 comment 1). 4a sends 4 variants (`Create`, `Resume`, `Terminate`,
`ChildTerminated`); the other 7 would warn `dead_code` once `pub(crate)` (suppressions need human approval), so remove unused
variants now and re-add them when sent:

| Variants | 4a | Stage Re-added |
|:---|:---|:---|
| `Create`, `Terminate`, `ChildTerminated` | Sent | — |
| `Resume` | Sent (from Stage 3; 11.12.6) | — |
| `Suspend`, `Recreate`, `Failed` | Removed | 4b |
| `Watch`, `Unwatch`, `DeathWatchNotification` | Removed | 4c |
| `Supervise` | Removed | Never (11.12.2; no async spawn) |

Stage 2 and 3 unit tests reference `Suspend` in 6 places (`Recorder`, `Fragile`, 2 tests in `mailbox_run_test.rs`, 2 places in
1 test in `mailbox_test.rs`), updated in a separate test-only commit (same policy as §11.11.8):

| Test | Current | Updated Shape | Property Verified |
|:---|:---|:---|:---|
| `a_suspended_mailbox_handles_only_system_messages_until_resumed` | Suspends via `Suspend` system message | Suspends inside 1st normal message (`Recorder::on_message`, matching I4) | Suspended mailbox handles only system messages until `Resume` (unchanged; log string shifts `"suspend"` → `"m0"`) |
| `a_panic_among_system_messages_raises_the_flag_again` and `Fragile` | Panics on `Suspend` with `Resume` remaining | Panics on `Create` with `Resume` remaining | Flag re-set on unwind (unchanged) |
| `closing_a_mailbox_with_its_own_queue_hands_back_what_it_held` | Enqueues `Suspend` and `Create`, closes | Enqueues `Resume` and `Create`, closes | Close returns queued system messages in order (unchanged) |
| `Recorder::system_invoke` | `Suspend` arm | Remove arm | — |

Because 1 log string changes, this commit was reviewed in independent design review (2026-11-27, `d436bea`), which approved
treating it as triage: all 3 properties are unchanged, the string is incidental, and keeping unused `Suspend` would violate
#253's completion criteria. Two conditions: separate test-only commit, and cite this review record in the implementation PR.

**2. Wildcard `ActorSelection`** (#253 comment 2). Currently `ActorSelection` does not expand `*`/`?` patterns; live exact
paths resolve on the sender's thread while wildcards cross the boundary and become dead letters. Upstream `deliverSelection`
walks child tables (`refWithCell.children`, `getSingleChild`) on the sender's thread (`ActorSelection.scala:208-260`).

Deferred to **Stage 4c** for 3 reasons:

- Expansion reads child tables from the sender's thread; in 4a child tables stay inside `Executor` (`ParentEntry`) and move
  to cells or shared tables at the end of Stage 4
- Keeps 4a focused on spawn/stop semantics; 4c is the smallest sub-stage (§6 sizes 5, 5, 3)
- 4a's child-table lifecycle (spawn to parent `ChildTerminated`) feeds directly into 4c, which also revisits 11.12.4's
  `LiveActors` removal timing

Escalate to operations to add wildcard selection expansion (`deliverSelection`, `wildcardFanOut` suppressing dead letters on
empty intermediate branches, function refs excluded from `children` wildcards but selectable by name via `getSingleChild`) to
Stage 4c's issue criteria.

#### 11.12.10 Impact on Testkit and Public API

| What | Current | Stage 4a |
|:---|:---|:---|
| `ActorSystem::actor_of` and spawn APIs | Completes `pre_start` and start-failure decisions before returning | Returns before `pre_start`; start and failure decisions run when driven |
| `ActorSystem::stop` | Completes stop before returning | Enqueues `Terminate` and returns; `is_actor_terminated` stays `false` until driven |
| Name reuse | Reusable immediately after stop | Under mailbox parents, reusable after parent handles `ChildTerminated` (after `run_until_idle`, matching upstream); under guardians/function refs, freed in place during child finish (11.12.4) |
| Default `pre_restart` (`stop_children` then `post_stop`) | Finishes stopping children before `post_stop` | Sends `Terminate` to children then runs `post_stop` immediately (matching upstream; `post_restart` waits for children) |
| Uncaught `pre_start` panic | Propagates from `actor_of` | Propagates from `run_until_idle` etc.; next call still terminates system |
| Testkit `TestFsmRef` | Relies on sync spawn to detect start failure via `is_actor_terminated` right after spawn (upstream uses `CallingThreadDispatcher`) | Drives manual dispatcher (`run_one` loop, also advancing earlier tasks) until machine starts or stops, then runs same check; replaced by `CallingThreadDispatcher` in Stage 7b |

Update rustdoc of `ActorContext::stop` ("enqueues `Terminate`") and `ActorContext::stop_children`. No impact on upstream or
persisted data.

#### 11.12.11 Invariants and Quint

**`mailbox_scheduling.qnt`**: Transitions unchanged (`Terminate` for childless actor was already `OSystem(Terminate)`). Keep
`closeOutside` narrowed to system shutdown (`stop_all` and post-fatal) only, updating comments only; `CloseDuringRun` and
`KeepQueuedRun` remain meaningful for system shutdown.

**`actor_termination.qnt`** (written in this stage per §5.4): Models tree of actors (`p` under guardian `ROOT`, `c1`/`c2`
under `p`, `g` under `c1`) in per-name slots reused across generations; `p` watches `c1` and an external watcher watches all.
Each actor holds a system queue (`Create`, `Terminate`, `Resume`, `ChildTerm`), normal queue, suspend count, child table,
wait set/reason, and pending failure. Each step is one actor handling 1 system or normal message, external spawn/send/stop,
executor decision, or `finishTerminate`'s 2nd notice, interleaving freely across actors. Per-mailbox scheduling belongs to
`mailbox_scheduling.qnt`; here normal messages run only when system queue is empty and unsuspended.

| Action | Corresponding Implementation |
|:---|:---|
| `spawn` | Spawn procedure (11.12.2) when name is free and parent not terminating |
| `send` | `tell` |
| `stop` | Stop entry points (11.12.3), enqueuing `Terminate` |
| `runSys` | Handle 1 system message (`Create`, `Terminate`, `Resume`, `ChildTerm`; 11.12.2–11.12.5) |
| `receive` | Handle 1 normal message (may fail under catcher) |
| `decide` | Post-run executor decision (start failure 11.12.2, `apply_failure`, restart 11.12.5, suspend 11.12.6), stashed while parent suspended |
| `tellRest` | Second notice of `finishTerminate` (allows other threads to run parent between `ChildTerminated` and watcher `Terminated`) |

| Invariant | Details | Meaning |
|:---|:---|:---|
| `noCloseBeforeChildren` | Closed (`post_stop`-run) actor has no children | T1, T2 |
| `noLostChildTerminated` | Child's `ChildTerminated` never hits a closed parent | T1, I12 |
| `namesHeldWhileLive`, `heldNamesHaveActors` | Live actors hold names in parent table and vice versa | Child names |
| `noticesAfterTheEnd` | Watcher receives `Terminated` only after actor closed | T3, T4 |
| `noticesOnce`, `postStopOnce` | Per generation, at most 1 watcher `Terminated`, 1 parent `ChildTerminated`/name release, and 1 `post_stop` (counted per generation) | T2, T4, double stop |
| `parentLearnsBeforeWatchers` | Watching parent handles `ChildTerminated` before `Terminated` | T4 |
| `noTerminatedToAStoppingWatcher` | Never send `Terminated` to a stopping actor | T1 unwatch |
| `createBeforeTerminate` | Closed actor processed `Create` first | `Create` before `Terminate` |
| `noReceiveWithoutInstance`, `failedStartStaysSuspended` | Never deliver normal message without instance; failed start stays suspended until retry `Create` | 11.12.2, 11.12.6 |
| `oneRetryPerDecision` | Start-failure retry occurs only after decision (1 retry per decision) | 11.12.2 back-to-back `Create`s |
| `noReceiveWhileWaiting` | No normal messages processed while waiting on children | T1, 11.12.5 |
| `retryWithoutTheAttemptsChildren` | Start retry creates only after prior attempt's children stop | 11.12.2 |
| `restartAfterStoppedChildren` | `post_restart` runs only after children stopped in `pre_restart` are gone | 11.12.5 |
| `recoveryNotNested` | No restart starts while a restart of the same actor is active (`restarting` depth <= 1) | 11.12.7 |
| `waitsEnd` | When nothing is in flight (queues empty, no pending decisions/notices), no actor is waiting | Waits always finish |
| `settledMeansResumed` | When settled, actors with an instance (or pre-create) have suspend == 0 | 11.12.6 suspend accounting; tree generalization of I14 |

Negative controls (verified on every `quint test` via `run`s from `initWith(<fault>)`):

| Mode | Fault | Violated Invariant | Verifying `run` |
|:---|:---|:---|:---|
| `CloseWithChildren` | `Terminate` closes without waiting for children | `noCloseBeforeChildren`, `noLostChildTerminated` | `closeWithChildrenLosesTheChildsNoticeTest` |
| `NotifyBeforePostStop` | Notify watchers when `Terminate` arrives | `noticesAfterTheEnd` | `notifyBeforePostStopTellsTheWatcherTooEarlyTest` |
| `WatchersFirst` | `finishTerminate` notifies watchers before parent | `parentLearnsBeforeWatchers` | `watchersFirstLetsTheParentSeeTerminatedFirstTest` |
| `EarlyNameRelease` | Free name when `Terminate` arrives | `namesHeldWhileLive` | `earlyNameReleaseFreesTheNameOfALiveActorTest` |
| `SyncStop` | Executor stops outside run (Stage 3), closing before `Create` | `createBeforeTerminate` | `syncStopClosesBeforeTheCreateTest` |
| `KeepWatching` | Fail to unwatch while stopping | `noTerminatedToAStoppingWatcher` | `keepWatchingSendsTerminatedToAStoppingActorTest` |
| `ResumeAfterStartFailure` | Send `Resume` after start failure (Stage 3 `resume_if_open`) | `failedStartStaysSuspended`, `noReceiveWithoutInstance` | `resumeAfterStartFailureWakesAnActorWithoutInstanceTest` |
| `ResumeOnRestart` | Send `Resume` immediately on restart decision (Stage 3) | `noReceiveWhileWaiting` | `resumeOnRestartReceivesWhileWaitingTest` |
| `NoCreationWait` | Start retry does not wait for prior attempt's children | `retryWithoutTheAttemptsChildren` | `noCreationWaitKeepsTheAttemptsChildrenTest` |
| `NoRecreationWait` | `post_restart` does not wait for stopped children | `restartAfterStoppedChildren` | `noRecreationWaitRestartsBeforeTheChildrenGoTest` |
| `CreateInsideRestart` | Parent restart's second half retries child synchronously, keeping restart active on failure (#251 prototype; 11.12.7) | `recoveryNotNested` | `createInsideRestartNestsTheRecoveryTest` |
| `NoTerminateToChildren` | `Terminate` waits without sending `Terminate` to children | `waitsEnd` | `noTerminateToChildrenWaitsForeverTest` |
| `RetryUndecided` | `Create` retries even for undecided start failure | `oneRetryPerDecision` | `retryUndecidedRetriesTwiceForOneDecisionTest` |
| `NotifyTwice` | `finishTerminate` notifies watchers immediately and again on 2nd notice | `noticesOnce` | `notifyTwiceTellsTheWatcherTwiceTest` |
| `KeepSuspended` | Second half of restart fails to lift failure suspend | `settledMeansResumed` | `keepSuspendedLeavesARestartedActorSuspendedTest` |

With 9 positive `run`s (`aStopBehindTheCreateRunsAfterPreStartTest`, `aParentClosesInTheRunOfItsLastChildsNoticeTest`,
`theNameStaysTakenUntilTheParentLearnsTest`, `aFailedStartThatIsStoppedRunsNoPostStopTest`,
`aRetriedStartStopsTheAttemptsChildrenFirstTest`, `aRestartWaitsForTheChildrenItStoppedTest`,
`anEscalatedStartFailureIsRetriedAfterTheParentRestartTest`, `twoQueuedCreatesRetryOncePerDecisionTest`,
`aWatchingParentLearnsOfItsChildFirstTest`), total `run`s = 24.

Spec simplifications (outside model):

- No spawning while parent waits on children (upstream allows during `Creation`/`Recreation`); name slot reuse waits for both
  notices of prior generation
- `pre_restart` stops either all children or none (no subsets)
- 3 decisions (`Restart`, `Stop`, decider panic); all-for-one and `Kill` omitted (share same paths 11.12.5–11.12.6)
- Fixed DeathWatch (`p` watches `c1`, external watcher watches all; dynamic watch/unwatch in 4c)
- T5 (`on_termination` and `stop_and_reply` after notices) omitted from spec (differs from §5.4 outline); covered by 11.12.12
  unit tests
- `sysDead` and `deadLettered` are counters only (11.12.3)
- Decision stashing (11.12.6) modeled only as `decide` precondition, without explicit stash queue; FIFO release and discard
  conditions covered by 11.12.12 unit tests
- Watcher `p` is matched by name (`WATCHER`), not generation, so if `p` respawns before `tellRest`, the new `p` receives
  `Terminated` in the spec (implementation targets `ActorRef` id + generation; invariants do not read this; Devin finding, PR
  #291)

#### 11.12.12 Tests

| Category | Details |
|:---|:---|
| 13 Stage 4a rows from #251 audit | Fixed per audit in a red-phase test-only commit (triage; never weaker than upstream), mostly driving before checking `pre_start` results after `actor_of` |
| 2 recovery nesting depth tests | Pass unchanged (11.12.7) |
| Stage 3 bridge unit tests whose semantics change in 4a | `a_stop_asked_for_in_receive_ends_the_run_and_takes_effect_before_the_next_message` (4a does not `Yield` on `context.stop`; upstream stop is async), `stopping_an_actor_takes_the_run_that_waits_for_it` (in 4a that `Run` handles `Terminate`), `a_panic_in_pre_start_without_a_catcher_terminates_on_the_next_call` (11.12.10). All added in Stage 3 for §11.11.2's temporary bridge; updated to 4a behavior in red-phase test-only commit (documented in implementation PR) |
| `Suspend` in Stage 2/3 unit tests | Table in 11.12.9 |
| Unlisted tests failing due to async stop | #251's prototype kept stop synchronous, so tests relying on sync stop (checking terminated right after `stop`, immediate name reuse, default `pre_restart` child-stop order) are unlisted — e.g., `a_restart_of_one_child_keeps_the_other_child_stop_waiting`. As the first implementation step, run an audit matching #251 and get operational triage before red (without editing tests): (1) build prototype with both `Create` and `Terminate` async; (2) run full `cargo test --workspace` (including testkit) and post unlisted failures with upstream behavior and verdict; (3) manually inspect tests touching spawn/stop that still pass via `run_until_idle` for weakened coverage and record inspection scope in issue |
| New unit tests | Spawn: `pre_start` not yet run right after `actor_of`, name reserved at spawn (duplicate rejected), stop right after spawn runs `pre_start` then `post_stop`. Stop: parent stays open and ignores normal messages until `ChildTerminated` (T1), `post_stop` after children's (T2), mailbox closed when watcher gets `Terminated` (T3), watching parent gets name freed before `Terminated` (T4), `on_termination`/replies after notices (T5), stopping actor unwatches so no `Terminated` dead letters (T1), closing run drops cell outside lock (L3, verified via `Drop` sending to another actor), 2nd `Terminate` is no-op. Restart: ignores normal messages while waiting (including all-for-one siblings). Suspend: every row of 11.12.6. Start failure: waits for prior children before retry (`a_retried_start_does_not_keep_the_children_of_the_failed_attempt`), decides even if child closed in same run (decider panic fails parent), back-to-back retry `Create`s retry once per decision and decide 2nd failure (11.12.2). Decision stashing: child failure during parent `Recreation` waits until after second half without nesting restart (11.12.6); stashed failure for child removed by `pre_restart` is discarded without calling decider (11.12.6) |
| PBT (P5) | `mailbox_order_property_test.rs` passes with stops included; I8 still holds with async stop |
| Speed | Report §7.5 S1–S4 vs A (`74d8872`) and A0 (`7ecb3f5`); per-message path unchanged, expected within noise; non-blocking |

#### 11.12.13 Breaking Inputs and Impact

| Category | Input | Expectation |
|:---|:---|:---|
| Spawn | Stop right after spawn (`Create` followed by `Terminate`) | `Create` runs first in queue order → `pre_start` then `post_stop` (no `post_stop` if start failed) |
| Spawn | Send right after spawn | Normal message runs after `Create` |
| Spawn | Spawn child in `pre_start`, then fail | Child is in parent table; stopped and name freed before retry |
| Spawn | External `WeakActorSystem::spawn_child` under uncreated parent | Creates parent entry and reserves name; parent's `Create` updates strategy |
| Stop | Send to parent with children while stopping | Parent suspended; messages drain to dead letters on close |
| Stop | Spawn child under stopping parent | Rejected (`InvalidActorNameException::terminating`) as today |
| Stop | Stop already-stopped actor | No-op |
| Stop | Child termination hook tries to spawn under stopping parent | Rejected; `IllegalStateException` published once as today |
| Names | Reuse name right after stop | Rejected until parent processes `ChildTerminated` (matches upstream) |
| Restart | Restart with default `pre_restart` (stops all children) | `post_restart` waits for children; suspended meanwhile |
| Restart | All-for-one unfailed sibling waiting on children | Suspended at first half, resumed at second half |
| Failure | Start failure, `receive` failure, `Kill`, and each decision | Table in 11.12.6; no normal message reaches instanceless actor |
| Panic | Uncaught panic in `pre_start`, `post_stop`, or termination hook | Stage 3 unwind; next call terminates system |
| Shutdown | System shutdown while waiting on children | `stop_all` closes all as today (no `post_stop`; T6 in Stage 6) |
| Function ref | Stop function ref with children | Notifies watchers after children stop |

#### 11.12.14 Commands Run and Results (Design Time, 2026-11-27, `quint 0.32.0`)

| Check | Result |
|:---|:---|
| `scripts/quint-check-specs.sh` (CI settings: typecheck, `run`s, `quint run` 20 steps / 10k) | Exit 0 (`actor_termination.qnt` 20 passing, `mailbox_scheduling.qnt` 38 passing, transitions unchanged) |
| `actor_termination.qnt` `quint run --invariant=invariant` (`Fixed`, `rust` backend, 20 steps / 10k, 3 runs) | 0 violations on all 3 runs (max 21, mean 21.0) |
| Same (40 steps / 50k, 3 runs) | 0 violations on all 3 runs (max 41, mean 31.9; many traces exhaust budgets) |
| Same (`--backend=typescript`, 60 steps / 5k) | 0 violations (max 42, mean 31.7, seed `0x18a49f1e90a7d6`) |
| `quint run` from 12 faulty modes (20 steps / 10k, 3 runs each, `action init = initWith(<mode>)` in copy) | All 12 violated 3/3 |
| Reachability (`Fixed`, 20 steps / 10k, negating target state as invariant) | Reached all 6: `Recreation` wait, `Creation` wait, concurrent `p`+`c1` `Termination` wait, 2nd name generation, start failure closed before decision, `c1` start failure during `p`'s `Recreation` wait |
| `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` | 0 errors (Apache-2.0 header added to new spec) |
| Other CI checks (`cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, ledger/tools Python tests, Pekko baseline, `thumbv7em` `cargo check`, `syn-check`, `npm run check:aislop`) | All exit 0; `cargo test --workspace` 1,389 passed, 0 failed (no Rust edits); `syn-check` 0 violations |

After fixing independent design review findings (2026-11-27, `quint 0.32.0`; 11.12.16):

| Check | Result |
|:---|:---|
| `scripts/quint-check-specs.sh` | Exit 0 (`actor_termination.qnt` 24 passing: 9 positive, 15 negative controls; other specs unchanged) |
| `actor_termination.qnt` `quint run --invariant=invariant` (`Fixed`, `rust`, 20 steps / 10k, 3 runs) | 0 violations 3/3 (max 21, mean 20.99) |
| Same (40 steps / 50k, 3 runs) | 0 violations 3/3 (max 41, mean 33.8) |
| Same (`--backend=typescript`, 60 steps / 5k) | 0 violations (max 42, mean 33.6, seed `0x10f8605643e8a0`) |
| `quint run` from 15 faulty modes (20 steps / 10k, 3 runs each) | 14 modes violated 3/3 (`CreateInsideRestart` broke `recoveryNotNested`, `NotifyTwice` broke `noticesOnce`, `KeepSuspended` broke `settledMeansResumed` individually too, matching the 2 review mutations). `RetryUndecided` hit 3/9 at 20/10k (requires 3 aligned events), 6/6 at 30/50k, and hit at 40/200k; CI verifies deterministically via `retryUndecidedRetriesTwiceForOneDecisionTest` |
| Reachability (`Fixed`, 20 steps / 10k) | Reached 2 queued `Create`s, stashed child decision while parent suspended, stashed during parent `Recreation`, active restart, closed with 1 `post_stop`; reached `Create` behind undecided start failure (high 1) on 1 of 2 runs |
| `npm run check:aislop`, `license_headers.py --check` | Both exit 0 (no Rust edits) |

#### 11.12.15 Rejected Alternatives

- **Keep stop synchronous and eagerly finish `Create` before stop** (#251 prototype): touches only 13 tests but lacks T1 child
  wait and fails §6 Stage 4a (`Terminate`, T1–T5)
- **Run `create_initial` synchronously in start retry and parent restart second half**: caused depth 2 in #251 prototype
  (11.12.7)
- **Send `Resume` after start failure as in Stage 3 while `Create` ignores suspend**: if parent stops, instanceless child
  reaches suspend 0 before T1 `Terminate`; retry `Create` lifts suspend instead (upstream `finishCreate`)
- **Implement `StashWhenWaitingForChildren` in 4a**: no path delivers `Resume` etc. while waiting (11.12.5), leaving dead
  branches; defer to 4b
- **Keep `SystemMessage` `pub` until 4b/4c**: violates #253 completion criteria (Stage 3 review item 1); trim and re-add
  instead (11.12.9)
- **Publish closed-mailbox system messages as `DeadLetter` in 4a**: deferred to 4c with `Watch` per 11.12.3
- **Add wildcard selection in 4a**: deferred to 4c per 11.12.9

#### 11.12.16 Independent Design Review Findings (2026-11-27 Review of `d436bea`)

Verdict: changes requested (1 high, 3 medium, 4 low); overall shape (`Create`/`Terminate` as system messages, name
reservation/release, T1–T5, `resume_if_open` fix, depth 1, 4 `SystemMessage` variants, wildcards to 4c) aligned with upstream.

| Finding | Decision | Action |
|:---|:---|:---|
| High 1: 2 back-to-back retry `Create`s cause undecided retry and lost failure record in one run | Fix (option b) | Added undecided-failure no-op row to `Create` table (11.12.2); mark start failure decided when applied; documented why options a and c were rejected. Corrected review's claim that upstream cannot have 2 `Recreate`s (upstream can, staying safe via separate `Failed`s and `Suspend`, whereas 4a's single `after_run` slot drops the 2nd). Added `oneRetryPerDecision`, `RetryUndecided`, `twoQueuedCreatesRetryOncePerDecisionTest`, bumped `FAILS` 2 → 3, and added unit test in 11.12.12 |
| Medium 1: `recoveryNotNested` was an underived ghost flag making `CreateInsideRestart` tautological | Fix | Tracked active restarts `restarting` per actor (+1 first half, -1 second half) and `deepestRestart`, defining `recoveryNotNested` as depth <= 1; rewrote `CreateInsideRestart` to model #251's synchronous retry (11.12.7); removed `nested` flag. Noticed spec only gated decider panics during child wait and added full decision stashing while parent suspended (bottom row) |
| Medium 2: `notices` was a set, unable to count duplicate termination notices | Fix | Changed `notices`, `parentNotices`, and `postStops` to per-generation counts; added `noticesOnce`, `postStopOnce`, and `NotifyTwice` (matching review mutation) |
| Medium 3: No invariant catching lingering suspend | Fix | Added `settledMeansResumed` (verified on `Fixed` first; 11.12.14) and `KeepSuspended` (matching review mutation) |
| Low 1: Name reuse wording clashed with mailbox-less parents | Fix | Split 11.12.10 row between mailbox parents and guardians; scoped 11.12.4 wording |
| Low 2: `ChildTerminated` removal matching unspecified | Fix | Specified `ActorRef` id + generation match in 11.12.4 step 1 |
| Low 3: `sysDead`/`deadLettered` unasserted; T5 outside spec | Fix | Clarified 11.12.3 (delegated to `mailbox_scheduling.qnt` `systemMessagesConserved`) and added both to 11.12.11 simplifications |
| Low 4: "No-op if stopping" in `Terminate` ambiguous | Fix | Scoped 11.12.3 step 1 to `Termination` reason only; other reasons switch to `Termination` |
| Operations point (1): Async-stop audit as first implementation step | Fix (document) | Added 3 rules in 11.12.12 (both `Create` and `Terminate` async, full workspace run including testkit, manual review for silently weakened tests) |
| Operations point (2): 3 unit tests affected by removing `Suspend` | Fix (record) | Approved as triage per 11.12.9 with 2 conditions (separate test-only commit, cite review in implementation PR) |
| (Self-found) Child failure while parent is suspended | Add (needs review) | Found while fixing medium 1: stashing child decisions in parent's `ParentEntry` until parent suspend == 0 (discarded on close) per upstream `StashWhenFailed`/`StashWhenWaitingForChildren` (11.12.6), modeled as `decide` precondition; submitted for next review |

#### 11.12.17 Re-review Findings (2026-11-27 Review of `6a541e8`)

Confirmed all prior findings (1 high, 3 medium, 4 low) resolved and approved 11.12.6 child-failure stashing as matching
upstream. Two remaining findings, both fixed:

| Finding | Decision | Action |
|:---|:---|:---|
| Medium 1: Missing check when applying stashed decision for child already removed from parent table (upstream `getChildByRef`/UID check drops `Failed` from children stopped in `preRestart`) | Fix | Added `ActorRef` id + generation table check in 11.12.6 (discard without calling decider if absent) and added unit test in 11.12.12 |
| Low 1: Spec models stashing only as `decide` precondition without release order or discard state | Fix | Added 1 line to 11.12.11 simplifications; covered by 11.12.12 unit tests |

#### 11.12.18 Decisions Made in Stage 4a Implementation

Details settled during implementation (following Stage 3 precedent 11.11.13):

| What | Decided Shape | Rationale |
|:---|:---|:---|
| Tracking children being waited on | `ParentEntry` stores `dying` (children sent `Terminate`, upstream `shallDie`) separately from `waiting` reason; wait finishes when `dying` is empty | Upstream `Children.stop` adds any stopped child to `shallDie` and `faultRecreate` waits until `toDie` is empty (`FaultHandling.scala:114`); counting only children stopped in `pre_restart` missed children stopped before failure |
| Terminating flag | Childless `Terminate` also sets `waiting = Termination` before `finishTerminate`, replacing Stage 3's `stopping: bool` | Continues rejecting child spawns inside `post_stop` (`post_stop_cannot_create_an_explicitly_supervised_child`) |
| Resuming child after decider panic | Moved `Resume` from right after parent decision to end of parent restart's second half (via `ParentEntry::resume_after_restart`, sent only if child still in table; discarded if parent stops) | Sending immediately delivered `Resume` while parent was waiting on children in `Recreation`; upstream resumes children after `finishRecreate` |
| Suspending parent on decider panic | Suspend parent mailbox once when failing parent (`handleInvokeFailure` `suspendNonRecursive`), lifted at end of decision effect (11.12.6) | Applies "1 suspend per failure" to decider panics too; moved forward from first half (all-for-one siblings and surviving `Kill` children still suspend at first half) |
| Old behavior frame | Keep old instance's behavior frame in cell across first half and drop at end of second half | Frame stays alive past `post_restart` as in Stage 3, matching `RecoveryScope` depth tests |
| Failure record | Add child's strategy and inheritance flag to `Failure` alongside child, parent, kind, cause, sender, and restart count | Cell is unavailable when child already stopped at decision time (11.12.2); non-inherited strategies must be recorded |
| Polling stashed decisions | Track count of stashed failures and scan parent table after runs only when non-zero | Scanning all actors every run hurts per-message path; counter reduces empty-case cost to 1 comparison (11.12.19 S1–S7) |
| `PoisonPill` and `stop_and_reply` | `PoisonPill` pushes `Terminate` directly onto own system queue (end-of-run re-reservation picks it up); `stop_and_reply_after_termination` records reply and sends `Terminate` via `Executor::stop`, skipping failure decision if reply recorded | Achieves 11.12.3 behavior without `AfterRun` |
| Mailbox accessor | Added `Mailbox::is_open_and_suspended` | Needed for stashing check; separated from test helper `is_suspended` (which ignores closed state) |
| Unnamed top-level actors | Insert `$n` into `user_children` and remove on stop | Matches 11.12.2 step 2; duplicate-name check only applies to named spawns |
| Surviving `Kill` children | Exclude children in `dying`, waiting on children (`is_waiting`), or uncreated (`!is_created`) from sync restart in second half | Replaces Stage 3's `pending_stops` check and matches the next two rows (#254 comment 3; removed in Stage 4b, 11.13.9) |
| Restarting stopping or waiting actors | Do not restart terminating actors on `Restart`; skip waiting siblings in all-for-one and surviving `Kill` children | Upstream `faultRecreate` restarts only `isNormal` actors and stashes `Recreate` during waits (`StashWhenWaitingForChildren`); 4a lacks stashing (11.12.5) so skips (1 restart fewer than upstream; Devin review, PR #291) |
| Uncreated siblings in all-for-one | Leave siblings awaiting initial `Create` alone; send `Create` to decided start-failed siblings | Upstream `faultRecreate` falls through to `faultCreate` when instanceless, avoiding `post_restart` without `pre_start` (Devin review, PR #291) |
| Decider panic on cell-less parent | Send `Resume` to child immediately instead of recording `resume_after_restart` (function ref, guardian, stopped parent) | Cell-less parents never restart, so recording would leave child suspended; matches Stage 3 (Devin review, PR #291) |
| Function ref waiting on children | Treat as live (`is_live`) for watch while waiting so `watch` registers normally and notifies once on final child | Treating as dead sent an immediate unconfirmed `Terminated` plus a 2nd on final child (Devin review, PR #291) |
| Parent table mutations | Moved remove-child, mark-dying, and wait-all-children methods onto `ParentEntry` so mailbox and mailbox-less parents share `remove_child` | Avoids anemic domain model (`rich-domain-model`; Devin review, PR #291) |
| Testkit `TestFsmRef` | Mark handle started at end of `pre_start` (`FsmHandle::mark_started`, `has_started`, persisting across restarts); `TestFsmRef` loops `run_one` until started or stopped | Observable outside testkit for 11.12.10; factory invocation alone leaves start-failure decisions queued |

Tests triaged in the 11.12.12 audit and their fixes are tabulated in the implementation PR body (operational decision,
2026-11-27).

#### 11.12.19 Stage 4a Implementation Measurements (2026-11-27)

Protocol §7.5 (`scripts/stage1-bench.sh`, A = `main` merged into 4a branch `526e4f2`, B = implementation commit `e64d581`,
A0 = `7ecb3f5`). Used merged `main` instead of `74d8872` so #286 dead-letter fix is in both A and B and diff isolates 4a.
Started 06:00 JST, 1-min load average 22–30 (shared host). Non-blocking.

Because `actor_system_send_stage1_bench.rs` starts the clock immediately after spawn, async spawn in 4a includes `Create`
inside B's timer (100–10,000 `Create`s in S5–S7). Measured two ways without editing repo tests: (1) unmodified test, (2) copy
calling `run_until_idle` before starting the clock (script copies B's version to A and A0 so all three match):

| Scenario | (1) B/A | (1) B/A0 | (1) A/A Pair Ratios | (2) B/A | (2) B/A0 | (2) A/A Pair Ratios |
|:---|:---|:---|:---|:---|:---|:---|
| S1 | 0.989 | 0.825 | 0.998, 1.049, 0.993 | 0.994 | 0.892 | 0.965, 1.024, 0.989 |
| S2 | 0.971 | 0.937 | 1.037, 0.927, 1.101 | 0.908 | 0.984 | 0.830, 1.079, 1.024 |
| S3 | 0.870 | 1.499 | 1.064, 0.841, 1.098 | 0.874 | 1.529 | 0.895, 1.107, 1.060 |
| S4 | 0.916 | 1.456 | 1.037, 0.870, 1.051 | 0.882 | 1.696 | 0.807, 1.178, 0.913 |
| S5 | 0.950 | 0.306 | 1.025, 0.995, 1.051 | 0.925 | 0.312 | 0.929, 1.002, 0.993 |
| S6 | 0.965 | 0.042 | 1.127, 0.902, 1.070 | 0.881 | 0.044 | 1.025, 0.984, 0.997 |
| S7 | 0.927 | 0.004 | 0.956, 0.963, 1.113 | 0.865 | 0.004 | 0.926, 1.023, 0.957 |

All 7 B/A ratios were below 1 but within the A/A noise band (0.81–1.18), so no speedup is claimed. Per-message changes in 4a
were shrinking `Yield`'s table checks from 3 to 1, a single count comparison for stashed-decision polling, and 1 assignment
clearing failed-message sender. Condition 1 counts (`stage3` S1, testkit, S4) matched Stage 3 once spawn was excluded from
the counted window. B/A0 on S3/S4 reflects Stage 3's per-message lock sections (11.11.14), not 4a.
### 11.13 Decisions for Stage 4b ([Issue #254](https://github.com/fraktor-io/fraktor-rs/issues/254))

Premises for Stage 4b (summary list for this section):

1. **Queue where `Kill` is enqueued**: the target mailbox's normal message queue, not the system message queue. On the sender
   side, `Kill` is an ordinary message routed via `ActorRef.tell` (`ActorRef.scala:139` `tell` → `!`) through
   `Dispatch.sendMessage` (`dungeon/Dispatch.scala:172-179` `dispatcher.dispatch(this, msgToDispatch)`) into the target
   mailbox (`sendSystemMessage` at `:226-228` is a separate path). On the receiver side, `invoke` passes it as an
   `AutoReceivedMessage` to `autoReceiveMessage` (`ActorCell.scala:573-574`), where `:594` `case Kill => throw ActorKilledException("Kill")`
   triggers failure (11.13.1 table and 11.13.3 `Kill` row)
2. **`Escalate` is represented by panic**: do not add `Escalate` (or `Resume` directive) to `Directive`; pass decider panics
   to `handleInvokeFailure`. Public API (`Directive`) stays unchanged (11.13.4)
3. **Which execution writes `mark_dying` (marking a child row in parent's table as stopping)**:
   - Upstream: only parent's `Children.stop` `shallDie` (`dungeon/Children.scala:132-145`) writes `toDie`, gated by `:133`
     `childrenRefs.getByRef(actor).isDefined` so only the parent's own run writes it (`context.stop(child)`, `children foreach stop`
     in `terminate`/`faultCreate`, default `preRestart`, decision `Stop`). Self-stop (`context.stop(self)`), stopping a
     non-child, or `system.stop` on a non-top-level actor (`ActorSystem.scala:970-979`, `:977` calls `actor.stop()` only) do
     not enter `toDie`. `post_restart` failure writes via parent's `Stop` decision (`dungeon/FaultHandling.scala:298-302`)
   - Production at `644ba80`: `Executor::stop` (`executor_value.rs:2205-2220`, mark at `:2215`) marks the parent's table
     regardless of caller — parent run (`ActorContext::stop` on child, `stop_children_and_wait` `:2181-2187`, `apply_directive`
     `Stop`), target's own run (`ActorContext::stop` `actor_context.rs:575-577`), other actors' runs, or outside runs
     (`ActorSystem::stop` `actor_system_value.rs:419`, `WeakActorSystem::stop` `weak_actor_system.rs:236`). The `post_restart`
     failure branch in `finish_recreate` (`:4017-4026`, mark at `:4022`) marks from the stopping actor's own run;
     `handle_terminate` (`:2229-2241`) does not mark. Matches upstream when parent stops its own child
   - **Divergence from upstream**: non-parent stops also mark `toDie`, and writes from other actors or outside runs violate
     11.13.4 Rule 1 (only parent's run or that child's own run writes a row). Observable difference: on a child-preserving
     `pre_restart`, parent waits for a child stopped by a non-parent (measured on `644ba80` in PR #300 revision 2: stopping
     `g`'s child `x` via `system.stop` while `x` waits on `y` and restarting `g` produced `g:pre_restart`, `y:post_stop`,
     `x:post_stop`, `g:post_restart`, whereas upstream `g` has empty `toDie`, runs `finishRecreate` immediately at `:114`,
     and sends `Recreate` to `x` which hits `isNormal == false` → `faultResume(null)` or dead letters). **Fixed in
     [#347](https://github.com/fraktor-io/fraktor-rs/issues/347)** (design in 11.13.23); `post_restart` failure mark **fixed
     in #301** (becomes parent `Stop`). Both existed on `main` prior to #300
   - **Quint matches upstream for non-parent stops**: only parent steps (`handleTerminate`, `faultCreate`, `restartActor`)
     write `toDie` in `actor_termination.qnt`; `stop` only enqueues `Terminate`. Because `stop` covers both `system.stop` and
     `context.stop`, **parent stopping its own child inside `receive` (which upstream marks via `shallDie`) is not modeled**;
     only child-stopping `pre_restart`, `Terminate`, and `faultCreate` mark `toDie` (later in 11.13.23, decision `Stop` also
     marks `toDie` and invariant `restartWaitsForWhatTheParentStopped` verifies not waiting on non-parent stops). Stage 5
     execution concurrency is outside Quint and verified by unit tests (11.13.12)
4. **When failed sender is moved to child cell**: written once in the failing run right after 11.13.3 step 1 by `receive`
   failure, `Kill`, and start failure — never by decider panic (11.13.2). Public `ActorContext::sender` doc keeps its meaning
   (same value read in `receive`, `pre_restart`, and `post_stop`; only ownership moves to child cell)

Design delta for Stage 4b, reviewed independently by a separate model family before implementation (§6 intro). Covers §6 Stage
4b (`Failed`, `Suspend`, `Resume`, `Recreate`, all-for-one), the 2 depth-1 recovery tests from #254, 3 items carried over from
Stage 4a review (#254 comments: stashing `Recreate` while waiting on children, instanceless siblings in all-for-one, `Kill`
row), and differences deferred in 11.12.18. Upstream sources: `dungeon/FaultHandling.scala`, `ActorCell.scala` `systemInvoke`,
`dispatch/sysmsg/SystemMessage.scala`, `FaultHandling.scala` (`SupervisorStrategy`, `OneForOneStrategy`, `AllForOneStrategy`),
`dungeon/Dispatch.scala`, and `dungeon/Children.scala` (Pekko v2.0.0).

**Owner decision (2026-11-27): D4b-1 is A.** Upstream `finishRecreate` sends `Recreate` to all surviving children not stopped
by `pre_restart` (`FaultHandling.scala:278-300` `survivors`), and children of a failed actor are suspended until decision
(`handleInvokeFailure` `suspendChildren`, `faultSuspend`). Fraktor did neither since Stage 3 (restarting survivors only on
`Kill`, never suspending children). Stage 4b adopts both per upstream (11.13.6, 11.13.7).

Consequently, 2 assertions in `repeated_child_recovery_failures_do_not_nest_parent_recovery` (`executor_value_test.rs:519-520`,
`healthy_creations == 1` and post-restart value 1) expecting surviving child `healthy` not to be recreated on parent restart
diverge from upstream. Owner clarified that the 2026-11-26 "pass unmodified with depth 1" decision applies to the depth-1
assertion; the 2 `healthy` assertions rely on stronger-than-upstream behavior and go back to triage for the test owner (Opus)
to update to upstream behavior (`healthy` recreated on each parent restart; recorded in #254 and #251). Depth-1 flow is in
11.13.10.

Options compared prior to decision (kept for record):

| Option | Details | Outcome |
|:---|:---|:---|
| A (adopted) | Implement child suspend and survivor recreation per upstream; send the 2 `healthy` assertions to triage; keep depth-1 assertion unchanged | Matches upstream semantics |
| B (rejected) | Keep Stage 4a behavior (no child suspend; recreate survivors only on `Kill`) | Passes `run_recovery` unchanged but preserves semantic divergences (children run before parent decision; survivors not recreated), violating `docs/guides/porting-rules.md` |

In Quint, Option A satisfies `noReceiveUnderAFailedParent`, whereas omitting child suspend (`NoSuspendChildren`, half of B)
violates it, and suspending without recreating survivors (`NoSurvivorRecreate`) leaves children suspended
(`settledMeansResumed`; 11.13.11) — the two are a pair and cannot be split.

**Unchanged**: DeathWatch/termination callback tables, stash, and `stop_and_reply` replies stay in executor tables (Stage 4c);
`MailboxCell::Env` stays `Executor` and `ActorContext` keeps `&mut Executor` (removed at end of Stage 4); system shutdown
(`stop_all`, T6–T8) stays unchanged (Stage 6); single-threaded manual dispatcher only (multi-threaded in Stage 5); dropping
closed-mailbox system messages stays unchanged (Stage 4c). Stopping on `post_restart` failure keeps the same outcome
(11.13.15), but changes from pushing `Terminate` to the back of the queue to handling `Terminate` in the same run so stashed
`Recreate`/`Failed` (11.13.8) do not run ahead of `Terminate` (11.13.6).

#### 11.13.1 Overall Shape

| Item | Current (Stage 4a, `main` `174052c`) | Stage 4b |
|:---|:---|:---|
| Failure recording | Record in single `after_run` slot; executor decides after `run` (`finish_run` `decide`) | Run upstream `handleInvokeFailure` inside failing run: suspend self, send `Suspend` to children, enqueue `Failed` to parent (11.13.3); delete `after_run` |
| Queue for `Kill` | Enqueue as normal message to target mailbox; executor decides via `handle_kill` | Sender enqueues to normal queue (`ActorRef.tell` → `Dispatch.sendMessage`, `dungeon/Dispatch.scala:172-179`; `sendSystemMessage` at `:226-228` is separate). Receiver `autoReceiveMessage` throws `ActorKilledException("Kill")` (`ActorCell.scala:573-574`, `:594`), failing target and enqueuing `Failed` to parent's system queue (11.13.3) |
| Decision | Run by executor; stashed in `ParentEntry.held` while parent suspended and polled by `release_held_failures` | Run inside parent's run handling `Failed` (upstream `handleFailure`; 11.13.4); stashing uses parent's system message stash (11.13.8) |
| Restart | Executor runs first half (`restart_cell`), second half runs in parent if waiting on children | Child's run handles `Recreate` from its queue (upstream `faultRecreate`, `finishRecreate`; 11.13.6) |
| Start retry | Send `Create` (discarding 2nd via undecided/decided flags) | Send `Recreate`, falling through to `faultCreate` when instanceless; `Create` is sent only once on spawn |
| Children of failed actor | Not suspended | Suspended via `Suspend` (upstream recursive suspend; 11.13.7) |
| Spawning under suspended parent | Child not suspended | Enqueue `Suspend` behind child's `Create` equal to parent's suspend count (upstream `Children.makeChild`, `Children.scala:340`; 11.13.7) |
| Surviving children | Synchronously restarted in second half only on `Kill` | Second half sends `Recreate` for every failure (11.13.6) |
| Decider panic | `pending_decider_failures`, `fail_supervisor`, `apply_supervisor_failure`, `resume_after_restart` | Parent's own `handleInvokeFailure` inside parent's run (upstream `Escalate` / throwing `handleFailure`; 11.13.4); failed child gets survivor `Recreate` from parent's second half |
| All-for-one | `apply_all_for_one` skipping waiting siblings and leaving uncreated siblings to initial `Create` | Send `Suspend` and `Recreate` to all siblings (upstream `restartChild(suspendFirst = true)`; 11.13.5) |
| System messages arriving while waiting on children | No stashing (paths omitted) | Stash via upstream `shouldStash` and drain ahead of remaining queue once state clears (11.13.8) |
| Stop on `post_restart` failure | Push `Terminate` to back of queue (`self.stop`) | Process `Terminate` inside the same run (11.13.6) |
| Where suspend count changes | Executor mutates at start of restart first half (I4 exception; 11.12.5) | Only inside own run (satisfies I4) |
| `Next::Yield` | Returned on failure, `Kill`, `pending_decider_failures` | Never returned; suspended mailbox already skips normal messages (11.13.3) |
| Restart count (`RestartHistory`) | Held on child cell; copied into `Failure` | Held on parent table's child entry (upstream `ChildRestartStats`; 11.13.4) |
| `SystemMessage` | 4 variants (`Create`, `Resume`, `Terminate`, `ChildTerminated`) | 7 variants (add `Suspend`, `Recreate`, `Failed`; `Resume` carries `caused_by_failure`; 11.13.2) |
| Quint | `actor_termination.qnt` `decide` (executor decision) | Remove `decide`; model `Failed`, `Suspend`, `Resume`, `Recreate`, and stashing (11.13.11) |

Removed: `after_run`, `finish_run` `decide` and `release_held_failures`, `ParentEntry.held`, `held_failures`,
`take_releasable_failure`, `ParentEntry.resume_after_restart`, executor paths `apply_decision` and `restart_child`,
`restart_cell` `suspend_first`, `pending_decider_failures`, `finish_boundary`, `apply_pending_decider_failures`,
`apply_supervisor_failure`, `StartFailure::Undecided`/`Decided` (and `mark_start_failure_decided`), `finish_recreate`'s
`Kill`-only and decided-start-failure `Create` branches, `Failure`'s `restart_count`/`own_strategy`/`strategy_inherited`/`sender`
(11.13.4), and `Mailbox::is_open_and_suspended`/`MailboxStatus::is_open_and_suspended` (replaced by `suspend_count` and
`is_suspended`; 11.13.8). Whether to drop `Next` from `MailboxCell::invoke` is decided in implementation (do not leave unused
arms under suppressions).

#### 11.13.2 Shape of `SystemMessage`

| Variant | Payload | Sender | Upstream |
|:---|:---|:---|:---|
| `Create` | None | Spawn (11.12.2) | `Create(None)` |
| `Terminate` | None | Stop entry points (11.12.3) | `Terminate()` |
| `ChildTerminated { child }` | Child `ActorRef` | Child `finishTerminate` (11.12.4) | Parent portion of `DeathWatchNotification` |
| `Suspend` | None | Failed actor (to children), `faultSuspend` (to children), all-for-one (to siblings), spawn under suspended parent (parent's suspend count; 11.13.7) | `Suspend()` (`StashWhenWaitingForChildren`) |
| `Resume { caused_by_failure: bool }` | Whether reply to failure | `faultResume` (to children), decider panic under mailbox-less parent (11.13.4) | `Resume(causedByFailure)` (`StashWhenWaitingForChildren`) |
| `Recreate { cause: RestartCause }` | Restart cause (existing `RestartCause`) | `Restart` decision, all-for-one, `finishRecreate` (to survivors) | `Recreate(cause)` (`StashWhenWaitingForChildren`) |
| `Failed(Failure)` | Failed child `ActorRef` (id + generation), `FailureKind`, cause name and message | Failed actor (to parent) | `Failed(child, cause, uid)` (`StashWhenFailed`, `StashWhenWaitingForChildren`) |

`Failure` drops the 4 fields no longer needed for decisions (`restart_count`, `own_strategy`, `strategy_inherited`, `sender`):
restart counts and child strategy come from the parent table (11.13.4), and the failed message's sender lives on the child
cell (11.12.3, matching upstream `currentMessage`). It is written once in the failing run right after 11.13.3 step 1 (around
suspending the cell, before enqueuing `Failed` to parent) for `receive` failure (`invoke`), `Kill` (`invoke`), and start
failure (`create_now` — removed in #311 since upstream `failActor` sets `currentMessage` to `null`; 11.13.22). Not written
on decider panic (perpetrator is child, parent's `sender()` stays unchanged; 11.13.4 steps 1–4). `Failed` is added to the enum
in this stage per 11.12.9; `Watch`, `Unwatch`, and `DeathWatchNotification` wait for Stage 4c; `Supervise` is omitted
(11.12.9).

#### 11.13.3 Failure (`handleInvokeFailure`)

Failures are handled inside the failing run in the order of upstream `handleInvokeFailure` (`FaultHandling.scala:215-245`):

1. Suspend own mailbox (once)
2. If not already awaiting a failure decision (upstream `!isFailed`), record perpetrator on the cell (self for own failure,
   or the child for decider panic during child `Failed`; 11.13.4)
3. Send `Suspend` to all children in parent table, skipping only a child recorded as perpetrator in step 2 of **this** call
   (that child is already suspended by its own failure). If already failed (step 2 skipped), send `Suspend` to all children
   including any previously recorded perpetrator ("Second failure while already failed" below)
4. Enqueue `Failed` to parent's queue (mailbox-less parents — guardians, function refs — decide in place; 11.13.4)

Failure kinds and sites:

| Failure | Site | Difference from Current |
|:---|:---|:---|
| `receive` failure (under catcher) | `invoke` | Runs steps 1–4 and returns `Continue` instead of recording `after_run` + `Yield`; suspended mailbox skips further normal messages (I4, `noInvokeWhileSuspended`) |
| `Kill` | `invoke` (target's normal queue) | Same (`FailureKind::Killed`). Upstream `Kill` is a normal message (`ActorRef.tell` → `Dispatch.sendMessage`, `dungeon/Dispatch.scala:172-179`; `sendSystemMessage` at `:226-228` is separate), thrown as `ActorKilledException` in `autoReceiveMessage` (`ActorCell.scala:573-574`, `:594`), not a system message and never stashed (11.13.8). Enqueued only by sender (`ActorRef::tell` `Kill`) and `stop_and_reply` `self`, never by parent; target fails and enqueues `Failed` to parent |
| Start failure (`Create` and retry `create`) | `create_now` | Same (`FailureKind::Initialization`); keeps start-failed marker (instanceless), drops undecided/decided distinction |
| Decider panic | Parent's `Failed` handler | Parent steps 1–4 with child as perpetrator (11.13.4) |
| Child termination hook failure | Parent's `ChildTerminated` handler | Currently publish only (11.12.4 step 2); now runs steps 1–4 after publish (`FaultHandling.scala:327-339` `handleInvokeFailure(Nil, e)`, `FailureKind::MessageHandling`), including spawn rejection under stopping parent. Publishes twice with different messages (table below) |

Two publishes on child termination hook failure (upstream `FaultHandling.scala:337-338`):

| # | Emitter | Cause Name and Message | Upstream |
|:---|:---|:---|:---|
| 1st | This actor's run, this actor's path | Unchanged: `IllegalStateException` `"handleChildTerminated failed"` (`HANDLE_CHILD_TERMINATED_FAILED_MESSAGE`) | `publish(Error(e, self.path, clazz(actor), "handleChildTerminated failed"))` |
| 2nd | Grandparent's `Failed` decision (11.13.4 step 2), failed child's (this actor's) path | Original failure carried in `Failed`: `IllegalStateException` `"cannot create children while terminating or terminated"` (`TERMINATED_MESSAGE`) for spawn rejection, or `RuntimeException` + panic message for hook panic | `logFailure` `Error(cause, child.path, …, cause.getMessage)` |

The 2nd publish must not carry `"handleChildTerminated failed"`: ported `supervisor_misc_spec.rs`
(`EventFilter::typed("IllegalStateException").with_message("handleChildTerminated failed")`, upstream
`SupervisorMiscSpec.scala:160` `occurrences = 1`) and `actor_system_value_test.rs` count by message and continue matching 1.

If 2 failures occur in one run (e.g., subsequent system message also fails), steps 1–4 run each time (2 suspends, 2 `Failed`
messages decided separately). 4a's "at most 1 failure per run" (11.12.8) existed only for `after_run`'s single slot and is
removed. When `stop_and_reply` has recorded a reply, skip decision as today (`Terminate` is queued; 11.12.3).

**Second failure while already failed** (2nd steps 1–4 while awaiting a decision): Upstream `handleInvokeFailure`
(`dungeon/FaultHandling.scala:215-234`) computes `skip` at `:220-224`:

- `:221`: if handling child `Failed` and `!isFailed`, `setFailed(child)` and skip only that child
- `:222`: if `!isFailed`, `setFailed(self)` and skip none
- `:223`: **if already `isFailed` (`:73`), skip none** (`case _ => Set.empty`) and do not overwrite the prior perpetrator

`suspendChildren(exceptFor = skip ++ childrenNotToSuspend)` (`:225`, `dungeon/Children.scala:209-214`) sends `suspend()` to
all children not in `exceptFor`, so on the 2nd failure the prior perpetrator child also receives `Suspend`:

- 1st failure (parent `p` decider panics on child `c`'s `Failed`): skips `c`, sends `Suspend` to other children (`c` has 1
  suspend from its own failure)
- 2nd failure (e.g., failed `p`'s `ChildTerminated` hook panics): sends `Suspend` to `c` too (`c` now has 2 suspends); `p`
  sends 2 `Failed(p)` to its parent
- When `p`'s parent restarts `p` twice, `p`'s `finishRecreate` (`:293-294`) sends 2 `Recreate`s to surviving `c`, pairing 1-for-1
  with `c`'s 2 suspends (11.13.6 final paragraph); `c` stays suspended until the 2nd `Recreate` (verified from upstream code)

Quint `failActor` (`actor_termination.qnt:371-380`) matches: `skip` holds perpetrator only when `first = a.failed == ""`,
otherwise empty.

**Production at `65c9ee1` diverged here** (PR #300 pre-merge reading item 2; regression from `main`): `handle_invoke_failure`
read the stored perpetrator and skipped it on the 2nd failure too, leaving `c` with 1 suspend across 2 `Recreate`s. Fixed in
PR #300 (squash `ff3b742`) so only a perpetrator recorded on this call is skipped, verified by
`a_second_failure_while_failed_suspends_the_first_perpetrator_too` (`stage4b_tests/recreate_test.rs`, 11.13.18 item 9).

#### 11.13.4 Decision (`Failed` Inside Parent's Run)

When parent's run handles `Failed` (upstream `handleFailure`, `FaultHandling.scala:305-325`):

1. Decide only if the failed child is still in parent's table with matching `ActorRef` id and generation; otherwise discard
   (upstream "dropping Failed from unknown/old child"; moves 11.12.6 check into `Failed`)
2. Publish failure (current `publish_child_failure`)
3. Choose strategy per "Spawn strategy vs parent strategy precedence (#350)" below: use child's spawn-time strategy (stored
   in parent table's child entry) if given, else parent's `supervisor_strategy` (`ParentEntry.strategy`); top-level parents
   follow #300's rules below. Run decider under catcher (`decide_catching`). **Never use the failed child's own
   `Actor::supervisor_strategy` (for its own children) to decide that child's own failure** ("Only the parent's strategy
   decides" below)
4. Apply decision:

| Decision | One-for-One | All-for-One |
|:---|:---|:---|
| `Restart` (within limit) | Send `Recreate` to child (`restartChild(suspendFirst = false)`) | 11.13.5 |
| `Restart` (limit exceeded), `Stop` | Send `Terminate` to child | Send `Terminate` to all children |
| Decider panic | Fail parent (11.13.3 steps 1–4 with child as perpetrator); child waits suspended | Same |

#349's dedicated runs exercise guardian stopping `p` on budget exhaustion and all-for-one parent stopping both children;
queue and termination observations are in 11.13.17 (b).

**`Escalate` is represented by panic**: Upstream `Directive` has 4 variants (`Restart`, `Stop`, `Resume`, `Escalate`), where
`Escalate` fails the parent via `if (!handleFailure(...)) throw f.cause` (`dungeon/FaultHandling.scala:314`,
`actor/FaultHandling.scala:385-387`). Fraktor's `Directive` (`supervision/directive.rs`) has only `Restart` and `Stop`.
Stage 4b does **not** add `Escalate` or `Resume` to `Directive`; decider panic substitutes for `Escalate`: `decide_catching`
(`executor_value.rs:3116-3135`, catching at `:3127` and converting to `Err(message)` at `:3132`) feeds parent's
`handleInvokeFailure` (11.13.3 steps 1–4) with child as perpetrator, mirroring upstream `throw f.cause` caught by
`systemInvoke` (`ActorCell.scala:542-544`). Without `Resume` directive, `Resume` is sent only after decider panic under a
function ref parent (11.13.7). Decider panic on `/user` guardian fails `/user` and terminates the system (#335, 11.13.21).
Adding `Escalate` to `Directive` waits until after #301; Stage 4b keeps public API unchanged.

After a decider panic, the child's fate follows parent's decision: if parent restarts without stopping the child in
`pre_restart` (default `pre_restart` stops all children), parent's second half sends survivor `Recreate` (11.13.6),
restarting or retrying creation; if parent stops or `pre_restart` stops it, `Terminate` stops it. This unifies 4a's two
separate paths (`resume_after_restart` and decided-start-failure `Create`) into upstream's single survivor `Recreate`.

**Only the parent's strategy decides ([#319](https://github.com/fraktor-io/fraktor-rs/issues/319), [#332](https://github.com/fraktor-io/fraktor-rs/issues/332); `c6a52e7` fix)**:

Here "parent's strategy" means the strategy the deciding parent applies to the child (including a spawn-time strategy passed
for that child, which in fraktor substitutes for overriding `supervisorStrategy` in Pekko — see #350 below). What this section
rejects is using **the failed child's strategy for its own children** to decide that child's own failure.

Upstream lines:

- Only the deciding parent's `supervisorStrategy` decides a child's failure (`dungeon/FaultHandling.scala:313-314`
  `actor.supervisorStrategy.handleFailure(this, f.child, …)`). A child's `supervisorStrategy` governs only its own children
- Top-level actors (children of `/user`) are decided by `/user`'s strategy (`Props(classOf[Guardian], guardianStrategy)`,
  `ActorRefProvider.scala:580`, `:534`), defaulting to `SupervisorStrategy.defaultStrategy` (`actor/FaultHandling.scala:98-100`,
  `:218-223` → `Restart` on `Exception`)
- `handleInvokeFailure` always sends `Failed` to parent (`dungeon/FaultHandling.scala:226-234`), with no silent skip branch

Two divergences in `c6a52e7` (neither in upstream):

1. When all-for-one did not return early (`890918a` `executor_value.rs:3656-3666`), parent had no custom decider, and the
   failure was not an escalation (`:3673` `!inputs.escalation`), `choose_decision` ran **the failed child's own child
   strategy** (`DecisionInputs.own_strategy` = `parent_entry(&failure.child).strategy`, `:3672-3678`; same in `inline_decide`
   `:3583`). Removed completely in `644ba80`
2. When that decider panicked and the deciding actor had no parent, `handle_failed` set `tell_parent = false` (`:3560`),
   returning from `handle_invoke_failure` (`:3522-3524`) without notifying parent and leaving actors suspended forever

Observable differences (measured on `890918a` in PR #300 review; upstream and `main` both agree):

- A failing `parent` with a panicking decider for its own children ran that decider on its own failure and left top-level,
  `parent`, and `child` suspended forever (`["child:pre_start"]`, suspends `[1, 1, 1]`), which
  `a_message_to_a_child_under_a_failed_parent_waits_for_the_decision` in `stage4b_tests.rs` accidentally passed on
- A top-level actor with a `Stop` decider for its own children stopped on its own failure, whereas `main` and upstream
  restart it (`top:pre_restart`, `top:post_restart`)

Correct (upstream) behavior:

- **Decider panic**: When parent P's decider panics on child C's `Failed`, P fails (11.13.3 steps 1–4, perpetrator C, skipping
  C for `Suspend`) and **always** notifies P's parent (mailbox `Failed(P)` or inline guardian decision). P's parent's strategy
  (or P's spawn strategy per #350; `/user` strategy if top-level per #335, 11.13.21) decides — never P's own strategy. Default
  `Restart` restarts P and sends survivor `Recreate` to C if not stopped in `pre_restart`, so `ping` runs once after
  `child:post_restart`
- **Top-level actor T with `Stop` decider for its children**: T's own failure is decided by `/user`'s strategy (#335, 11.13.21;
  prior to fix, decided by T's spawn `default_strategy` at `644ba80` `executor_value.rs:1527`, `:1888`), defaulting to
  `Restart`; T's decider applies only to T's children
- **`Restart` applies only when `guardian-supervisor-strategy` is default**: configuring `StoppingSupervisorStrategy` stops
  top-level actors on failure (`ActorSystemSpec.scala:353-374`). Fixed in #335 (11.13.21) via `ActorSystemSetup`
  `GuardianSupervisorStrategy` (default `default_strategy`) as `governing` in `inline_decide`; #332's red expectation assumes
  the default

Implementation fixes landed in `644ba80` ("decide a failure with the parent strategy only"; before = `890918a`, after =
`644ba80` in `executor_value.rs`):

| Location (`890918a` lines) | Fix | `644ba80` Shape |
|:---|:---|:---|
| `DecisionInputs.own_strategy` (`:294-295`) | Delete field | Deleted; `DecisionInputs` at `:290-304` (`governing`, `spawn_strategy`, `count`, `escalation`, `parent_not_top`) |
| `decision_inputs` (`:3621-3636`, `:3623`) | Stop reading failed child's `ParentEntry`; drop doc line `:3613-3614` | `:3607-3615`, no child `ParentEntry` read, doc line removed |
| `inline_decide` (`:3577-3600`, `:3583`) | Remove `own_strategy`; parentless input uses `cell.strategy()`, count, `escalation` | `:3565-3589` (`governing: None`, `spawn_strategy: Some(cell.strategy())`, count, `escalation`, `parent_not_top: false`) |
| `choose_decision` (`:3655-3699`, `:3672-3678`) | Delete `own_strategy` branch, doc `:3644-3647`, and `Decision::DeciderPanicked::from_child_strategy` (`:313-316`) | `:3631-3669`, `speaks` at `:3651`, `Decision::DeciderPanicked { message }` (`:307-314`) |
| `handle_failed` (`:3546-3566`, `:3558-3560`) | Remove `tell_parent`; always pass decider panic to `handle_invoke_failure` | `:3535-3554`, `:3547-3552` always calls `handle_invoke_failure` |
| `handle_invoke_failure` (`:3496-3533`) | Remove `tell_parent` parameter, early return `:3522-3524`, doc `:3492-3495` | `:3489-3524`, `:3514` `match cell.parent()` always notifies parent (or `inline_decide`) |

This removes `own_strategy` from both `Failure` (11.13.1) and decision inputs. Disabling `own_strategy` in the reading pass
failed only the 1st test above. `speaks` (`644ba80` `:3651`, governing when spawn strategy's decider participates) was left
unchanged in this fix.

**Spawn strategy vs parent strategy precedence ([#350](https://github.com/fraktor-io/fraktor-rs/issues/350); owner decision, 2026-11-28)**:

- Upstream classic has no per-child spawn strategy: parent's single `supervisorStrategy` decides (`dungeon/FaultHandling.scala:313-314`,
  `Props` has no strategy). Testkit `childActorOf(props, strategy)` assigns parent `testActor`'s `supervisorStrategy`
  (`TestKit.scala:131-134`, `TestProbeSpec.scala:68-87`, `Supervisor.scala:20`)
- In fraktor, `ActorContext::actor_of` inherits parent's `Actor::supervisor_strategy`, while `actor_of_with_strategy`,
  `WeakActorSystem::spawn_child`, and `try_spawn_child` pass an explicit strategy; precedence is a fraktor public API rule
- **Rules** (`handle_failed`, `inline_decide`, `choose_decision`):
  1. When the deciding parent's cell has a parent ref, or the deciding parent is a function ref, decide solely by the explicit
     spawn strategy (its custom decider if present, else its policy; all-for-one scope from that strategy)
  2. If no spawn strategy was specified, decide by parent's strategy; child's own `supervisor_strategy` applies only to its
     children
  3. When the deciding parent is a system-spawned top-level actor (no parent ref on cell), choose in order: (a) all-for-one
     from parent strategy, then spawn strategy; (b) parent's custom decider; (c) spawn strategy's custom decider on child
     init failure or escalation; (d) policy only from spawn strategy, then parent strategy, else default policy. A top-level
     actor's **own** failure is decided by `/user` (applying (a)–(d) with `/user` as parent if spawned via `spawn_child` with
     explicit strategy; 11.13.21)

Measurements (2026-11-28 in throwaway worktree, recorded in coordinator memo `check-350-origin.md`):

- #350's 3 red tests (11.13.18 item 8) failed identically on `main` `18f6690`, `1515131`, and `c6a52e7` because they place
  `middle` under top-level `guardian` (`parent_not_top == true`), not distinguishing #300 from `main`
- A probe with top-level parent (default strategy) and child with `Stop` decider failed on `main` and `1515131` (decider
  called once) and passed on `c6a52e7` (not called): for top-level parents, #300 is closer to upstream than `main` (Rule 3)
- Applying a throwaway fix for the 3 tests onto `d35ca6d` broke 19 existing tests from `main` (15 lib, 3
  `actor_life_cycle_spec.rs`, 1 `fraktor-testkit` `test_probe_spec.rs`) written for Rule 1

**Reading error corrected** (revision 2, `51319c2`): reading code alone misclassified spawn strategy as "not parent's
strategy" and `speaks` as a #300 divergence; measurements showed it matches `main` as fraktor's equivalent of overriding
`supervisorStrategy`.

**Code aligned with rules in `57ea251` and `d39b871`**: `choose_decision` at `46073e9` checked parent all-for-one and custom
decider before spawn strategy even for non-top-level parents. `57ea251` and `d39b871` added Rule 1's early return at the top
of `choose_decision` (`65c9ee1` `:3679-3686`):

- When `parent_not_top` is true and the child has a spawn strategy, decide **solely** by that strategy (decider or policy via
  `decide_catching` → `SupervisorStrategy::decide_for_child`, `:3888-3900`; all-for-one via `spawn.is_all_for_one()`, `:3682`),
  matching `main`'s `strategy_for`
- Inherited children (no spawn strategy) fall through to Rule 3 (a)–(d), where parent's strategy decides (Rule 2)
- Function ref parents (`child_actor_of*`) take the `parent_not_top == true` branch (`inline_decide` `function_refs.contains`)

Verified (PR #300 pre-merge reading, `65c9ee1`, Opus 5.5): removing the early return breaks 7 tests (the 3 Rule 1 tests in
`stage4b_tests.rs:293`, `:337`, `:388` plus 4 others), though forcing `spawn.is_all_for_one()` (`:3682`) to `false` broke no
test (reading m2; all 3 spawned one-for-one); added test in 11.13.18 item 9.

The #350 row in `docs/pekko-differences.md` (`pekko-diff-list` branch) claiming PR #300 regressed Rule 1 referred to
`46073e9` and no longer applies to `65c9ee1` (outside #300, not edited here).

Quint (`actor_termination.qnt`) is unaffected by these rules: it models only decision direction (`d`, `rd`) and whether `p` is
all-for-one (`afo`), not which strategy's decider runs, and stays consistent with `decideWithInstance`. Outside the model:
per-sibling spawn strategies (`afo` is shared across `p`'s children) and strategy precedence (Rules 1–3).

Because Quint omits decider identity, `c6a52e7` divergence 1 is outside the model, while divergence 2 is modeled as negative
control `UntoldEscalation` (11.13.11) on `p` (child of `ROOT`, one-for-one, non-escalation failure, `d = DEscalate` → silent
skip; escalation and all-for-one still notify, pinned by `untoldEscalationStillTellsAnEscalatedFailureTest`). Unmodeled
remainder: `p`'s own decider panicking at the same position (model cannot distinguish the two deciders).

**Storing restart counts in parent table**: Upstream keeps restart counts and time windows in parent's `ChildRestartStats`
because parent's run reading child's cell would race with child's run in Stage 5. Stage 4b moves `RestartHistory` from child
cell to parent table's child entry (name, `ActorRef`, `RestartHistory`, optional spawn strategy), created on spawn and removed
on `ChildTerminated` (11.12.4). Eliminates 4a's snapshot copy into `Failure` (11.12.2): `Failed` is queued ahead of
`ChildTerminated` and decided if still in table, or discarded after `ChildTerminated` if stashed while parent was suspended
(matching upstream).

**Which run writes which table** (race-freedom rules for Stage 5, explaining 11.13.15):

1. **Only the parent's run or that child's own run may write a child row in the parent table.** A child run never reads/writes
   sibling rows, and a parent run never reads child cells (no 4a `restart_count`)
2. Under Rule 1, 4 sites write child rows (upstream: 1–3 and parent side of 4; lines in `644ba80` `executor_value.rs`):
   1. Parent run: update restart count in `Failed` (`requestRestartPermission`, `actor/FaultHandling.scala:56-62`; all-for-one
      short-circuits via `forall`, 11.13.5)
   2. Parent run: `mark_dying` when stopping own child (`ParentEntry::mark_dying` `:250-254`; upstream `Children.stop`
      `shallDie`, `dungeon/Children.scala:132-145` — sole `toDie` writer upstream)
   3. Parent run: delete child row on `ChildTerminated` (`handle_child_terminated` `:2319-2343`, `removeChild`; or
      `child_ended_under` `:2303-2310` for mailbox-less parents)
   4. Child run: `mark_dying` on `post_restart` failure (`finish_recreate` `:4022`, own row only; **diverges from upstream**,
      fixed in #301 per Premise 3)

   In `644ba80`, `Executor::stop` (`:2205-2220`, mark `:2215`) also marks on non-parent stops (other actors and outside runs
   violate Rule 1; **diverges from upstream**, fixed in #347, 11.13.23). No Stage 4b operation reads/writes sibling rows from
   a child run.

**Mailbox-less parents**: Guardians and function refs run steps 1–4 inline inside the failed child's run (`Restart` enqueues
`Recreate` to child). Decider panic splits by parent (#335, 11.13.21): function ref publishes once and sends
`Resume { caused_by_failure: true }` to created child (leaving failed-start child as-is; 11.12.18); `/user` fails `/user`,
stops all top-level actors, and terminates the system after the last stops.

**Effect of `Restart` on guardian child `Failed`** (from upstream): Upstream `/user` is a real actor under root guardian
(`ActorRefProvider.scala:565-591`), whose `rootGuardianStrategy` (`:525-529`) always returns `SupervisorStrategy.Stop` — so
**upstream always stops `/user` on `/user` failure**, while `/user`'s own `guardianStrategy` (`:534`, `:580`, default
`defaultStrategy`) decides its **children** (including `Restart`). Fraktor mirrors this without a guardian cell (#335,
11.13.21): **guardian's own failure never yields `Restart`**.

**Design consequences**:

- **Guardian child `Failed`**: guardian decides inline, enqueueing `Recreate` on `Restart` or `Terminate` on `Stop`
- **Guardian's own failure** (`/user` decider panic or `Kill` to `/user`): fixed in [#335](https://github.com/fraktor-io/fraktor-rs/issues/335)
  (11.13.21). Mirrors root guardian `Stop` (`ActorRefProvider.scala:525-529`): emits 2 `Error`s (`guardian failed, shutting
  down system` and `/user` path failure), stops `/user` (sending `Terminate` to all top-level actors so `post_stop` runs
  deepest-first, rejecting new top-level spawns), and runs `stop_all` after the last top-level stops. `PoisonPill` to `/user`
  stops `/user` without emitting errors. Upstream basis: `ActorSystemSpec.scala:331-337`, `:353-374`, `:376-392`,
  `ActorRefProvider.scala:525-534`, `:565-591`. Remaining system-shutdown gap (dropping `/system` without `post_stop`) is
  fixed in #271 (11.13.21). Quint routes `rootDecide` `DEscalate` to `stopGuardian` and limits `underAnAbandonedStart` to
  function-ref parents (11.13.21)
- **Child termination hook failure under guardian parent**: runs steps 1–4 inside parent's run (11.13.3), guardian decides
  inline, branching on whether parent is stopping:
  - **C7 (non-stopping parent)** (`a_panicking_child_terminated_hook_leaves_the_parent_alive_and_logs_once`): parent is a
    guardian child, so `Restart` restarts parent and it keeps answering `ping`/`pong` (verified by
    `a_child_terminated_hook_failure_makes_the_parent_fail` in `stage4b_tests.rs`)
  - **C11 (stopping parent)** (`be_able_to_create_a_similar_kid_in_the_fault_handling_strategy`): spawn rejected
    (`dungeon/Children.scala:313-314`), `terminate` already called `setFailed(self)` (`dungeon/FaultHandling.scala:205`),
    `handleChildTerminated` continues to `finishTerminate()` (`:345-348`), so parent stops before guardian's `Recreate`
    arrives (confirmed `parent_terminated=true` on `890918a`; Quint also forbids `spawn` under `Termination`, 11.13.11)
  Handling of both tests is in 11.13.13 items 2 and 3.

**Single-source placement**: Behavior of child termination hook failure (2 publishes, steps 1–4, enqueuing `Failed`) lives
solely in 11.13.3; 11.13.4 covers only the parent decision path; 11.13.12 and 11.13.13 point back to 11.13.3 and 11.13.4.

With 4b's recursive suspend, children of an abandoned failed-start child stay suspended (unlike 4a); Quint `settledMeansResumed`
excludes children under such a node (11.13.11).

**When parent strategy is read**: Decisions run inside parent's run only when parent has an instance (`Failed` is stashed while
suspended, 11.13.8; parent's `Create` precedes `Failed`), eliminating 11.12.2's FIFO scheduling assumption (verified by Quint
`decideWithInstance`).
#### 11.13.5 All-for-One

Upstream `AllForOneStrategy.processFailure` (`actor/FaultHandling.scala:554-567`: `:562` `forall`, `:563` `restartChild`,
`:565` `context.stop`): `Restart` is granted only when every child in the parent table is granted restart permission
(`children.forall(_.requestRestartPermission(retriesWindow))`). If granted, send `Suspend` to every child except the failed
child, followed by `Recreate` (`restartChild(suspendFirst = crs.child != child)`); if denied, send `Terminate` to all
children.

**Short-circuiting of `forall` (key to counting)**: `forall` short-circuits on the first `false` like Scala `&&`
(`actor/FaultHandling.scala:562`). `requestRestartPermission` (`ChildRestartStats`, `:56-62`) mutates counts in only 3
branches: capped without window (`:59` `maxNrOfRetriesCount += 1` before check), inside window (`:79` `+1`), outside window
(`:82` reset to `1` and allow). If cap < 1 (`:58`), deny without incrementing; if uncapped and no window (`:61`), allow
without incrementing. Short-circuiting determines which children are queried: **on each decision, query up through the first
denied child in iteration order; remaining children stay untouched.** Upstream iterates `childrenRefs.stats`
(`dungeon/Children.scala:228`), backed by `immutable.TreeMap[String, ChildStats]` (`dungeon/ChildrenContainer.scala:120`,
`:173-174`), so **upstream iterates in child name order** (the failed child is not necessarily first). Implement with a
short-circuiting `for` loop rather than mutating all children first. Count assertions depend on this order
(`all_siblings_restart_and_only_the_failed_child_inherits_the_message_sender`,
`initialization_failure_stops_all_siblings_and_obeys_restart_permission` in `supervision_all_for_one_regression.rs`;
11.13.13).

**Order divergence ([#333](https://github.com/fraktor-io/fraktor-rs/issues/333))**: Fraktor stores `ParentEntry.children: Vec<ChildRecord>`
in **insertion order** (`890918a` `executor_value.rs:192`, `:570-575`), diverging from upstream name order (present since
`main`, not introduced in #300). Visible in capped all-for-one count increments, sibling `Suspend`/`Recreate`/`Terminate`
send order, and child list passed to `handleChildTerminated`. Fixed in #333 (not Stage 4b PR). Existing tests create
`child-0`, `child-1` in alphabetical order so they miss it; #333 will add a test creating `b` before `a` under
`all_for_one(1)`. Quint stores children as a set with a single shared restart budget (`b.restarts`), so this difference sits
outside the model.

"All children" means every child in the parent table (`getAllChildStats`, including stopping children and closed children
awaiting `ChildTerminated`), sending uniformly regardless of sibling state:

| Sibling State | What Happens in Sibling's Run (Upstream) |
|:---|:---|
| Created, not waiting on children | `Suspend` (`faultSuspend`: suspend self and children), then `Recreate` (`faultRecreate`: `pre_restart`, wait on children or `finishRecreate` lifting 1 suspend + `post_restart`) |
| Has not yet handled initial `Create` | Queue has `Create`, `Suspend`, `Recreate`: `Create` runs `pre_start`, then `Recreate` restarts (2 `pre_start`s, 1 `post_restart`, counts 1 restart permission; #254 comment 2; 4a skipped this sibling) |
| Start failed | `Recreate` after `Suspend` falls through to `faultCreate` (stop prior attempt's children, wait, recreate); if sibling's `Failed` is still in parent's queue, that decision sends a 2nd `Recreate` restarting the newly created sibling, matching the 2 suspends (own failure + `Suspend`) |
| Waiting on children (`Creation`, `Recreation`) | `Suspend` and `Recreate` are stashed (`StashWhenWaitingForChildren`) and processed after the wait (#254 comment 1; 4a skipped) |
| Stopping (waiting in `Termination`) | Stashed and dropped on close (dead letters deferred to Stage 4c as in 4a). **Diverges from upstream**: upstream uses State 1 without stashing, routing created actors to `faultRecreate`'s `!isNormal` (`faultResume(null)`) and instanceless failed-start actors to `faultCreate` (11.13.8 "`Termination` state") |
| Closed | Rejected by closed mailbox (unchanged) |

If the failed child failed startup, `Recreate` falls through to `faultCreate` (same effect as 4a's retry `Create`).

#### 11.13.6 `Recreate` (`faultRecreate`, `faultCreate`, `finishRecreate`)

When child's run handles `Recreate` (upstream `faultRecreate`, `FaultHandling.scala:92-117`):

| Cell State | Action |
|:---|:---|
| No instance (start failed) | `faultCreate` (`FaultHandling.scala:158-169`, `finishCreate` `:171-178`): send `Terminate` to prior attempt's children and wait (`Creation`) if any; otherwise (or on final `ChildTerminated`) `finishCreate`: lift 1 suspend, clear perpetrator, create (11.12.2); failure runs 11.13.3 |
| Not waiting on children (upstream `isNormal`) | First half: unstash, run `pre_restart` with failed message sender as `sender()` (dead letters if none, e.g., siblings/survivors, cleared at end of first half; #311, 11.13.22). If `pre_restart` panics, publish `PreRestartException` and continue as normal (#336, 11.13.20). If `dying` non-empty, wait (`Recreation`); else run second half |
| Waiting on children | Unreachable (stashed under `Creation`, `Recreation`, or `Termination`; 11.13.8) |

Upstream `faultRecreate` has one more branch for `!isNormal` (`faultResume(null)` to balance suspends) reached when a
`Termination`-waiting actor sits in `SuspendedState` (State 1). Because fraktor keeps `Termination` in State 2 (stashing
`Recreate`, 11.13.8), that branch is unreachable and omitted (also in Quint); #348 moves `Termination` to State 1 and adds
this branch (11.13.24).

Second half (upstream `finishRecreate`, `FaultHandling.scala:278-303`):

1. Snapshot surviving children (all children in parent table — wait is done so `dying` is empty; includes children created
   during wait and **children created by old instance in `pre_restart`**, excludes children created by new instance)
2. Lift 1 suspend and clear perpetrator
3. Create new instance and run `post_restart` (current `finish_recreate`), dropping old behavior frame here (11.12.18)
4. Send `Recreate` to all snapshotted children from step 1 (D4b-1 A; upstream: "only after parent is up and running again do
   restart the children which were not stopped")

**When survivors are snapshotted** (step 1 upstream): `dungeon/FaultHandling.scala:280` `val survivors = children` ("before
the new actor instance creates new ones") runs at the start of `finishRecreate` after `aroundPreRestart` (`:104`), capturing
pre-existing unstopped children, children created inside `pre_restart`, and children created during `Recreation` wait, while
excluding only children created in `newActor()`/`aroundPostRestart` (`:286-288`). Quint `finishRecreate`
(`actor_termination.qnt:417-432`) matches at `:429` (`sendTo(x3, a.children, Recreate)`).

Children created inside `pre_restart` inherit parent's suspend count (`dungeon/Children.scala:340-347`, 11.13.7), handle
`Create` then `Suspend`, wait suspended, and are recreated and resumed by step 4's `Recreate` (`:293-294`) before handling
normal messages (verified from upstream code).

**Production at `65c9ee1` diverged here** (PR #300 pre-merge reading item 1; regression from `main`): `fault_recreate`
snapshotted `pending_survivors` **before** `pre_restart`, leaving children spawned inside `pre_restart` without `Recreate`
and stuck suspended (`late:ping` never arrived). Fixed in PR #300 (squash `ff3b742`): removed `pending_survivors` and
snapshotted all children at start of `finish_recreate`, verified by
`a_child_created_under_a_suspended_parent_receives_the_parents_suspend` (`stage4b_tests.rs`) and
`a_child_created_in_the_new_instances_post_restart_does_not_take_the_answered_suspend` (`stage4b_tests/recreate_test.rs`,
11.13.18 item 9).

**When step 3 fails** (factory or `post_restart` panic): Stage 4b stops the actor as today (11.13.15; upstream parent
decision waits for #301) and skips step 4:

1. Publish failure (`publish_child_failure`) and suppress old instance's `post_stop` (`suppress_post_stop`, since
   `pre_restart` already ran)
2. Mark self `dying` in parent table (`644ba80` `finish_recreate` `:4022`, written from self's run; 11.13.4 item 2.4;
   **diverges from upstream**, fixed in #301)
3. Run `handle_terminate` in the same run rather than pushing `Terminate` to the back via `self.stop(&target)`

Pushing `Terminate` to the back would drop state after step 2 lifted suspend (11.13.8) and unstash `Failed` (State 1) or
`Recreate` (State 2, #254 comment 1) ahead of `Terminate`, letting a dying actor decide `Failed` or restart and survive.
Handling `Terminate` in place closes immediately if childless (discarding stash) or enters `Termination` (State 2 +1
suspend, keeping stash until close) and sends `Terminate` instead of `Recreate` to survivors. Verified by Quint
`aFailedRestartOnlyStops` (negative control `StopAtTheTail`) — a **temporary Stage 4b property** to revisit in #301
(11.13.15).

**What happens upstream when step 3 fails** (comparison):

1. `catch` (`FaultHandling.scala:298-302`) calls `setFailedFatally()`, `clearActorFields(actor, recreate = false)`, and
   `handleInvokeFailure(survivors, PostRestartException(self, e, cause))` (`:301`)
2. `handleInvokeFailure` suspends self (`:218`), suspends children excluding `skip ++ survivors` (`:225`), and sends
   `Failed(self, PostRestartException)` to parent (`:233`)
3. Child wait already ended when final child restored `NormalChildrenContainer` (`ChildrenContainer.scala:181-186`), so
   state drops from 2 to 1 (`ActorCell.scala:501-504`)
4. `systemInvoke` unstashes ahead of remaining queue (`ActorCell.scala:545-548`) — **upstream processes stashed messages
   before `Terminate`** (parent has not decided yet)
5. Unstashed `Recreate` is not stashed in State 1 (`dispatch/sysmsg/SystemMessage.scala:226-247`), skips `preRestart` via
   `!isFailedFatally` (`:104`), runs `finishRecreate` (`:114`), creates a 3rd instance, and runs `aroundPostRestart`
6. Parent decides `Failed(self, PostRestartException)` (default `ActorInitializationException => Stop`,
   `actor/FaultHandling.scala:218-223`), **also stopping siblings under all-for-one** (`:561-566`); if a 3rd instance exists
   its `postStop` runs (`ActorCell.scala:641-653`)

**Siblings and 3rd instance `postStop`**:

- **3rd instance `postStop`**: Stage 4b suppresses `post_stop`; upstream runs `aroundPostStop` if a 3rd instance was created
  in step 5 (none if `_actor` stayed `null`)
- **All-for-one siblings**: Stage 4b stops only `c1`; upstream stops siblings too even under default decider (11.13.15)
- Stage 4b is narrower in these 3 points (no sibling stop, no unstashed `Recreate` retry, no 3rd instance `postStop`), all
  revisited in #301

11.12.18's surviving `Kill` children filtering disappears into step 4 (handled receiver-side via stashing, `Create`, and
`faultCreate`).

Every actor handling `Recreate` is guaranteed suspended (asserted in upstream `faultRecreate`/`faultCreate`), paired 1-for-1
with a prior suspend (own failure, parent `Suspend`, 2nd-failure `Suspend`, `faultSuspend`, all-for-one `Suspend`, or
inherited spawn `Suspend`) and lifted by second half or `finishCreate`. Verified by Quint `recreateWhileSuspended` and
runtime `is_suspended` check (11.13.8).

#### 11.13.7 `Suspend` and `Resume` (`faultSuspend`, `faultResume`)

| System Message | Action (Upstream) |
|:---|:---|
| `Suspend` | Suspend self and send `Suspend` to all children in parent table (`faultSuspend`, `FaultHandling.scala:124-128`) |
| `Resume { caused_by_failure }` | If no instance, run `faultCreate` (upstream "changing Resume into Create"); otherwise lift 1 suspend, clear perpetrator if `caused_by_failure`, and send `Resume` to all children — forwarding `caused_by_failure` to perpetrator child and `false` to others (`faultResume`, `FaultHandling.scala:136-153`, `Children.resumeChildren`; `:141-144` `isFailedFatally` branch unreachable in 4b, 11.13.15) |

Without `Directive::Resume`, `Resume` is sent only on decider panic under a mailbox-less parent (11.13.4) and propagated via
`faultResume`. Failing to forward `caused_by_failure` to the perpetrator leaves its perpetrator mark set and lets its
children run under an answered failure (Quint negative control `ResumeWithoutCause`).

**Spawning under a suspended parent** (upstream `Children.makeChild`, `Children.scala:313-350`): Reject if terminating
(`:313-314`), reserve name (`:316` `reserveChild`), create child (`:318-329` `provider.actorOf`, unreserving on error), then
if parent has a mailbox enqueue `Suspend` behind child's `Create` equal to parent's `Mailbox::suspend_count` (`:340-347`),
followed by `initChild` (`:348`) and `start` (`:349`). **Reserve precedes `Suspend`**; omitted under guardians/function refs.
Covers spawns from `pre_restart`, `ChildTerminated` hooks during waits, `finishCreate`'s `pre_start`, and external
`WeakActorSystem::spawn_child`. Each inherited `Suspend` pairs 1-for-1 with parent's decision responses (`Recreate`, `Resume`,
or stop); omitting it violates `noReceiveUnderAFailedParent` and `recreateWhileSuspended` (negative control
`NoSuspendInheritance`).

External `WeakActorSystem::spawn_child` while parent waits in `Creation` leaves parent's failure suspend unlifted on the
child, matching upstream (excluded from Quint, 11.13.11).

**1 suspend per failure** (4b form of 11.12.6): 3 incrementers (own failure 11.13.3, `Suspend`, waiting `Terminate`) and 3
decrementers (`finishRecreate`, `finishCreate`, `faultResume`), all inside own run (I4), paired 1-for-1:

| Increment | Decrement |
|:---|:---|
| Own failure | Decision effect for that `Failed`: `Restart` → `Recreate` (second half or `finishCreate`); `Stop` → close without lifting; decider panic → parent decision (`Recreate`, parent stop, function-ref `Resume`, or `/user` `Terminate` per 11.13.21) |
| Parent failure `Suspend`, parent `faultSuspend` `Suspend` | Parent decision effect (`Recreate`, `faultResume` `Resume`, or close on parent stop) |
| All-for-one `Suspend` | Same decision's `Recreate` |
| Spawn-inherited `Suspend` (parent's suspend count) | Parent decision effect (`Recreate`, `faultResume` `Resume`, or close on parent stop) |
| `Terminate` (waiting on children) | Close without lifting |

Replaces 4a's 11.12.6 table: decider panic becomes survivor `Recreate` (executor `Resume` gone), start-failure `Restart`
becomes `Recreate` → `finishCreate`, and unfailed sibling restart uses `Suspend` system message instead of external suspend.

#### 11.13.8 Stashing (`shouldStash`)

Mirrors upstream `ActorCell.systemInvoke` (`ActorCell.scala:490-555`) with one difference (`Termination` state below). Each
cell holds `system_stash` (upstream `sysMsgStash`) across 3 states:

| State | Condition | Stashed Messages |
|:---|:---|:---|
| Default (0) | Not waiting on children and not suspended | None |
| Suspended (1) | Not waiting on children and suspend >= 1 | `Failed` (`StashWhenFailed`) |
| Waiting on children (2) | Has wait reason (`Creation`, `Recreation`, `Termination`) | `Recreate`, `Suspend`, `Resume`, `Failed` (`StashWhenWaitingForChildren`) |

**`Termination` state — diverges from upstream; fixed in [#348](https://github.com/fraktor-io/fraktor-rs/issues/348) (escalated
in PR #300 revision 2; more reachable once Stage 4c (#255) adds external `Recreate`/`Resume`)**: Upstream derives
`WaitingForChildren` only for `Creation` and `Recreation` (`ChildrenContainer.scala:58-60`), so `waitingForChildrenOrNull`
(`Children.scala:203-206`) returns `null` for `Termination`, placing it in State 1 (stashing only `Failed`): `Recreate` hits
`!isNormal` (`faultResume(null)`), `Suspend`/`Resume` run `faultSuspend`/`faultResume`. Fraktor puts `Termination` in State 2
and discards stash on close (continuing 4a's rule; 11.12.18). For created actors there is no observable difference, but for
an **instanceless failed-start actor waiting in `Termination`** receiving `Recreate` or `Resume`, upstream falls into
`faultCreate` (`dungeon/FaultHandling.scala:92-95`, `:158-169`, overwriting `Termination` with `Creation` at `:168`) and
recreates the actor at `finishCreate` (`:347`), whereas fraktor stashes and drops `Recreate` so the actor stops. 11.13.6's
`post_restart`-failure stop also relies on State 2.

**This scenario is reachable in Stage 4b** (correcting an earlier draft): parent still decides `Failed` while child is
stopping in parent table (`handleFailure` `getChildByRef`) and all-for-one sends `Recreate` to all children (`getAllChildStats`,
`actor/FaultHandling.scala:562-563`). Verified in a scratchpad `actor_termination.qnt` run: under all-for-one `p`, `c1`
(with child `g`) fails start, is stopped, and while waiting in `Termination` receives `Recreate` from `p`'s `Restart`
decision (`stash == [Recreate]`, `invariant` holds); same for one-for-one.

**Conditions**: Does not happen under default strategy (`ActorInitializationException => Stop`, `actor/FaultHandling.scala:218-223`),
only when (1) `p`'s strategy restarts initialization failures (`one_for_one_restarting_initialization_failures`,
`supervisor_strategy.rs:166`) or (2) `p` restarts with child-preserving `pre_restart` and sends survivor `Recreate` to `c1`
(overlaps Premise 3 in fraktor).

**After upstream recreation** (code reading): `terminate`'s suspend (`:203`) is not lifted by `finishCreate`'s single
`resumeNonRecursive` (`:172`), so recreated `c1` runs `preStart` again and stays suspended without stopping, whereas fraktor
stops `c1`. Per Pekko-semantics-first, recorded as an upstream divergence (upstream: code reading; fraktor: Quint run;
unmeasured on live Pekko/`644ba80`), already present since `main` (Stage 4a, 11.12.18). Fix design for #348 is in 11.13.24.

`Create`, `Terminate`, and `ChildTerminated` are never stashed. Recompute state after each message; whenever state drops
(2 → 1, 1 → 0, or 2 → 0), prepend stashed messages in arrival order ahead of remaining mailbox system messages (upstream
`invokeAll` `rest.reversePrepend(unstashAll())`), re-stashing as state requires. Discard stash on close (dead letters
deferred to Stage 4c, 11.12.3).

Implementation: stashing logic and queue live on `ActorCell` (or a small helper type; `rich-domain-model`).
`MailboxCell::system_invoke` drains its local worklist (incoming message + unstashed messages) before returning; `Mailbox`,
`MailboxRun`, and `mailbox_scheduling.qnt` transitions stay unchanged.

Mailbox suspend accessors aligned as follows (no duplicate count on cell):

| Accessor | Shape | Callers |
|:---|:---|:---|
| `MailboxStatus::suspend_count`, `Mailbox::suspend_count` | Add `pub(crate)` (upstream `suspendCount`) | Spawn suspend inheritance (11.13.7) |
| `MailboxStatus::is_suspended`, `Mailbox::is_suspended` | Promote from `#[cfg(test)]` to `pub(crate)` (upstream `isSuspended`) | State computation, `faultRecreate`/`faultCreate` assertions (11.13.6), tests |
| `MailboxStatus::is_open_and_suspended`, `Mailbox::is_open_and_suspended` | Delete | Used only by 4a stashing |

State is computed only inside the actor's run while open (closing discards stash and returns), so combined open+suspended
checks are unnecessary.

4a's `ParentEntry.held` and `release_held_failures` polling (11.12.18) disappear into `StashWhenFailed` + state drop +
11.13.4 step 1.

**`Recreate` while waiting on children** (#254 comment 1): Stashed and processed after wait — `Recreation` restarts a 2nd
time (matching upstream count), `Creation` restarts after creation (or falls into `faultCreate` on failure), `Termination`
discards on close (diverges from upstream for instanceless failed-start actors above). Never nests because prior restart
completes before unstashing (Quint `recoveryNotNested`, negative control `NoStashWhileWaiting`).

#### 11.13.9 Closing Differences Deferred to 4b in 11.12.18

| 11.12.18 Row | 4a Shape | 4b Shape |
|:---|:---|:---|
| Resuming child after decider panic | Record in `resume_after_restart`, send `Resume` at end of second half | Deleted; second half sends survivor `Recreate` (11.13.6), restarting child per upstream |
| Suspending parent on decider panic | Executor suspends when failing parent | Parent's own `handleInvokeFailure` (11.13.3); I4 exception removed |
| Polling stashed decisions | Count stashed failures and scan parent table after runs | Deleted (11.13.8) |
| Surviving `Kill` children | Exclude `dying`, waiting, and uncreated children from sync restart (fix below) | Deleted; second half sends `Recreate` to all survivors on every failure (11.13.6) |
| Restarting stopping or waiting actors | Skip terminating actors and waiting siblings | Stash `Recreate` (11.13.8): discarded on close if terminating (diverges for failed-start; 11.13.8), runs after wait otherwise |
| Uncreated siblings in all-for-one | Leave pre-`Create` siblings alone; send `Create` to decided failed-start | Send `Suspend` and `Recreate` to all siblings (11.13.5) |
| Decider panic on cell-less parent | Send `Resume` immediately | Same for function ref (with `caused_by_failure`); `/user` fails `/user` and stops system (#335, 11.13.21) |
| Failure record | Carry child's strategy and inheritance flag in `Failure` | Moved to parent table's child entry; removed from `Failure` (11.13.4) |
| `is_open_and_suspended` | Used for stashing check | Deleted; replaced by `suspend_count` and `is_suspended` (11.13.8) |

**Fixing 11.12.18 `Kill` row** (#254 comment 3): Updated 11.12.18 to match 4a's implementation (excluding `is_waiting` and
`!is_created` as well as `dying`); 4b removes the entire special case.

#### 11.13.10 Recovery Nesting Depth 1 (2 Cases from #251)

Trace of `run_recovery(failures = 3, max_retries = 3)` (`do_not_nest`) under D4b-1 A:

1. Parent handles `"go"`, spawns `bob` (reserves name, enqueues `Create`)
2. `bob` handles `Create`, `pre_start` fails, suspends `bob`, enqueues `Failed(bob)` to parent
3. Parent handles `Failed(bob)`, decider panics → parent fails, suspends parent, sends `Suspend` to `healthy` (skips
   perpetrator `bob`), enqueues `Failed(parent)` to grandparent (`Guardian` actor)
4. Grandparent handles `Failed(parent)` with spawn strategy `one_for_one(max_retries)` → `Restart`, sends `Recreate` to parent
5. Parent handles `Recreate`: `pre_restart` sets scope 1 without stopping children → second half runs immediately,
   `post_restart` records depth 1, sends `Recreate` to survivors `bob` and `healthy`, drops old behavior frame (scope → 0)
6. `bob` handles `Recreate` → `faultCreate` → `pre_start` fails again (back to 2); `healthy` handles `Suspend` then
   `Recreate` and restarts (D4b-1)
7. Steps 2–6 repeat 3 times; attempt 4 succeeds (4 attempts, 3 parent restarts, depth 1)

Every step runs as a separate system message in a separate run: depth 1 is preserved because creation runs only in child's
`Create`/`Recreate`, decisions only in parent's `Failed`, and restarts only in own `Recreate`.

With `max_retries = 2` (`obey_parent_retry_limit`), the 3rd `Failed(parent)` sends `Terminate` to parent; parent T1 stops
`healthy` and `bob` and closes after both `ChildTerminated`s (3 attempts, 2 restarts, depth 1, 1 termination hook for `bob`).

Under D4b-1 A, `healthy` recreates on every parent restart, so the 2 `healthy` assertions (`:519-520`) go to triage while
depth, attempt, restart, stop, and notice assertions remain unchanged (owner decision, 2026-11-27; 11.13 intro).

#### 11.13.11 Invariants and Quint

**`mailbox_scheduling.qnt`**: Transitions unchanged; stashing happens inside a single `system_invoke` call, and I12 treats
the stash as an intermediate holding area (closed-mailbox drop stays per 11.12.3).

**`actor_termination.qnt`**: Removed 4a's executor `decide` action and modeled 4b: added `Suspend`, `Resume(caused)`,
`Recreate`, `Failed(child, isStart)` to `runSys`, plus per-actor `stash` and perpetrator `failed`. Decisions execute inside
parent's `runSys` on `Failed` (or inline for guardian `ROOT` via `rd`); `p`'s strategy selects one-for-one vs all-for-one
(`afo`). `runSys` decides stashing from pre-state and prepends `stash` to queue front whenever post-state drops (matching
upstream `invokeAll` processing unstashed items before remaining queue).

| Action | Corresponding Implementation |
|:---|:---|
| `spawn` | Spawn (11.12.2) enqueueing `Create` + parent's suspend count of `Suspend` (11.13.7); allowed while parent suspended or waiting in `Recreation` |
| `runSys` (`runSysWith`) | Handle or stash 1 system message (`Failed` 11.13.4, `Recreate` 11.13.6, `Suspend`/`Resume` 11.13.7, stash 11.13.8); `ok = false` fails `post_restart` and stops in place (11.13.6); `preOk = false` panics `pre_restart` and continues (#336, 11.13.20); `runSys` fixes `preOk = true` |
| `receive` | Handle 1 normal message; failures run 11.13.3 |
| Others | Same as 4a (`send`, `stop`, `tellRest`) |

Added invariants:

| Invariant | Details | Meaning |
|:---|:---|:---|
| `noReceiveUnderAFailedParent` | Children of an actor awaiting a failure decision (perpetrator set) never process normal messages | Recursive suspend (11.13.3, 11.13.7; D4b-1 A) |
| `decideWithInstance` | Parent decides `Failed` only when parent has an instance | `StashWhenFailed` (11.13.4, 11.13.8) |
| `recreateWhileSuspended` | Actor running `faultRecreate`/`faultCreate` is suspended | Upstream assert; suspend–`Recreate` pairing (11.13.6) |
| `stashOnlyWhileSuspended` | Only suspended or waiting actors hold stashed system messages | Unstash on state drop (11.13.8) |
| `aFailedRestartOnlyStops` | Actor whose `post_restart` failed never decides `Failed`, runs `Recreate`, or processes normal messages before close | In-place stop on `post_restart` failure (11.13.6) |

Kept all 4a invariants except `oneRetryPerDecision` (strengthening `settledMeansResumed` to require empty `stash` when
settled, excluding descendants of an abandoned failed-start actor under a function-ref parent — previously also guardian
before #335, 11.13.21). Removed `oneRetryPerDecision` and `RetryUndecided` because 4b matches upstream: separate `Failed`s
and `Suspend`s pair with a 2nd `Recreate`, and ignoring it would strand `Suspend` (`IgnoreUndecidedRecreate`).

Negative controls added in 4b (verified on every `quint test` via `initWith(<fault>, afo)`):

| Mode | Fault | Violated Invariant | Verifying `run` |
|:---|:---|:---|:---|
| `NoSuspendChildren` | Suspend only self on failure (Stages 3–4a) | `noReceiveUnderAFailedParent` | `noSuspendChildrenLetsAChildReceiveUnderAFailedParentTest` |
| `NoStashWhenFailed` | Suspended parent decides child `Failed` immediately | `decideWithInstance` | `noStashWhenFailedDecidesWithoutAnInstanceTest` |
| `NoStashWhileWaiting` | Waiting actor runs `Recreate` immediately | `recoveryNotNested` | `noStashWhileWaitingNestsTheRestartTest` |
| `DropRecreateWhileWaiting` | Drop `Recreate` arriving while waiting (4a skip), keeping prior `Suspend` | `settledMeansResumed` | `dropRecreateWhileWaitingLeavesTheActorSuspendedTest` |
| `IgnoreUndecidedRecreate` | Ignore `Recreate` on undecided failed start (4a rule) | `settledMeansResumed` | `ignoreUndecidedRecreateLeavesTheChildSuspendedTest` |
| `NoSurvivorRecreate` | Second half omits survivor `Recreate` (4a non-`Kill`) | `settledMeansResumed` | `noSurvivorRecreateLeavesTheChildSuspendedTest` |
| `NoChildCheck` | Decide `Failed` without checking child generation | `recreateWhileSuspended` | `noChildCheckRecreatesAnUnsuspendedChildTest` |
| `NoSuspendInheritance` | Omit inherited `Suspend`s when spawning under suspended parent (`Children.scala:340`) | `noReceiveUnderAFailedParent` | `noSuspendInheritanceLetsANewChildReceiveUnderAFailedParentTest` |
| `ResumeWithoutCause` | `faultResume` sends `caused_by_failure = false` to perpetrator too (bug hit during design; 11.13.16) | `noReceiveUnderAFailedParent` | `resumeWithoutCauseLeavesThePerpetratorFailedTest` |
| `NoSuspendFirst` | All-for-one sends `Recreate` to unfailed siblings without `Suspend` | `recreateWhileSuspended` | `noSuspendFirstRecreatesAnUnsuspendedSiblingTest` |
| `SuspendThePerpetrator` | Failure (11.13.3 step 3) also sends `Suspend` to recorded perpetrator child | `settledMeansResumed` | `suspendThePerpetratorLeavesItSuspendedTest` |
| `StopAtTheTail` | `post_restart` failure pushes `Terminate` to queue back (4a `self.stop`) | `aFailedRestartOnlyStops` **(temporary 4b property; revisit in #301; 11.13.6, 11.13.15)** | `stopAtTheTailDecidesAKeptFailedTest` (State 1 stashed `Failed`), `stopAtTheTailRunsAKeptRecreateTest` (State 2 stashed `Recreate`, #254 comment 1) |
| `HandleRecreateUnderCreation` | Run `Recreate` immediately during any child wait including `Creation` | `retryWithoutTheAttemptsChildren` (`Creation`, unreachable here; 11.13.11), `recoveryNotNested` (`Recreation`) | `handleRecreateUnderCreationRunsInsideTheWaitTest` |
| `UntoldEscalation` | `c6a52e7` `tell_parent = false` (#319): top-level `p` (one-for-one, non-escalation child failure, `d = DEscalate`) fails silently instead of notifying parent (added 2026-11-28, narrowed same day) | `settledMeansResumed` (`p`, `c1`, `g` stuck at suspend `[1, 1, 1]`) | `untoldEscalationLeavesTheParentSuspendedTest`; boundary: `untoldEscalationStillTellsAnEscalatedFailureTest` (escalation still notifies guardian) |
| `PreRestartPanicAborts` | Caught `pre_restart` panic aborts restart instead of continuing (`dungeon/FaultHandling.scala:104-114`; added 2026-11-29, #336, 11.13.20) | `settledMeansResumed` | `preRestartPanicAbortsLeavesTheActorSuspendedTest` |
| `PreRestartPanicFatal` | Panicking `pre_restart` sets `FailedFatally` (only `:299` sets it upstream; added 2026-11-29, #336, 11.13.20) | `aFailedRestartOnlyStops` (temporary 4b property; revisit in #301) | `preRestartPanicFatalRunsALaterRecreateTest` |
| `GuardianIgnoresFailure` | Guardian ignores own failure (pre-#335 `main`; added 2026-11-29, #335, 11.13.21) | `aDownGuardianLeavesNoActor` | `guardianIgnoresFailureLeavesTheTopLevelActorTest` |
| `GuardianKeepsSpawning` | Keep spawning top-level actors after `/user` fails (added 2026-11-29, #335, 11.13.21) | `aDownGuardianLeavesNoActor` | `guardianKeepsSpawningStartsATopLevelActorTest` |
| `DecideUnderADownGuardian` | Keep deciding top-level failures after `/user` fails (upstream stashes `Failed`, `ActorCell.scala:501-519`; added 2026-11-29 rev 2, #335, 11.13.21) | `guardianGoesDownOnce`, `noDecisionUnderADownGuardian` | `decideUnderADownGuardianGoesDownTwiceTest` |

Removed 4a controls `ResumeAfterStartFailure`, `ResumeOnRestart`, `CreateInsideRestart`, and `RetryUndecided` (executor-side
transitions no longer exist; their invariants remain via `noReceiveWhileWaiting` and `NoStashWhileWaiting`). Rewrote the
remaining 11 4a negative controls to use 4b actions.

Positive `run`s: 19 in 4b (including `aRecreateWhileWaitingInCreationIsKeptTest`), growing to 23 then 24 on 2026-11-29 with
#335 (11.13.21). Rewritten/replaced/added `run`s:

| `run` | What It Verifies |
|:---|:---|
| `anEscalatedStartFailureIsRetriedAfterTheParentRestartTest` | #251 flow: decider panic restarts parent, survivor `Recreate` retries child in child's run (depth 1) |
| `twoRecreatesBehindAFailedStartAreBalancedTest` | 4a high 1 in upstream form: `Recreate`, `Suspend`, `Recreate` balanced back to suspend 0 |
| `aRecreateWhileWaitingForChildrenRunsAfterTheWaitTest` | #254 item 1: `Suspend` and `Recreate` stashed while waiting run afterward (2 restarts) |
| `anAllForOneRestartRestartsASiblingThatHasNotStartedTest` | #254 item 2: pre-`Create` sibling handles `Create`, `Suspend`, `Recreate` (1 restart counted) |
| `aParentsRestartRecreatesTheChildrenItKeepsTest` | D4b-1 A: parent failure suspends child; second-half `Recreate` restarts and resumes it |
| `aFailedFromAnOldChildIsDroppedTest` | Instanceless parent stashes `Failed`, unstashes after recreate, drops stale generation `Failed` |
| `aChildCreatedUnderASuspendedParentGetsItsSuspendsTest` | `Children.scala:340`: `c2` spawned under failed `p` gets `Create`, `Suspend`, resumed by `p`'s `Recreate` |
| `aChildCreatedWhileTheParentWaitsIsRecreatedSuspendedTest` | Child respawned under same name during `p`'s wait inherits suspend and gets `Recreate` |
| `aResumeAnswersThePerpetratorsFailureTest` | Under function-ref parent (`rootIsAFunctionRef`), `p` gets `Resume(true)`, forwards to perpetrator `c1`, clears mark, `g` runs |
| `aFailedPostRestartStopsBeforeAKeptFailedTest` | `c1` with stashed `Failed` (State 1) fails `post_restart`, enters `Termination`, closes without deciding `Failed` or running `post_stop` |
| `aFailedPostRestartStopsBeforeAKeptRecreateTest` | `c1` with stashed `Recreate` (State 2) fails `post_restart`, closes immediately without running `Recreate` (temporary 4b behavior; upstream runs stashed `Recreate`, 11.13.6) |

**`pre_restart` panic and `isFailedFatally` (upstream)**: Upstream sets `FailedFatally` only at `dungeon/FaultHandling.scala:299`
(`finishRecreate` `catch`). A `preRestart` panic (`:102-108`) publishes `PreRestartException`, runs `clearActorFields`
(`:109-111`), does **not** set `FailedFatally`, and continues to `:114` (`finishRecreate` or `Recreation` wait) — so a
subsequent `Recreate` runs `preRestart` again (`SupervisorSpec.scala:421-460`), unlike `post_restart` failure (`:298-302`)
which sets `FailedFatally` and skips `preRestart`.

**Fixed form (#336, 2026-11-29; 11.13.20)**: Under a catcher, publish `PreRestartException` (`<path>: exception in
preRestart(<orig>, <msg>)`, message = panic text, source = actor path) and continue restarting without setting `FailedFatally`
(`dungeon/FaultHandling.scala:104-114`, `Actor.scala:225-236`; `SupervisorSpec.scala:421-460`, which also expects
`PostRestartException` from #301). Verified in Quint via `preOk`, `PreRestartPanicAborts`, and `PreRestartPanicFatal`.
`std` `ActorSystem::new` installs `ChannelBoundary`'s default `UnwindCatcher` (owner decision, 2026-11-29; 11.13.20);
catcher-less systems remain only `no_std`/custom boundaries and test-support `without_failure_catcher` (missing public config
to disable catcher tracked in #393, `reference.conf:90`).

**Stashing during `Creation` wait**: Unreachable in `actor_termination.qnt` (no external way to send `Recreate` to `c1`
while waiting in `Creation`), and untested in Stage 4b unit tests (no external `Recreate` API yet; 11.13.12); **deferred to
Stage 4c**. `aRecreateWhileWaitingInCreationIsKeptTest` and `handleRecreateUnderCreationRunsInsideTheWaitTest` differ only in
mode and a trailing `sysStep("g", false)` rather than exercising stashed `Recreate` during `Creation` (11.13.16).

Current CI executes 74 `run`s in this spec (#349 breakdown in 11.13.17 (b)); it stood at 58 after #335/#336 (26 positive, 31
negative controls, 1 boundary `run`), up from 46 (19 positive, 26 negative, 1 boundary). Every `run` name ends in `Test`.

**Exploration depth vs scripted `run`s**: At CI's 20 steps / 10k samples, random search misses deeper scenarios and detection
varies by seed across the 24 modes (measured in 11.13.16):

| Mode (20 steps / 10k) | Pre-Design (3 runs) | Cross-Check (3 runs) | This Draft (5 runs × 2 sets) |
|:---|:---|:---|:---|
| `DropRecreateWhileWaiting` | 0/3 | 0/3 | 0/5, 0/5 |
| `NoChildCheck` | 0/3 | 0/3 | 0/5, 0/5 |
| `ResumeWithoutCause` | 0/3 | 0/3 | 0/5, 0/5 |
| `IgnoreUndecidedRecreate` | 1/3 | 0/3 | 0/5, 0/5 |
| `SuspendThePerpetrator` | 1/3 | 0/3 | 1/5, 4/5 |
| `HandleRecreateUnderCreation` | 0/3 | 3/3 | 5/5, 5/5 |
| `NoSuspendFirst` | 3/3 | 0/3 | 5/5, 5/5 |
| Other 17 modes | 3/3 | 16/17 hit 3/3 | 5/5, 5/5 |

`DropRecreateWhileWaiting`, `NoChildCheck`, and `ResumeWithoutCause` reliably miss at 20/10k, while all 5 deep modes trigger
2/2 at 40 steps / 50k (11.13.16), and `UntoldEscalation` triggers 3/3 at 20/10k (11.13.17 (a)). Deterministic `quint test`
`run`s guard every mode on every CI run (all 46 / 58 / 74 pass).

Spec simplifications (additions/changes to 4a's 11.12.11 list):

- 3 decisions (`Restart`, `Stop`, decider panic); restart budget is global (`RESTARTS`, all-for-one counts 1); `Kill`
  omitted (same path as `receive` failure)
- Only `p` can be all-for-one (siblings `c1`, `c2`); others one-for-one
- Guardian decides inline: decider panic calls `stopGuardian` (#335, 11.13.21), while function-ref parent (`fnRoot`) sends
  `Resume(true)` to created child or no-op to failed-start child (11.13.4)
- Modeled failures: `receive`, creation, decider panic, `post_restart` (4b in-place stop, not #301 parent decision), and
  caught `pre_restart` panic (#336, 11.13.20); omits `post_stop`, child termination hook failures (11.13.15), and catcher-less
  unwind
- No `spawn` during `Creation` wait (external spawn only, whose suspend stays unlifted upstream too; 11.13.7) or `Termination`
- Spec cannot reach `Recreate` arriving during `Creation` wait (documented as unverified in Quint/unit tests in 4b; 11.13.16)
- Stashing is now explicit state (`stash`), verifying unstash order and discard conditions
#### 11.13.12 Tests (Surface Handed to Test Author)

Observable surfaces for writing red tests come in two kinds: **existing public API / testkit** (`ActorRef::tell`,
`ActorContext::stop`, `ActorSystem::run_one`/`run_until_idle`, `SupervisorStrategy`, `EventSink`/`EventFilter`, `TestProbe`,
`is_actor_terminated`) and **`pub(crate)` inspection hooks**. Only the `suspend` row (`Mailbox::is_suspended` and
`suspend_count`) requires `pub(crate)` inside `crates/actor/bundle` `#[cfg(test)]` unit tests (promoted in 11.13.8); all
other surfaces use public API or testkit:

| Surface | What to Observe |
|:---|:---|
| Hook counts and order | Counts and order of `pre_start`, `pre_restart`, `post_restart`, `post_stop` (recorded in shared log) |
| Restart count | Limit exhaustion switching `Restart` to `Stop` (`SupervisorStrategy::one_for_one(max_retries)`, `all_for_one(max_retries, RestartWindow)`) via `is_actor_terminated` and `post_restart` count (decider `Fn(&ActorRef, FailureKind) -> Directive` does not receive counts) |
| `suspend` | Child does not process normal messages until parent decision takes effect (public API); internal consistency checks read `pub(crate)` `Mailbox::is_suspended` and `suspend_count` (11.13.8) from `crates/actor/bundle` `#[cfg(test)]` unit tests |
| Failure publish | Count of failures received by `EventSink` and child path |
| Step-by-step order | `run_one` drives system-message-only runs until delivering 1 normal message (`run_one_goes_past_a_run_that_handles_only_system_messages`), so parent's `Failed` and child's `Recreate` are not split by a single `run_one`. Split them either by (1) sending 1 normal message to parent after child's failure so `run_one` stops after parent handles `Failed` + normal message before child's `pre_restart`, or (2) recording order across decider, parent `receive`, and child `pre_restart` (use a mailbox-backed parent, not guardian; 11.13.4) |
| Stop and names | `is_actor_terminated`, whether name can be reused |

New unit tests (starting red in implementation PR):

- Failure: message sent to child after parent `receive` failure waits until decision effect (11.13.3 step 3); perpetrator
  child of decider panic does not receive extra `Suspend` (resumes on 1 survivor `Recreate`); 2 failures in 1 run produce 2
  parent decisions; child termination hook failure fails parent for grandparent to decide
- Decision: `Failed` decided in parent's run (not yet decided when child's run returns; use step-by-step (1) or (2));
  child's `Failed` to suspended parent (own/start failure) decided after parent recreates/restarts; stale-generation `Failed`
  after respawn discarded without calling decider; restart count stored in parent table persists across child recreations
- All-for-one: pre-`Create` sibling gets 2 `pre_start`s, 1 `post_restart`, 1 restart counted (#254 item 2); waiting sibling
  restarts after wait (#254 item 1); stopping sibling not restarted
- `Recreate` while waiting on children: `Recreate` during own `Recreation` triggers 2nd restart (`post_restart` twice).
  `Recreate` arriving during `Creation` wait cannot be constructed in Quint (11.13.11) or 4b unit tests (no external
  `send_system_message` API; `WeakActorSystem` exposes only `spawn_child`, `try_spawn_child`, `stop`, `run_until_idle`,
  `run_one`, `is_actor_terminated`, `send_system` is private at `executor_value.rs:572`, and `TestProbe::send` sends normal
  messages only), so **deferred to Stage 4c** alongside external system-message sending; `Recreation` wait (#254 item 1)
  stays in 4b
- `mark_dying` (Premise 3): parent stopping own child marks `toDie` (`shallDie`), so child-preserving `pre_restart` stopping
  `x` yields `g:pre_restart`, `x:post_stop`, `g:post_restart` (verified on `644ba80`). Non-parent stop divergence (`system.stop`
  or self-stop of `x` causing `g` to wait) is added as red in #347, not 4b PR (also Quint in 11.13.23)
- Survivors (D4b-1 A): parent restart with child-preserving `pre_restart` recreates surviving children on non-`Kill` failures
- Spawn (`Children.scala:340`): children spawned during parent `pre_restart`, `ChildTerminated` hook, or `WeakActorSystem::spawn_child`
  while parent suspended wait until parent decision effect (1 `post_restart` if parent restarts, stop if parent stops);
  children under guardian/function ref receive no `Suspend`
- `post_restart` failure: actor with stashed `Failed` stops without calling decider; actor with stashed `Recreate` stops
  without running 2nd `pre_restart`; neither runs `post_stop`
- Child termination hook failure publishes: 1st `IllegalStateException` `"handleChildTerminated failed"`, 2nd original cause
  (11.13.3)
- Suspend count: normal messages delivered afterward in all scenarios (no lingering suspend)

#### 11.13.13 First Implementation Step: Audit

#251 has no Stage 4b rows (only 2 Stage 3, 13 Stage 4a, plus 2 depth-1 tests). As in 4a (11.12.12), audit order-dependent
existing tests first and obtain operational triage before red (without editing tests):

1. Build prototype copy with full 11.13.1 shape (`Failed`/`Suspend`/`Resume`/`Recreate`, stashing, child suspend, survivor
   `Recreate` per D4b-1 A)
2. Run full `cargo test --workspace` (including testkit) and post failures with upstream behavior and verdict to #254
3. Manually inspect tests that still pass for weakened coverage — at least child-preserving `pre_restart` tests
   (`ticket669_spec.rs`, `supervisor_misc_spec.rs`, `supervisor_tree_spec.rs`, `supervision_all_for_one_regression.rs`,
   `executor_value_test.rs` `run_recovery` and `a_retained_child_handles_messages_with_a_fresh_behavior_after_kill_recovery`,
   `actor_system_value_test.rs`) and Stage 3 `Yield` tests (`with_catcher("YieldOn…")` group) — and post scope/findings to
   #254

Examples found at design time:

- 2 `healthy` assertions in `run_recovery` (D4b-1)
- `two_queued_creates_retry_a_failed_start_once_per_decision` (`c1_attempts == 4` increases in 4b as 2nd `Recreate` restarts
  created `c1`; 11.13.11)
- `an_all_for_one_restart_leaves_a_sibling_that_has_not_started_to_its_create` (gains `b` `post_restart` and 2nd
  `pre_start`; #254 item 2, 11.13.5)
- Tests counting `"handleChildTerminated failed"` once (`supervisor_misc_spec.rs`, `actor_system_value_test.rs`; see items 2
  and 3 below)
- Stage 3 `Yield` tests (`run_one_goes_past_a_run_that_handles_only_system_messages` may change `run_one` count;
  `a_failed_message_is_followed_by_the_restart_before_the_next_message` uses `run_until_idle` and should keep `boom`,
  `restarted`, `next`)

**Design disposition of the 6 "needs decision" and 6 "weakened" audit items** (`issue-234-stage4b-survey.md` §1). **Never
weaken**: update changed expectations in a separate test-only triage commit (11.12.9 precedent).

6 "needs decision" items:

| # | Test | Design Disposition |
|:---|:---|:---|
| 1 | `executor_value_test.rs` `a_held_failure_of_a_child_that_has_left_the_table_is_dropped` (`asked == 0`) | **Single expectation `asked == 0`** (settled in PR #300 rev 2; prior "0 or 1" was wrong for this send order). Sending `boom` to `g`, `p`, `c` suspends `p` then `c` via `faultSuspend` before `c` takes `boom` (`Mailbox.scala:262-272`, `:283`), so `c` never fails (`boom` goes to dead letters when `p`'s `pre_restart` stops `c`), and even stashed `Failed(c)` would be dropped on return (`FaultHandling.scala:307-324`). Confirmed on `644ba80`: `asked == 0`, `boom` in dead letters, `p:post_restart` = 2. **Does not actually test its name** (`c` never fails); fix in 11.13.18 item 6 |
| 2 | `actor_system_value_test.rs` `a_panicking_child_terminated_hook_leaves_the_parent_alive_and_logs_once` | **Update expectation**: non-stopping parent (11.13.4 C7) fails on hook panic (11.13.3), guardian issues `Restart` (11.13.4), parent restarts and keeps answering `ping`/`pong`; keep `EventFilter` 1 and assert parent restart hook count |
| 3 | `crates/actor/bundle/tests/supervisor_misc_spec.rs` `be_able_to_create_a_similar_kid_in_the_fault_handling_strategy` | **Keep expectation unchanged (parent stops)** (prior "parent restarts" was wrong; #334). Stopping parent (11.13.4 C11) rejects child spawn (`Children.scala:313-314`), calls `finishTerminate()` (`FaultHandling.scala:345-348`), and stops; test checks `occurrences = 1` like upstream `SupervisorMiscSpec.scala:160` without expecting parent restart |
| 4 | `actor_system_value_test.rs` `a_child_whose_post_restart_fails_runs_post_stop_once`, `a_child_whose_factory_fails_on_restart_runs_post_stop_once` | **Keep unchanged (read-only)**: `suppress_post_stop` (11.13.6 step 1) suppresses the **2nd** `post_stop`, keeping the 1st from default `pre_restart` (still 1) |
| 5 | `crates/actor/bundle/tests/supervision_all_for_one_regression.rs` `all_siblings_restart_and_only_the_failed_child_inherits_the_message_sender`, `initialization_failure_stops_all_siblings_and_obeys_restart_permission` | **Update expectation** to match `forall` short-circuit and `requestRestartPermission` branches (11.13.5); both tests create children in alphabetical order so insertion order matches name order (#333) |
| 6 | `crates/actor/bundle/tests/uid_clash_test.rs` `the_terminated_message_for_an_old_child_stopped_in_pre_restart_does_not_arrive_after_restart` | **Keep unchanged (order chosen in implementation)**: `Suspend` precedes decision (11.13.3 step 3), `old` stops under `Termination`, no `Terminated` arrives |

6 "weakened" items (likely still pass; **do not leave weakened** — update target to verify 4b behavior):

| # | Test | Design Disposition |
|:---|:---|:---|
| 1 | `actor_system_value_test.rs` `a_child_follows_the_strategy_of_its_restarted_parent` | **Keep original shape, change `kid_post_restarts` 0 → 1 (no replacement needed; [#320](https://github.com/fraktor-io/fraktor-rs/issues/320))**. Prior draft misread `ChangesStrategyOnRestart`: its `pre_restart` is empty (keeps child), so survivor `Recreate` restarts child once (`FaultHandling.scala:280`, `:293-294`) and subsequent `boom` hits parent's new `Stop` strategy. Restoring `ed9fba5` shape with `kid_post_restarts == 1` preserves the original property (confirmed on `890918a`: `kid_term=false kid_post_restarts=1`, then `kid_term=true`) |
| 2 | `crates/actor/bundle/tests/supervisor_misc_spec.rs` `be_able_to_create_named_children_in_its_constructor` | **Update target**: parent's survivor `Recreate` runs `bob`'s `pre_start` a 2nd time; assert `bob`'s `pre_restart`/`post_restart` in log instead of only `pre_start` count |
| 3 | `crates/actor/bundle/tests/receive_timeout_review_followup3_test.rs` `hook_timeout_set_while_parent_stops_does_not_reach_dead_letters` | **Keep unchanged (read-only)**: State 2 `Termination` does not change timeout delivery conditions (11.13.8); confirm no stashed `Failed` in red |
| 4 | `crates/actor/bundle/tests/restart_strategy_spec.rs` `stops_and_notifies_parent_with_only_time_range` | **Keep unchanged (read-only)**: default `pre_restart` leaves no survivors; `Terminated` count stays 1 |
| 5 | `crates/actor/bundle/tests/supervisor_tree_spec.rs` `be_able_to_kill_the_middle_actor_and_see_itself_and_its_child_restarted` | **Update target**: 2 s `expect_no_message` would pass even if `last` stayed suspended; assert `last`'s `pre_restart`/`post_restart` appear in log |
| 6 | `crates/actor/bundle/tests/g0f_review_a_no_duplicate_failure_delivery.rs` `g0f_review_a_failure_reaches_the_stream_exactly_once` | **Keep unchanged (read-only)**: still publishes once per `Kill` via `publish_child_failure` |

**Unlisted rewrites** (found by auditing every changed/dropped assertion in `ed9fba5..890918a` of PR #300):

| # | Test | Details and Disposition |
|:---|:---|:---|
| 7 | `executor_value_test.rs` `an_all_for_one_sibling_takes_no_message_while_its_restart_waits` | **Weakened — restore original strength ([#321](https://github.com/fraktor-io/fraktor-rs/issues/321))**. `cd788ad` replaced `position(b:post_restart) < position(b:m)` with `log.contains("b:m")` without approval because `m` arrived before `b` received `Suspend` from mailbox-backed `guardian`. Fix by sending `m` while `b` is suspended awaiting restart and restoring `position(b:post_restart) < position(b:m)` (`ActorCell.scala:501-504`, `FaultHandling.scala:283`) |
| 8 | `actor_system_value_test.rs` `unlimited_one_for_one_restarts_do_not_spend_a_later_limit` | **Not weakened**: `kid_post_restarts` 2 → 3 (2 places) due to D4b-1 A survivor `Recreate` (`FaultHandling.scala:293-294`) |
| 9 | `actor_system_value_test.rs` `an_empty_pre_restart_recovers_only_the_uninitialized_child_and_keeps_the_healthy_child_state` (renamed `an_empty_pre_restart_keeps_the_children_but_the_survivors_are_recreated_after_the_restart`) | **Not weakened**: D4b-1 A consequence (`healthy` creations 1 → 2, read value 1 → 0; `attempts == 2` and `received == ["recovered"]` unchanged) |
| 10 | `executor_value_test.rs` `a_held_failure_of_a_child_that_has_left_the_table_is_dropped` `p:post_restart` count | **Not weakened**: 1 → 2 (D4b-1 A); drop redundant `asked <= 1` and keep single expectation `asked == 0` (11.13.18 item 6) |

Two inverted assertion messages ([#322](https://github.com/fraktor-io/fraktor-rs/issues/322)) also fixed:
`"the sibling that had not started was not restarted"` in `an_all_for_one_restart_leaves_a_sibling_that_has_not_started_to_its_create`,
and `"the retried child is still suspended"` on `["post_stop", "hello"]` in `two_queued_creates_retry_a_failed_start_once_per_decision`.

**Test-edit rule**: "Update expectation" and "update target" items are fixed by the test author in a separate test-only
triage commit without weakening the underlying property; only the 4 read-only items and item 3 (parent stops) stay as-is.

#### 11.13.14 Breaking Inputs and Impact

| Category | Input | Expectation |
|:---|:---|:---|
| Failure | Actor with children fails; message sent to child before decision | Child waits until decision effect (`Recreate` if `Restart`, stops if `Stop`) |
| Failure | 2 failures in 1 run | 2 `Failed`s, 2 suspends, balanced back to 0 by 2 decisions |
| Decision | Child `Failed` arrives at failed-start parent | Stashed, decided after parent recreates (discarded if child stopped meanwhile) |
| Decision | Old `Failed` decided after child stopped and respawned under same name | Discarded without calling decider |
| Decision | Guardian child decider panics | **Fixed (#335, 11.13.21)**: fails `/user`, stops all top-level actors, terminates system (`ActorSystemSpec.scala:376-392`). Under function ref: same as 4a (`Resume` for created child; 11.13.4) |
| All-for-one | Pre-create, failed-start, waiting, stopping, or closed sibling | Table in 11.13.5 |
| Restart | Another `Recreate` arrives while waiting in `Recreation` | Runs 2nd restart after wait without nesting |
| Restart | Child-preserving `pre_restart` | Surviving children recreated too (D4b-1 A) |
| Restart | Restart permission exceeded | `Terminate` to child (all children under all-for-one) |
| Spawn | Child spawned under suspended parent (`pre_restart`, hook, retry `pre_start`, `spawn_child`) | `Create` + parent suspend count of `Suspend`; waits until decision effect (11.13.7) |
| Spawn | External `spawn_child` while parent waits in `Creation` | Parent's failure `Suspend` stays unlifted, matching upstream (11.13.7) |
| Restart | `post_restart` fails with stashed `Failed` or `Recreate` | Stops in place; discards stashed `Failed`/`Recreate` on close (11.13.6) |
| Stop | `Terminate` arrives while waiting on children | Switches reason to `Termination`; discards stash on close (diverges from upstream for failed-start child receiving `Recreate`; 11.13.8) |
| Recovery depth | 2 tests from #251 | Depth 1 (11.13.10) |
| Panic | Panic in catcher-less system (`no_std` kernel, `without_failure_catcher`) | Stage 3 unwind, next call terminates system (`ActorSystem.scala:875-896`); `std` `ActorSystem::new` installs default `UnwindCatcher`; missing opt-out config tracked in #393 (11.13.20) |
| Panic | `pre_restart` panic under catcher (including `std` default) | Publishes `PreRestartException` once, continues restart (waiting in `Recreation` if children stopped), does not set `FailedFatally` (`FaultHandling.scala:104-114`, `:299`, `SupervisorSpec.scala:421-460`); fixed in #336 (11.13.20) |
| Decision | Failing parent has panicking or `Stop` decider for its own children | Never used for parent's own failure; grandparent (or `/user`) decides and decider panic always notifies parent (11.13.4; #319, #332) |
| Speed | Per-message send/receive | Unchanged; happy-path `invoke` drops `after_run`/`pending_decider_failures` checks and post-run stash polling; report §7.5 S1–S4 (non-blocking) |

#### 11.13.15 Rejected Alternatives

- **Keep decisions in executor and make only `Recreate` a system message**: retains single `after_run` slot, stash polling,
  and 11.12.2 parent-strategy assumption; fails §6 Stage 4b
- **Keep 4a's "ignore 2nd `Create` on undecided start failure"**: strands `Suspend` in 4b (`IgnoreUndecidedRecreate`)
- **Branch all-for-one sends by sibling state (4a)**: reading sibling state from sender races in Stage 5; upstream lets
  receiver's `systemInvoke` decide
- **Keep restart counts on child cell**: parent run reading child cell races in Stage 5; upstream stores in parent table
- **Route `post_restart` failure to parent decision (`PostRestartException`, `setFailedFatally`)**: differs from 4b in 3
  ways even under default decider (11.13.6: (a) all-for-one stops siblings, (b) unstashed `Recreate` creates 3rd instance
  skipping `preRestart`, (c) 3rd instance runs `postStop`), changes public `FailureKind`, and adds `isFailedFatally`
  handling (`FaultHandling.scala:141-144`). Split out to [Issue #301](https://github.com/fraktor-io/fraktor-rs/issues/301)
  (2026-11-27), whose completion criteria also revisit `aFailedRestartOnlyStops`, `StopAtTheTail`, and `PreRestartPanicFatal`
- **Turn guardians into full actors so root guardian decides `/user` failure**: not done in 4b or #335 (shifts top-level
  children to #350 Rule 1; 11.13.21 option 3); mirrored on handles instead

#### 11.13.16 Commands Run and Results (Design Time, 2026-11-27, `quint 0.32.0`)

| Check | Result |
|:---|:---|
| `scripts/quint-check-specs.sh` (CI settings: typecheck, `run`s, `quint run` 20 steps / 10k; `quint 0.32.0`) | Exit 0 (`actor_termination.qnt` 44 passing: 19 positive, 25 negative controls incl. 2 `StopAtTheTail`; 0 violations, max 21; other specs unchanged) |
| 24 faulty modes on 44-run spec via `quint run` (20 steps / 10k, 2 sets × 5 runs + 2 prior sets × 3 runs) | ~18–19/24 detected per set, varying by seed (table in 11.13.11): `DropRecreateWhileWaiting`, `NoChildCheck`, `ResumeWithoutCause` 0/3–0/5; `IgnoreUndecidedRecreate` 0–1; `SuspendThePerpetrator` 0–4; `HandleRecreateUnderCreation`/`NoSuspendFirst` 0–5; other 17 hit every time. Scripted `run`s guard all modes deterministically |
| Same 5 missed modes at 40 steps / 50k (2 runs each) | All 5 violated 2/2 |
| Reachability (`Fixed`, 20 steps / 10k) | Reached `Creation` wait, `Recreation` wait, non-empty stash; **`Recreate` stashed during `Creation` wait is unreachable** in this spec (no external `Recreate`; 11.13.11) |
| `actor_termination.qnt` `quint run --invariant=invariant` (`Fixed`, `rust`, 20 steps / 10k, 3 runs) | 0 violations 3/3 (max 21, mean 20.99–21.00) |
| Same (30 steps / 20k, 1 run) | 0 violations (`--seed=0xfbfb888e247fbd91`) |
| Same (40 steps / 50k, 1 run) | 0 violations (`--seed=0x9aff487ef4c3d928`, 103 s) |
| 44-run spec (40 steps / 50k, 1 run) | 0 violations (max 41, mean 33.95, 43 s, `--seed=0x4ec783fa5bfcb0c1`) |
| 4b faulty modes (20 steps / 10k) | 31-run measurements (`NoSuspendInheritance`/`NoSuspendFirst`/`StopAtTheTail` 3/3, `SuspendThePerpetrator` 1/3, `ResumeWithoutCause` 0/3); 44-run results in 24-mode row above |
| Running new negative controls on `Fixed` | Not re-measured on 44-run draft (prior 6-failure record was `PROBE_RESULT`) |
| Stashed `Recreate` during `Creation` wait (31-run reachability) | Re-measurement showed prior check only hit `Creation` wait itself; unreachable in current spec, deferred to Stage 4c (11.13.12) |
| Next 5 rows | Measured on 31-run draft (13 positive, 18 negative) before spawn suspend inheritance (11.13.7) and `post_restart` failure (11.13.6) |
| `Fixed` (`rust`, 20 steps / 10k, 5 runs) | 0 violations 5/5 (max 21, mean 20.7–20.8) |
| Same (40 steps / 50k, 3 runs) | 0 violations 3/3 (max 41, mean 31.9–32.0) |
| Same (`--backend=typescript`, 60 steps / 5k) | 0 violations (max 49, mean 31.0) |
| 18 faulty modes (20 steps / 10k, 3 runs each) | 15 hit 3/3; `IgnoreUndecidedRecreate`/`NoChildCheck` 1/3; `DropRecreateWhileWaiting` 0/3 (all 3 hit 2/2 at 40 steps / 50k) |
| Reachability (31-run draft, 20 steps / 10k) | Reached 9 states (`Recreate` in stash, 2 `Recreate`s queued, pre-`Create` sibling `Recreate`, 2nd restart, decider-panic perpetrator, failed-start parent stashing `Failed`, child under abandoned failed-start parent, `Creation` wait, live actor suspend >= 2); `Recreate` stashed during `Recreation` wait (#254 item 1) hit 2/2 at 40 steps / 50k |
| Bugs caught mid-design | 40 steps / 50k caught missing `causedByFailure` forwarding in `faultResume` (violating `noReceiveUnderAFailedParent`; fixed per upstream `resumeChildren` and verified on both failing seeds) and `settledMeansResumed` under abandoned failed-start child (11.13.4) |
| `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` | 0 errors |
| `npm run check:aislop` | Exit 0 |

No Rust code was changed, so Rust build/tests were not run.

#### 11.13.17 PR #300 Design Fixes (2026-11-28) and `actor_termination.qnt` Review

Fixes addressing PR #300 design reading (`890918a`, Opus 5.5) and DS41F design audit (items 8–11):

| Issue | Sections Updated |
|:---|:---|
| #319, #332 | 11.13.4 step 3 and "Only the parent's strategy decides" (`c6a52e7` `own_strategy` and `tell_parent = false` divergences, correct behavior, functions fixed); 11.13.14 decision row |
| #333 | 11.13.5 "`forall` short-circuiting" (upstream name order) and "Order divergence"; 11.13.13 item 5 |
| #334 | 11.13.4 "Design consequences" item 3 (C7 restarts, C11 stops); 11.13.13 item 3 |
| #335 | 11.13.4 "Design consequences" item 2 (removed "upstream tests do not rely on it"; fixed in #335); 11.13.14 and 11.13.15 guardian rows |
| #336 | 11.13.11 "`pre_restart` panic and `isFailedFatally`" (fixed in #336); 11.13.14 panic row |
| #320, #321, #322 | 11.13.13 weakened item 1 (0 → 1 in original shape), unlisted rewrites (7–10), and #322 messages |

Note: "fix before PR #300 merges" in #333 and #335 referred to **design doc wording** (fixed above), not code; code
divergences stay for #333/#335. `docs/pekko-differences.md` (`pekko-diff-list` branch) is outside #300 and untouched here.

`actor_termination.qnt` is the only `.qnt` touched in #300. Added `UntoldEscalation` and
`untoldEscalationLeavesTheParentSuspendedTest` (narrowed to `c6a52e7` conditions in rev 2 with boundary run
`untoldEscalationStillTellsAnEscalatedFailureTest`) without altering `Fixed` transitions or invariants (#336 added later on
2026-11-29, 11.13.20). Verified no doc/model discrepancies across 11.13.12–11.13.13.

**(a) Do broken variants trigger every invariant?** (23 conjuncts of `invariant`, reproducible via
`scripts/quint_actor_termination_evidence.py`):

| Invariant | Broken Variant | Result |
|:---|:---|:---|
| `noCloseBeforeChildren`, `noLostChildTerminated` | Negative control `CloseWithChildren` | Violation pinned by `run` (`quint test`) |
| `noticesAfterTheEnd` | `NotifyBeforePostStop` | Same |
| `parentLearnsBeforeWatchers` | `WatchersFirst` | Same |
| `namesHeldWhileLive` | `EarlyNameRelease` | Same |
| `createBeforeTerminate` | `SyncStop` | Same |
| `noTerminatedToAStoppingWatcher` | `KeepWatching` | Same |
| `retryWithoutTheAttemptsChildren` | `NoCreationWait` | Same |
| `restartAfterStoppedChildren` | `NoRecreationWait` | Same |
| `waitsEnd` | `NoTerminateToChildren` | Same |
| `noticesOnce` | `NotifyTwice` | Same |
| `settledMeansResumed` | `KeepSuspended`, `DropRecreateWhileWaiting`, `IgnoreUndecidedRecreate`, `NoSurvivorRecreate`, `SuspendThePerpetrator`, `UntoldEscalation` | Same |
| `noReceiveUnderAFailedParent` | `NoSuspendChildren`, `NoSuspendInheritance`, `ResumeWithoutCause` | Same |
| `decideWithInstance` | `NoStashWhenFailed` | Same |
| `recoveryNotNested` | `NoStashWhileWaiting` | Same (`HandleRecreateUnderCreation` `run` pins state only; 11.13.11) |
| `recreateWhileSuspended` | `NoChildCheck`, `NoSuspendFirst` | Same |
| `aFailedRestartOnlyStops` | `StopAtTheTail` (2 runs) | Same |
| `heldNamesHaveActors` | `mutants` copy: `releaseName` clears slot without removing name from parent | `quint run --invariant=heldNamesHaveActors` (20 steps / 10k, seed `0x1`) violates |
| `noReceiveWithoutInstance` | Drop `a.suspend == 0` guard in `receive` | Violates (seed `0x2`) |
| `noReceiveWhileWaiting` | Waiting `Terminate` omits suspend increment | Violates (seed `0x3`) |
| `failedStartStaysSuspended` | Start-failure `failActor` omits suspend increment | Violates (seed `0x4`) |
| `stashOnlyWhileSuspended` | `unstashIfDown` does not unstash | Violates (seed `0x5`) |
| `postStopOnce` | Drop both closed-mailbox guards (`sendSys` and `runSys`) | Violates (30 steps / 20k, seed `0x6`). **Single-guard drops did not violate** (5 single/partial variants at 30 steps / 20k, seeds `0x7`–`0xb`: defense-in-depth stops duplicate `finishTerminate` independently) |

`scripts/quint_actor_termination_evidence.py` generates mutants in a temp dir, asserting each replacement hits exactly 1
site. Same script verified `controls` and `modes` (2026-11-28, `quint 0.32.0`):

- `controls`: switching 26 negative-control `run`s to `Fixed` failed 25/26 (`handleRecreateUnderCreationRunsInsideTheWaitTest`
  passed since it only pins `Creation` wait; 11.13.11); boundary `untoldEscalationStillTellsAnEscalatedFailureTest` passed on
  `Fixed` and failed under unnarrowed `UntoldEscalation`
- `modes`: 25 modes at 20 steps / 10k (seeds `0x1`–`0x3`): 21 violated 3/3 (including narrowed `UntoldEscalation`), while
  `DropRecreateWhileWaiting`, `IgnoreUndecidedRecreate`, `NoChildCheck`, and `ResumeWithoutCause` missed 0/3 (pinned by
  scripted `run`s)

**(b) Does every action fire at least once?** (Re-measured reproducibly via `scripts/quint_actor_termination_evidence.py
witnesses`, adding `var last: str` and pure branch labelers, 2026-11-28, `quint 0.32.0`, seed `0x1`, 0 invariant violations):

- All 6 actions (`spawn`, `send`, `stop`, `runSys`, `receive`, `tellRest`): fired in 19.96–100% of traces at 20 steps / 10k
  and 40.97–100% at 40 steps / 50k (`receive` lowest)
- 38 branch labels: 35/38 fired at both 20/10k and 40/50k (rarest at 20 steps: dropped `Failed` 5, `ChildTerm` finishing
  `Recreation` 6, instanceless `Resume` 37)
- **3 labels at 0** (even at 40/50k):
  - `sys_createSkipped` (`handleCreate` defensive guard): unreachable in 4b since `Create` is sent once at queue head; kept
    as defensive guard per #349 below
  - `sys_failedRestartOverBudget` and `receive_failGuardianOverBudget` (`x.b.restarts > 0` false): **unreachable with
    `FAILS = 3`, `RESTARTS = 3`** (at most 1 decision per failure, so 4th restart cannot occur). Exercised in #349 below via
    2 dedicated `run`s with budget 3/1
- Deep states: `Recreate` stashed during `Recreation` wait (#254 item 1): 0 at 20/10k, 28 at 40/50k; 2nd restart of same
  instance: 1 and 242; waits, `fatal`, escalation perpetrator, suspend >= 2: 0.81–88.31% at 20/10k

**#349 Follow-Up Verification (Base `4217dd25`, `quint 0.32.0`)**

With default budgets 3/3, each start/receive/escalation failure consumes 1 failure budget and yields at most 1 decision, so
a 4th restart decision never arises (confirmed 0 hits and 0 violations at 20 steps / 1,000 samples, seed `0x349`). Dedicated
initialization keeps `FAILS = 3` with `RESTARTS = 1`, triggering 2 normal failures (observing remaining 0 + `[Recreate]` on
the 1st, then requesting a 2nd `Restart`):

| Deterministic `run` | State Observed on 2nd Decision |
| --- | --- |
| `guardianRestartBudgetTest` | Live guardian (`fnRoot = false`) sends `[Terminate]` to `p`; afterward `p` is `Free` with 1 completed restart. |
| `parentRestartBudgetTest` | `p` decides `c1`'s `Failed` under all-for-one, recording both `c1` and healthy `c2` in `toDie`; both queues hold `[Terminate]`. |

Because this model shares one global budget, inspection covers up to the post-exhaustion stop requests (completion of both
children and one-for-one parent exhaustion are outside scope; per-child history/order is #333).
[Pekko v2.0.0 FaultHandling.scala](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala#L554-L566)

Keep `handleCreate`'s defensive guard and exclude `sys_createSkipped` from reachability: every incarnation's `spawn` places
one `Create` at queue head, `runSysWith` pops head without stashing `Create`, start retries go through `Recreate` →
`faultCreate`/`finishCreate`, and entering `Termination` requires processing own `Terminate` first, so `Create` never
reaches an already-created or terminating actor under `Fixed`.
[Pekko v2.0.0 ActorCell.scala](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L661-L685)

Reproduce from repository root:

```sh
spec=crates/actor/kernel/specs/impl/actor_termination_impl.qnt
quint typecheck "$spec"
quint test "$spec" --seed=0x349 --max-samples=1
python3 scripts/quint_actor_termination_evidence.py witnesses --steps 20 --samples 1000 --seed 0x349
```

All 72 existing + 2 new `run`s passed. `controls` passed all 36 `Fixed` runs (34 default, 2 dedicated) unchanged and failed
36/38 negative controls switched to `Fixed` (plus the 2 expected passes: `Creation` wait and `UntoldEscalation` boundary,
which failed under unnarrowed escalation — all 39 as expected).

`python3 scripts/quint_actor_termination_evidence.py all --seed 0x1` also exited 0 (12 mutants and 39 controls as expected;
28/35 faulty modes violated at 20 steps / 10k; `Fixed` 0 violations with the 3 labels at 0).

Negative controls on the 2 new `run`s (reverted between runs; all 4 exited 1 with `QNT508`):

| Copy Mutation | Failed `run` |
| --- | --- |
| Change `Terminate` to `Recreate` on `rootDecideNow` budget exhaustion | `guardianRestartBudgetTest` |
| Change `stopAll` to `x0` on `handleFailed` budget exhaustion | `parentRestartBudgetTest` |
| Change expected queue after guardian exhaustion to `[Recreate]` | `guardianRestartBudgetTest` |
| Change healthy `c2` expected queue after parent exhaustion to `[Recreate]` | `parentRestartBudgetTest` |

**(c) Mapping between model state/actions and production** (lines in `644ba80` `crates/actor/bundle/src/kernel/executor/executor_value.rs`;
`actor_cell.rs` and `dispatch/mailbox.rs` unchanged from `890918a`):

| Model | Production |
|:---|:---|
| `Actor.phase`, `inst` | Presence of `ActorEntry` and `ActorCell::is_created` (`actor_cell.rs:124`); `Closed` = closed awaiting parent `ChildTerminated`, `Free` = name freed |
| `children` | `ParentEntry.children: Vec<ChildRecord>` (`:192`); model uses an unordered set (#333) |
| `toDie` | `ParentEntry.dying` (`:195`) and `mark_dying` (`:250`); model writes only on parent steps (`Terminate`, `faultCreate`, child-stopping `pre_restart`, plus decision `Stop` in 11.13.23); production `Executor::stop` (`:2215`) marks regardless of caller (Premise 3) |
| `wait` | `ParentEntry.waiting: Option<WaitReason>` (`:198`) |
| `sys`, `queue` | Mailbox system and normal message queues |
| `stash` | `ActorEntry.system_stash` (`:154`) |
| `suspend` | `Mailbox::suspend_count` (`dispatch/mailbox.rs:323`) |
| `failed` | `ActorEntry.perpetrator` (`:151`) |
| `b.restarts` (global budget) | Per-child `ChildRecord.history` (`:216`) and top-level `ActorEntry.restart_history` (`:159`, read by `inline_decide`); at pinned base `4217dd25`: `executor_value.rs:4677–4692,4716–4738,4911–4953,4956–5013`. Model has no windows or per-child counts (#349 table in (b)) |
| `fatal` | `finish_recreate` (`:3984`) failure branch (`:4017-4026`): `suppress_post_stop` (`actor_cell.rs:244`) + inline `handle_terminate` |
| `pending`, `notices`, `parentNotices` | `finish_terminate` (`:2254`) parent `ChildTerminated` and watcher `Terminated` |
| `spawn` | `spawn_at` (`:1566`, inherited `Suspend`s at `:1636`) |
| `send` | `ActorRef::tell` to mailbox (dead letters if closed) |
| `stop` | `Executor::stop` (`:2205`) |
| `runSys` | `system_invoke` (`:2048`, `should_stash` `:2093`, `stash_state` `:2082`, unstash `:2068`) → `handle_system` (`:2108`): `Create` (`handle_create` `:2126`, `create_now` `:2141`), `Terminate` (`handle_terminate` `:2229`), `Resume` (`fault_resume` `:3871`), `Suspend` (`fault_suspend` `:3856`), `Recreate` (`fault_recreate` `:3928`, `fault_create` `:3890`, `finish_create` `:3901`, `finish_recreate` `:3984`), `Failed` (`handle_failed` `:3535`, `apply_directive` `:3686`), `ChildTerm` (`handle_child_terminated` `:2319`) |
| `receive` | `invoke` (`:2967`), routing caught failures to `handle_invoke_failure` |
| `failActor` (pure fn) | `handle_invoke_failure` (`:3489`); `told` models `c6a52e7` `tell_parent` (removed in `644ba80`), always `true` except `UntoldEscalation` |
| `rootDecide` (pure fn) | `inline_decide` (`:3565`) |
| `runSys` args `d`, `rd` | `choose_decision` (`:3631`); model omits decider identity (#319/#332 item 1 and #350 strategy precedence outside model) |
| `runSys` arg `stopKids` | User `pre_restart` (default stops all children) |
| `runSys` arg `ok` | Success/failure of `pre_start`, factory recipe, `post_restart` |
| `tellRest` | Second notice of `finish_terminate` (interleavable by another run) |

**(d) Verification bounds and unmodeled aspects**:

- Bounds: fixed 4-slot tree (`p`, `c1`, `c2`, `g`) + guardian; budgets `SPAWNS = 6`, `STOPS = 2`, `FAILS = 3`, `MESSAGES = 2`,
  `RESTARTS = 3`. CI runs 20 steps / 10k samples on default 3/3 budget plus 74 `run`s (including 2 #349 runs on 3/1) via
  `scripts/quint-check-specs.sh`
- Unmodeled: decider identity (#319/#332), child ordering (#333), per-child restart counts/windows, `Kill`, `post_stop` and
  child-termination-hook failures (#334 C11; caught `pre_restart` panic added 2026-11-29 in 11.13.20; `/user` failure added
  in 11.13.21), external `Recreate` during `Creation` wait (4c), external spawn during `Creation` wait, one-for-one parent
  exhaustion and post-stop completion in #349, which run writes `mark_dying` (caller identity added in 11.13.23; concurrent
  execution still unmodeled), #350 strategy precedence, upstream `faultCreate` overwrite on failed-start `Termination` (11.13.8),
  dead-letter contents, Stage 5 multi-threading
- Random exploration is sampling, not a proof

**Reproducing** (committed in rev 2): after `npm ci` at repo root,

```sh
python3 scripts/quint_actor_termination_evidence.py mutants --seed 0x1                       # (a) 11 broken copies
python3 scripts/quint_actor_termination_evidence.py controls                                 # (a) negative-control runs on Fixed
python3 scripts/quint_actor_termination_evidence.py modes --repeat 3 --seed 0x1              # (a) 29 modes (incl. #336 & #335)
python3 scripts/quint_actor_termination_evidence.py witnesses --seed 0x1                     # (b) 20 steps / 10k
python3 scripts/quint_actor_termination_evidence.py witnesses --seed 0x1 --steps 40 --samples 50000  # (b) 40 steps / 50k
```

Prints Markdown tables, exits 1 with `UNEXPECTED` on mismatch (`mutants` ~9 min, `modes` ×3 ~8 min, `controls` 40 s,
`witnesses` 40 s / few min).

**Remaining items** (not decided/changed in this revision):

- `choose_decision` `speaks`: misreading corrected; owner settled #350 rules (11.13.4), aligned in `57ea251`/`d39b871`
- Reconcile `ActorEntry.restart_history` (`:159`) vs `ChildRecord.history` (`:216`) against 11.13.4
- Unstarted 11.13.13 items in PR #300: needs-decision 2 (C7 parent restart hook count) & 5 (short-circuit count), weakened 2
  (C13 `bob` `pre_restart`/`post_restart`) & 5 (`supervisor_tree_spec.rs` `last` `post_restart`) — operations decides PR
  placement
- Ledger: `ActorSystemSpec` (`ledger/nodes.yaml:1004-1033`) is `unported` (1 ported: `Using`, not #335's 3); `SupervisorSpec`
  (`:4745-4769`) is `unported` (`null`, not #336) — zero divergent cases counted as ported

| Check (2026-11-28, `quint 0.32.0`, rev 1 on `890918a` with unnarrowed `UntoldEscalation`) | Result |
|:---|:---|
| `bash scripts/quint-check-specs.sh` | Exit 0 (`actor_termination.qnt` 45 passing, 0 violations, max 21) |
| `quint run --invariant=invariant` from `UntoldEscalation` (20 steps / 10k, 3 runs) | Violated 3/3 |
| `untoldEscalationLeavesTheParentSuspendedTest` switched to `initWith(Fixed, false)` | Fails (guardian receives `Failed` and queues `Recreate`) |
| 6 mutant copies in (a) (20 steps / 10k) and `postStopOnce` single/pair copies (30 steps / 20k) | All 6 violate; only dual-guard drop violates `postStopOnce` (reproduced via script below) |
| Witness copy in (b) (20/10k, 40/50k) | 0 violations (non-repo copy prior to rev 2 script) |

| Check (2026-11-28, `quint 0.32.0`, rev 2 `.qnt`) | Result |
|:---|:---|
| `bash scripts/quint-check-specs.sh` | Table in 11.13.19 below |
| `python3 scripts/quint_actor_termination_evidence.py mutants --seed 0x1` | All 11 as expected (6 violate, 5 `postStopOnce` pass); 9 min |
| `python3 scripts/quint_actor_termination_evidence.py controls` | 25/26 fail on `Fixed`, `handleRecreateUnderCreationRunsInsideTheWaitTest` passes, boundary run passes on `Fixed` and fails on wide `UntoldEscalation`; 40 s |
| `python3 scripts/quint_actor_termination_evidence.py modes --repeat 3 --seed 0x1` | 21 modes 3/3; `DropRecreateWhileWaiting`, `IgnoreUndecidedRecreate`, `NoChildCheck`, `ResumeWithoutCause` 0/3; 8 min |
| `python3 scripts/quint_actor_termination_evidence.py witnesses --seed 0x1` (20/10k and 40/50k) | 0 violations; see (b) above |
#### 11.13.18 Handoff to Test Author (2026-11-28)

Keep test changes in separate commits from production fixes (11.13.13 rule); align every test with upstream v2.0.0 without
weakening:

1. **Red tests for #319 and #332 (upstream expectations)** — fail before 11.13.4 production fix, pass after:
   - `stage4b_tests.rs` `a_message_to_a_child_under_a_failed_parent_waits_for_the_decision`: remove panicking decider from
     failing `parent`'s own strategy (use default) and assert `ping` sent to `child` runs once after `parent:post_restart`
     and `child:post_restart` (current `child:ping == 0` after `run_until_idle()` is invalid upstream)
   - New red (#319): failing parent with panicking decider for its own children does not run that decider on its own
     failure; after `run_until_idle()`, parent and child both restart and all 3 suspend counts (`stage4b_suspend_counts`) are 0
   - New red (#332): top-level actor with `one_for_one(3).with_decider(|_, _| Directive::Stop)` for its own children fails on
     `"boom"` → `/user` `defaultStrategy` restarts it (`is_actor_terminated == false`, `pre_restart`/`post_restart`); note
     in doc that this assumes default `guardian-supervisor-strategy` (#335)
2. **Restore #320 strength**: revert `a_child_follows_the_strategy_of_its_restarted_parent` (`actor_system_value_test.rs`)
   to `ed9fba5` (`ChangesStrategyOnRestart`, empty `pre_restart`), delete `RecreatesItsKidWithAStoppingStrategy`, update
   `kid_post_restarts` 0 → 1 (`FaultHandling.scala:293-294`), and verify subsequent `boom` stops the surviving child under
   the new `Stop` strategy
3. **Restore #321 strength**: restore `assert!(position(&log, "b:post_restart") < position(&log, "b:m"))` in
   `an_all_for_one_sibling_takes_no_message_while_its_restart_waits` (`executor_value_test.rs`), keeping `a:post_restart` and
   `b-child:post_stop < b:post_restart`, using `f93b541`'s sync point:
   1. Send `boom` to `a`, call `run_one` once (`a`'s `Failed` sits in `guardian`'s queue)
   2. Send `tick` to `guardian`, call `run_one` once (`guardian` handles `Failed` → sends `Suspend` + `Recreate` to `b`, then
      handles `tick` and returns before `b` runs)
   3. Assert `b:post_restart` not yet logged, send `m` to `b`, call `run_until_idle` (`m` waits behind `Suspend` until
      `b:post_restart`, matching `ActorCell.scala:501-504` and `FaultHandling.scala:283`)
4. **#322 (2 assertion messages)**: fix inverted failure messages in
   `an_all_for_one_restart_leaves_a_sibling_that_has_not_started_to_its_create` and
   `two_queued_creates_retry_a_failed_start_once_per_decision` without changing assertions
5. Keep needs-decision 3 (C11, `be_able_to_create_a_similar_kid_in_the_fault_handling_strategy`) unchanged (parent stops; #334)

Added in revision 2 (11.13.19):

6. **Single expectation in `a_held_failure_of_a_child_that_has_left_the_table_is_dropped`**: drop redundant `asked_count <= 1`,
   keep `asked == 0`; note test currently never fails `c` (`boom` goes to dead letters). Candidate fix: send `boom` only to
   `g` and `c` (not `p`), asserting `boom` absent from dead letters and `asked == 0` (verified on `644ba80`: `asked == 0`,
   dead letters empty, `p:post_restart` = 1; matches `FaultHandling.scala:307-324`). Test author chooses form and aligns name/doc
7. **`mark_dying` unit test** (11.13.12): in Stage 4b PR add only the upstream-matching parent-stop case (`g:pre_restart`,
   `x:post_stop`, `g:post_restart`); defer non-parent `system.stop` red to #347 (11.13.23)

Added per #350 owner decision (2026-11-28):

8. **Do not include #350's 3 red tests** (`a_child_started_with_a_strategy_is_decided_by_its_parents_strategy`,
   `a_child_started_with_a_restart_limit_is_restarted_by_its_parents_policy`,
   `a_child_started_with_an_all_for_one_strategy_does_not_restart_its_siblings`): they contradict Rule 1 (11.13.4) and 19
   tests from `main` (confirmed failing on `d35ca6d` at `:318`, `:351`, `:388`). Keep `f31123e`'s other 2 edits (item 6 and
   #332 doc). Rule 1 is now verified by `a_child_started_with_a_strategy_is_decided_by_it_under_a_parents_all_for_one`,
   `…_over_the_parents_decider`, `…_without_a_decider_is_decided_by_it`, and
   `a_child_started_with_an_all_for_one_strategy_takes_its_siblings_along` (item 9.3)

Added from PR #300 pre-merge reading (`65c9ee1`, Opus 5.5, `review-300-final.md`; items 1–2 red before fixes, 3–5 closing
mutation-test gaps m2/m4/m6):

9. **Pre-merge reading reds (1–2) and mutation gaps (3–5)**:
   1. **Child spawned in `pre_restart` runs after parent restart** (11.13.6; `FaultHandling.scala:280`, `:293-294`,
      `Children.scala:340-347`): parent spawns `late` in child-preserving `pre_restart`, expects `late:pre_restart`,
      `late:post_restart`, `late:ping`, and suspend 0 (`65c9ee1` missed `late:ping`). Also update
      `a_child_created_under_a_suspended_parent_receives_the_parents_suspend` (`stage4b_tests.rs:808`, `:837-839`) from
      `Some(1)` to 0 and verify `late` processes normal messages after `late:post_restart`
   2. **Second failure while already failed suspends prior perpetrator child too** (11.13.3; `FaultHandling.scala:220-225`):
      parent `p` (panicking decider + panicking `with_child_terminated` hook, child-preserving `pre_restart`) fails on
      `Failed(c)` then `ChildTerminated(d)`; expect no `debug_assert` panic (`65c9ee1` panicked at `:3984`), `c` handles
      `ping` only after final `Recreate`, all suspends 0
   3. **Spawn-time all-for-one strategy applies to siblings under non-top-level parent** (m2; 11.13.4): verified by
      `a_child_started_with_an_all_for_one_strategy_takes_its_siblings_along` (`stage4b_tests.rs`)
   4. **Child spawned while waiting on children restarts with survivors** (m4; 11.13.6): verified by
      `a_child_created_while_the_restart_waits_is_restarted_with_the_survivors` (`spawn_inheriting`) and
      `a_child_created_in_the_child_terminated_hook_is_restarted_with_the_survivors` (`stage4b_tests/recreate_test.rs`;
      confirmed fails if hook moves past `finish_recreate`)
   5. **`faultResume` forwards cause only to perpetrator child** (m6; 11.13.7; `FaultHandling.scala:146-151`,
      `Children.scala:216-222`): verified by `a_resume_after_a_failure_carries_the_cause_to_the_perpetrator_child_only`
      (`executor_value_test.rs`)

#### 11.13.19 PR #300 Design Fixes Round 2 (2026-11-28, Against `644ba80`)

Addresses DS41F adversarial review (`a842f1a`/`be66057`) and prior reading. Upstream: Pekko v2.0.0; production lines:
`644ba80`. Touched only this doc, `actor_termination.qnt`, and `scripts/quint_actor_termination_evidence.py`.

| # | Finding | Disposition | Updated Sections |
|:---|:---|:---|:---|
| 1 | `run` count (45 vs 44) | Adopted; added boundary `run` → 46 (19 positive, 26 negative, 1 boundary) | 11.13.11, 11.13.17 (d) |
| 2 | `asked` in `a_held_failure_of_a_child_that_has_left_the_table_is_dropped` | Adopted: single expectation `asked == 0` (`c` suspended before `boom`, confirmed on `644ba80`); noted test doesn't test its name | 11.13.13 items 1 & 10, 11.13.18 item 6 |
| 3 | Which run writes `mark_dying` | Adopted: rewrote Premise 3 (`shallDie` upstream vs any caller in `Executor::stop` → #347, `post_restart` → #301); aligned 11.13.12 test | Premise 3, 11.13.4 rule 2, 11.13.6 step 2, 11.13.12, 11.13.17 (c)/(d), 11.13.18 item 7 |
| 4 | "Child suspended by `p`" | Adopted: aligned `untoldEscalationLeavesTheParentSuspendedTest` with `c6a52e7` (`c1` suspends `g`, checks all 3 suspends) | `.qnt`, 11.13.11 table |
| 5 | `requestRestartPermission` counting | Adopted: only `:59`, `:79`, `:82` mutate counts; `:58` and `:61` do not | 11.13.5, 11.13.4 rule 2.1, 11.13.13 item 5 |
| 6 | `:114` after `pre_restart` panic | Adopted: conditional on whether `toDie` is empty | 11.13.11 |
| 7 | #332 assumes default `guardian-supervisor-strategy` | Adopted (#335 tracks config gap) | 11.13.4, 11.13.18 item 1 |
| 8 | `speaks` | Adopted (later corrected: matches `main`, not a #300 divergence; #350 documents precedence rules) | 11.13.4, 11.13.17 |
| 9 | `!escalation` in `own_strategy` branch | Adopted: added all-for-one early return and `!inputs.escalation` | 11.13.4 |
| 10 | `Termination` state wording | Adopted with modification: reachable in 4b under restart-init strategy or child-preserving `pre_restart` (verified in Quint copy); filed #348 | 11.13.8, 11.13.17 (d) |
| 11 | When `m` is sent in #321 | Adopted `f93b541` sync point (`run_one`, `tick` to `guardian`, `run_one`) | 11.13.18 item 3 |
| 12 | `UntoldEscalation` vs `tell_parent = false` | Adopted with modification: `p` matches top-level actor; narrowed to one-for-one non-escalation + added boundary `run` | `.qnt`, 11.13.4, 11.13.11, 11.13.17 |
| 13 | Reproducing Quint (a)/(b) | Adopted: added `scripts/quint_actor_termination_evidence.py`; discovered budget-exhaustion branch unreachable at 3/3 | 11.13.17 (a)/(b)/(d) |

**New issues filed** (all 3 subsequently opened and linked):

1. `mark_dying` written by non-parent callers (Premise 3, since `main`) → **#347**
2. `speaks` (later corrected to fraktor strategy precedence rules) → **[#350](https://github.com/fraktor-io/fraktor-rs/issues/350)**
3. `Termination` state for instanceless failed-start actors receiving `Recreate` (11.13.8, since `main`) → **#348**

**Deferred to next spec revision**: budget-exhaustion branch unreachable at `FAILS = 3`/`RESTARTS = 3` and `handleCreate`
defensive guard → **[#349](https://github.com/fraktor-io/fraktor-rs/issues/349)**.

**Re-read**: Verified `.qnt` edits touched only negative controls without affecting `Fixed` or tests beyond 11.13.18 items 1
(#332 doc), 6 (`asked`), and 7 (#347).

| Check (2026-11-28, `quint 0.32.0`, rev 2 tree) | Result |
|:---|:---|
| `bash scripts/quint-check-specs.sh` | Exit 0 (`actor_termination.qnt` 46 passing, 0 violations, max 21) |
| `python3 scripts/quint_actor_termination_evidence.py` (`mutants`, `controls`, `modes`, `witnesses`) | Matches 11.13.17 (a)/(b); 0 unexpected rows |
| `untoldEscalationLeavesTheParentSuspendedTest` on `Fixed` (`controls`) | Fails as expected |
| `Recreate` arriving at instanceless `c1` in `Termination` (scratchpad `.qnt` `run`) | Reached (`stash == [Recreate]`, `invariant` holds) |
| Throwaway observation tests on `644ba80` (`cargo test -p fraktor-actor --lib`) | Confirmed `asked == 0` + dead-letter `boom` (2 `p:post_restart`), no-`p`-boom `asked == 0` + empty dead letters (1 `p:post_restart`), and `system.stop` wait order (`g:pre_restart`, `y:post_stop`, `x:post_stop`, `g:post_restart`) |
| `python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` | 0 errors |
| `npm run check:aislop` | Findings match `scripts/aislop-accepted.json` |

No repo Rust code was edited, so repo Rust build/tests were not run.

#### 11.13.20 #336: Aligning `pre_restart` Panics with Upstream (2026-11-29)

Design for [Issue #336](https://github.com/fraktor-io/fraktor-rs/issues/336) (audit item 8): temporary divergences are fixed
before further porting (owner decision, 2026-11-28). Fraktor lines refer to `main` (`e683bd2`), upstream to Apache Pekko
v2.0.0. Rewritten 2026-11-29 incorporating 2 owner decisions, operational decisions, and an independent Opus adversarial
review (48 items) with prototype.

(Addendum 2026-11-29) Landed in `main` `4e56e0a` via PR #407; lines below remain pinned to pre-fix `e683bd2`. On `4e56e0a`,
failed-message writes are at `executor_value.rs:3109-3110` (`Kill`), `:3144-3145` (`receive`), `:3640-3641` (`handle_failed`),
clears at `:3068-3069` (`invoke`) and `:4134-4135` (second half), and `pre_restart` fallback at `:4066` — updated in #311
(11.13.22).

**Upstream behavior**: `faultRecreate` (`dungeon/FaultHandling.scala:92-118`) unconditionally wraps `preRestart` in `try`:

1. Set `optionalMessage` from `currentMessage` (`None` if absent; `:101`)
2. `if (!isFailedFatally) failedActor.aroundPreRestart(cause, optionalMessage)` (`:104`)
3. Catch via `handleNonFatalOrInterruptedException`, wrap in `PreRestartException(self, e, cause, optionalMessage)`, and
   `publish(Error(ex, self.path.toString, clazz(failedActor), e.getMessage))` (`:105-108`) without propagating to supervisor
   (`Actor.scala:213-217`)
4. `finally { clearActorFields(failedActor, recreate = true) }` (`:109-111`)
5. Assert at `:113`, then `if (!setChildrenTerminationReason(ChildrenContainer.Recreation(cause))) finishRecreate(cause)`
   (`:114`) — same path as non-panicking `preRestart`

Never sets `FailedFatally` (only `:299` `finishRecreate` `catch` sets it; 11.13.11).

`PreRestartException` (`Actor.scala:225-236`) subclasses `ActorInitializationException`; `getCause` is the thrown exception
and `getMessage` is (`enrichedMessage` `:203-204` prepends `<path>: `):

```text
<path>: exception in preRestart(<originalCause.getClass>, <m.getClass or None>)
```

The published `Error` carries cause `PreRestartException`, log source = actor path, and message = `e.getMessage`
(`"Don't wanna!"` in `SupervisorSpec`). `EventFilter[PreRestartException]("Don't wanna!")` matches when
`throwable.isInstance(cause)` and either `msg` or `cause.getMessage` matches (`TestEventListener.scala:332-336`).

**Current fraktor** (`main` `e683bd2`, pre-#335):

- `fault_recreate` (`executor_value.rs:3969-4014`) runs `pre_restart` under catcher if present, else directly (`:3983-3992`)
- With catcher (`ActorSystem::with_failure_catcher`, `FraktorSpec`): publishes `RUNTIME_CAUSE` (`RuntimeException`, no
  `cause_message`, `:3994-3996`) and continues restarting without setting `fatal`
- Without catcher (`ActorSystem::new`, `actor_system_value.rs:103-105`): unwinds through `Lent::drop` (`:4209-4216`) →
  `mark_fatal` (`:3288`) → `stop_all` on next `lend` (`:3305-3309`)
- No `PreRestartException` type or event exists
- On decider-panic escalation (`handle_failed`, `:3575-3580`) or parent restart after deciding `Failed`, `failed_sender` is
  unset so `pre_restart` `sender()` falls back to self (`:3982`), whereas upstream sets `currentMessage = Envelope(f, f.child, system)`
  at top of `handleFailure` (`FaultHandling.scala:306`) so `optionalMessage = Some(Failed)` and `sender() = child`
  (`ActorCell.scala:615-618`, cleared only on `invoke` success `:578` and `clearActorFields` `:738`)
- `Kill` is `&str` `"Kill"` (`executor_value.rs:88`, `:3045`, `:1150`, `:1303`, `dead_letters_shared.rs:114`) instead of
  `case object Kill` (`Actor.scala:68`) throwing `ActorKilledException("Kill")` (`ActorCell.scala:594`, `Actor.scala:177`)

Measurements on `e683bd2` (throwaway worktree):

| Scenario | Published `Error`s (Order; All Source = Child Path) | Outcome |
|:---|:---|:---|
| With catcher; `SupervisorSpec.scala:421-460` (1st `pre_restart` panics, 2nd recipe panics) | `RuntimeException` `"Expected"`, `RuntimeException` `"Don't wanna!"`, `RuntimeException` `"Don't wanna!"` (no `cause_message`) | No reply to `Ping` (stopped; #301); 2 instances; system alive |
| With catcher; same without recipe failure | `RuntimeException` `"Expected"`, `RuntimeException` `"Don't wanna!"` | Replies `pong` to `Ping` |
| Without catcher; `Kill` to all-for-one child whose `pre_restart` panics | None | `run_until_idle()` unwinds, next `is_terminated()` true, 0 `post_restart` (matches `18f6690`) |

**Fixed shape** (2 owner decisions 2026-11-29 + operational decisions; lines on `e683bd2`):

1. **Always catch under `std` per upstream** (Owner decision 1). Supply the default catcher via **boundary port**
   (`ShardBoundary`, `kernel/executor/shard_boundary.rs:33`, Option B below): add defaulted
   `fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> { None }` and have `std` `ChannelBoundary`
   (`adaptor/channel_boundary.rs:79`) return `Some(Arc::new(UnwindCatcher))`. `ActorSystem::with_setup`
   (`actor_system_value.rs:115-136`) installs it if returned; `with_failure_catcher` / `with_setup_and_failure_catcher`
   override via `set_failure_catcher` (`executor_value.rs:886`). Kernel stays `no_std` with zero `#[cfg(feature = "std")]`,
   and all 52 `ActorSystem::new(name, Arc::new(ChannelBoundary::new()))` call sites catch by default (matching
   `monotonic_time` and `wake_signal`). Custom boundaries default to `None` (document recommending `UnwindCatcher` on `std`);
   `FunctionBoundary` stays `None`

   Options prototyped on `c2959bd` (`e683bd2` code):

   | Option | Shape | `ActorSystem::new(…, ChannelBoundary)` Catches by Default? | `syn-check` (All 10 Rules incl. `cfg-std-forbid`, `port-adaptor-boundary`) | Public API | Full Test Suite | `no_std` Kernel |
   |:---|:---|:---|:---|:---|:---|:---|
   | A | Add `ActorSystem::on_std(name)` in `adaptor/std_actor_system.rs`; keep kernel `new` catcher-less | **No** (unwinds and terminates; 52 `new` sites stay unfixed) | Clean | +1 constructor | Unchanged (not run) | Unchanged |
   | **B (adopted)** | Add defaulted `failure_catcher()` to `ShardBoundary`; `ChannelBoundary` returns `UnwindCatcher`; `with_setup` installs it | **Yes** (measured: catches, system stays alive; custom boundary and `without_failure_catcher` unwind) | Clean | +1 defaulted trait method (non-breaking); changes `ChannelBoundary` behavior | 1,709 passed across 149 binaries, 0 failed (3 tests switched to `without_failure_catcher`) | `--no-default-features` and `thumbv7em-none-eabihf` pass (`None` on `no_std`) |
   | C | Add `FailureCatcherSetup` to kernel setup; `UnwindCatcher::setup()` in adaptor | **No** (`new` and empty setup unwind) | Clean | +`FailureCatcherSetup`, `UnwindCatcher::setup` | Unchanged (not run) | Unchanged |

   Only Option B satisfies catching on `ActorSystem::new` + `ChannelBoundary` without suppressions or kernel `#[cfg]`.
2. **Environment differences (not fixed)**: `no_std` kernel has no `catch_unwind` (`lib.rs:3`,
   `supervision/failure_catcher.rs:21-31`) and `panic = "abort"` aborts the process; under `std` unwind, catches per upstream
   (mapping unwind + next-call `stop_all` to upstream fatal path, `reference.conf:90`, `ActorSystem.scala:875-896`)
3. **Catcher-less constructor restricted to `test-support`** (Owner decision 5): `#[cfg(feature = "test-support")] pub fn
   ActorSystem::without_failure_catcher(name, boundary)` calling `Executor::clear_failure_catcher`. Missing public config
   equivalent to `jvm-exit-on-fatal-error` tracked in [#393](https://github.com/fraktor-io/fraktor-rs/issues/393)
4. **Emit upstream `PreRestartException` event** (table below), keeping `:4000-4008`, no `fatal`, and stash restore (`:3976`)
5. **Match upstream `cause_message` wording and order** (Owner decision 2), substituting Rust `core::any::type_name` for JVM
   class names
6. **Carry `cause_type: &'static str`** (Owner decision 3) on `RunOutcome::Failed`, `Failure`, and `RestartCause`
   (`dispatch/system_message.rs:32-60`), keeping `cause_name` unchanged
7. **Make `Kill` and `ActorKilledException` public types** (Owner decision 4, in #336): `pub struct Kill;` and
   `pub struct ActorKilledException` under `kernel/actor/`; string `"Kill"` becomes an ordinary message (4 production sites +
   22 test sites across 11 files)
8. **Escalation and post-`Failed` parent** (operational decision): at top of `handle_failed` (`:3563`, before
   `is_child_in_table`), set `failed_sender = Some(failure.child.clone())` and message type `type_name::<Failure>()`
   (upstream `:306`; clears at `:3008`/`:4037`, later replaced by #311 in 11.13.22). Side effect: parent stopping without
   another normal message after deciding `Failed` sees child as `post_stop` `sender()`, matching upstream
9. **`EventFilter` superclass matching and counting wait for #382** (Owner decision 6); #336 tests stay valid before and after

| Field | Value | Upstream |
|:---|:---|:---|
| `cause_name` | `PreRestartException` | `FaultHandling.scala:106` |
| `cause_message` | `{actor_path}: exception in preRestart(class {cause_type}, {message})` where `{message}` is `class {msg_type}` or `None` | `Actor.scala:203-204, 232-235` |
| `message` | `pre_restart` panic message (`adaptor/unwind_catcher.rs:52-60`) | `FaultHandling.scala:107` `e.getMessage` |
| `log_source` | Failed actor's own path | `:107` `self.path.toString` |
| `log_class` | `ACTOR_LOG_CLASS` (`executor_value.rs:91`) | `:107` `clazz(failedActor)` |
| Destination | Event stream + event sink (same as `publish_child_failure`); not sent to parent | `:107`, `Actor.scala:213-217` |

`{cause_type}` (`RestartCause.cause_type`):

| Restart Cause | `{cause_type}` | Upstream |
|:---|:---|:---|
| Panic in `receive`, child termination hook, or decider | Payload downcast: `type_name::<&str>()` (`&str`), `type_name::<String>()` (`alloc::string::String`), else `type_name::<Box<dyn Any + Send>>()` | Thrown exception class |
| `Kill` | `type_name::<ActorKilledException>()` | `ActorCell.scala:594` |
| Start failure (cause for all-for-one siblings) | `pub(crate)` marker `ActorInitializationException` `type_name` (no new public type) | `ActorCell.scala:676-700` |
| Child termination hook spawn rejection under stopping parent | `type_name::<IllegalStateException>()` (`fraktor_actor::kernel::actor::IllegalStateException`, added #410, unified #413) | `dungeon/Children.scala:313-314`, `dungeon/FaultHandling.scala:335-338` |

`{message}` type: `Message::payload_type_name` (`message/message_value.rs:227`) for `receive` failure, `type_name::<Kill>()`
for `Kill`, `type_name::<Failure>()` for escalation / post-`Failed`, and `None` for unfailed siblings/survivors (failed
survivors retain their own failed message type, matching upstream `currentMessage`). Non-string `panic_any(T)` cannot
recover `T`'s name from `Box<dyn Any + Send>`, so uses `Box<dyn Any + Send>` and empty message (`UNKNOWN_FAILURE_MESSAGE`).

Row added to `docs/guides/porting-and-design.md` (Owner decision 2):

```text
| JVM class name (`getClass`; `Class.toString` `class <fqn>`) | Put Rust type name (`core::any::type_name`) after `class `, preserving upstream wording and order. Panic payload type is obtained by downcast (`&str`, `String`, else `Box<dyn Any + Send>`). Causes/messages without Rust values (`Kill`, `ActorKilledException`, start failure) use the port type name | `docs/design/issue-234-multithread-executor.md` 11.13.20 | Owner (decided 2026-11-29) | `type_name` strings are not guaranteed stable by std and vary by crate/location (lib vs `tests/`), so build test expectations from `type_name::<T>()` |
```

Replacement rows for `docs/pekko-differences.md` (closing #336 into 3 entries):

```text
| Environment difference (`no_std`; not unported) | Catcher-less `no_std` kernel | `dungeon/FaultHandling.scala:102-108`, `ActorCell.scala:579-581` | Under `std`, catches per upstream (`ChannelBoundary` returns default `UnwindCatcher` so `ActorSystem::new` catches by default). `no_std` kernel lacks `catch_unwind`; without a boundary/explicit catcher, panics unwind and terminate the system on next call (mapped to upstream fatal path, `ActorSystem.scala:875-896`) | #336 | Won't fix (environment difference) | — |
| Environment difference (Rust `panic = "abort"`; not unported) | Built with `panic = "abort"` | Same | Under `std`, catches per upstream; under `panic = "abort"`, panics cannot be caught and abort the process | #336 | Won't fix (environment difference) | — |
| Temporary (restore upstream) | Public config to disable catcher | `reference.conf:90`, `ActorSystem.scala:891-896` | Catcher-less systems can only be constructed via `test-support` `ActorSystem::without_failure_catcher`; no public config equivalent to `jvm-exit-on-fatal-error` | #393 | | open |
```

**Quint**: Decisions 1–6 do not alter `actor_termination.qnt` transitions (events, cause strings, `sender()`, catcher presence
are outside the model). Re-verified (a)–(d) on the merged `.qnt` with #335 (`killGuardian` + `runSysWith` `preOk`, 56 `run`s:
25 positive, 30 negative, 1 boundary; `preOk` reuses `d == DEscalate` without decrementing `fails`).

(a) Broken variants (2026-11-29, `quint 0.32.0`, seed `0x1`, `scripts/quint_actor_termination_evidence.py`):

| Check | Result |
|:---|:---|
| `modes --repeat 3` (20 steps / 10k, 29 modes) | `PreRestartPanicAborts` 3/3, `PreRestartPanicFatal` 3/3; 5 modes 0/3 (`DropRecreateWhileWaiting`, `NoChildCheck`, `ResumeWithoutCause`, `SuspendThePerpetrator`, `GuardianKeepsSpawning`), rest 3/3 (`IgnoreUndecidedRecreate` 3/3) |
| Single-invariant `quint run` (20 steps / 10k, seed `0x2`) | `PreRestartPanicAborts` violates only `settledMeansResumed`; `PreRestartPanicFatal` violates only `aFailedRestartOnlyStops` |
| `controls` | All 30 negative-control `run`s (incl. #336 and #335) fail on `Fixed`; boundary run passes on `Fixed` and fails on wide `UntoldEscalation` |
| Positive `run`s on faulty modes (`quint test`) | `aPanickingPreRestartStillRestartsTest` fails on both; `aPanickingPreRestartWaitsForTheChildrenItStoppedTest` fails on `PreRestartPanicAborts` and passes on `PreRestartPanicFatal` (does not read `fatal`) |
| `mutants` | All 11 as expected |
| `bash scripts/quint-check-specs.sh` | Exit 0 (`actor_termination.qnt` 56 passing, 0 violations, max 21, mean 20.89) |

(b) Witnesses (`witnesses --seed 0x1`, 20 steps / 10k): `sys_recreatePreRestartPanicsAtOnce` 21,
`sys_recreatePreRestartPanicsWaits` 35, `sys_recreatePreRestartPanicsPostRestartFails` 31 (non-panicking: 111, 114, 59;
`killGuardian` 1,360).

(c) Production mapping:

| Model | Production |
|:---|:---|
| `runSysWith` arg `preOk` | `fault_recreate` catcher result (`executor_value.rs:3983-3992`); `false` = `RunOutcome::Failed` → emits `PreRestartException` |
| `preOk = false` does not set `fatal` | `fault_recreate` skips `suppress_post_stop`/failure branch and proceeds to `:4000` |
| `preOk = false` still waits for children | `:4000-4008` (`WaitReason::Recreation` if `dying` non-empty, else `finish_recreate`) |
| `PreRestartPanicAborts`, `PreRestartPanicFatal` | Guard against implementation bugs (returning on panic; reusing `finish_recreate` failure branch) |
| Model covers caught systems only | `ChannelBoundary` default `UnwindCatcher`; catcher-less systems outside model |

(d) Scope and unmodeled aspects:

- Same bounds as 11.13.17 (d) and 11.13.21 (d), 56 `run`s
- `preOk` only affects the 2 faulty modes (`Fixed` ignores it), so #336's model evidence rests on the 2 negative controls and
  mode exploration (review 4-1)
- Unmodeled: event fields, `cause_type` lifetime, escalation `sender()`, catcher presence, `Kill` type (verified by T2–T8);
  `aFailedRestartOnlyStops` revisited in #301
- Sampling, not proof

**Prototype comparisons**:

| Comparison | Result | Adopted |
|:---|:---|:---|
| Event shape (`fault_recreate` publish + type field) | 2nd `Error` is `PreRestartException` with `cause_message`, `Ping` → `pong`, 1,709 tests pass | Adopted |
| Cause field (Options A, 1, 2, 3) | A (`cause_name`) violates decision 2; 1 (`type_name_of_val`) always gives `dyn Any + Send`; 2 downcasts `&str`/`String`; 3 adds `Kill`/`ActorKilledException` | Option 3 (Decisions 2, 4) |
| Escalation (proto (1)) | `pre_restart` `sender()` = child, ends with `class …::Failure)`; 1,717 tests pass | Adopted (operational) |
| `std` default catcher in kernel `#[cfg(feature = "std")]` | Hits `syn-check` `cfg-std-forbid` | Rejected |
| Default catcher placement (Options A, B, C) | Only B catches on `ActorSystem::new` + `ChannelBoundary`, passes `syn-check`, 1,709 tests, and `no_std` check | Option B (Decisions 1, 5) |
| Quint: no change / dedicated `nondet` / reuse `d` | Dedicated `nondet` 1.6–2.2x slower; reusing `d` has no overhead | Reuse `d` |

**Boundaries with #301, #335, #311, #382, #392, #393**:

- **#301**: #336 leaves second-half failure (`:4060-4069`) untouched; T1 goes to #301; `PostRestartException` will reuse
  `cause_type`; #301 updates `PreRestartPanicFatal` alongside `aFailedRestartOnlyStops`
- **#335** (11.13.21): `/user` `Kill` uses new `Kill` type; panics under `std` catch via `UnwindCatcher`; `PreRestartException`
  does not propagate to parent
- **#311**: #336 sets sibling message type to `None` and aligns escalation/`Failed` parent; #311 unifies both fields and
  fixes hooks without `currentMessage` (11.13.22)
- **#382**: `EventFilter` `isInstance` and first-match counting; #336 tests work before and after
- **#392**: reentrancy under default catcher; **#393**: public config to disable catcher

**Disposition of adversarial review (`review-336-design.md`, 48 items)**:

| Item | Decision | Placement or Reason |
|:---|:---|:---|
| 1-1 Escalation / post-`Failed` parent | Adopt | Fixed shape 8, T8 |
| 1-2 Catcher-less "fixed in #336" | Adopt | Fixed shape 1–3 (Decision 1), 11.13.11, 11.13.14 |
| 1-3 T6 "default decider" | Adopt | T6 uses `one_for_one(3)` (`ActorLifeCycleSpec.scala:53`) + default-strategy control |
| 1-4 Cause field using `cause_name` | Adopt | `{cause_type}` table (Decision 2) |
| 1-5 Panicking `pre_restart` decrementing `fails` | Reject | No-op in `Fixed`; only reduces exploration of other failures |
| 1-6 Line verification | Verified | No change |
| 1-7 "No impact on existing tests" | Verified | Confirmed by prototype (1,717 tests) |
| 1-8 Default `pre_restart` not unwatching | Reject (out of scope) | Reported (`Actor.scala:628-631`); T5 unwatches via public API |
| 2 Caught-system measurement | Verified | Matches "Current fraktor" |
| 3-1 (a) Cause field | Adopt | Decision 2 |
| 3-1 (b) `originalCause eq null` `"null"` | Reject | Fraktor restarts always carry a cause |
| 3-1 (c) Path | Verified | `target.path()` |
| 3-2 Empty/null message | Reject | Existing `UNKNOWN_FAILURE_MESSAGE` policy, out of scope |
| 3-3 Source / log class | Verified | Per table |
| 3-4 No concrete cause object | Reject (out of scope) | `EventFilter` matches `cause_message`; reported |
| 3-5 Type field lifetime | Adopt | Fixed shape 8; fixed overstatement on failed survivors |
| 4-1 Strength of `preOk` evidence | Adopt | Added to (d) |
| 4-2 Witness label meaning | Adopt | Added to (b) |
| 4-3 Budget | Reject | Same as 1-5 |
| 4-4 #301 handoff | Verified | #301 boundary |
| 5-1 `DieReply` type and expectation | Adopt | Built from `type_name::<T>()` (Decision 2); unit struct |
| 5-2 T2 zero count | Adopt | 2 upstream filters + event stream check (operational) |
| 5-3 `PreRestartException` matching | Verified | `final case class` → exact == `isInstance` |
| 5-4 T4 unspecified details | Adopt | Specified in T4 |
| 5-5 T5 `stop_children` | Adopt | Public API only (operational) |
| 5-6 T6 strategy | Adopt | T6 |
| 5-7 T7 type and children | Adopt | T7 (childless) |
| 5-8 Not sent to parent | Adopt | Decider call count in T2 |
| 5-9 Verify default `new` | Adopt | T7 uses `ActorSystem::new` without explicit catcher |
| 6-1 Sections needing rewrite for Decision 1 | Adopt | This section + 11.13.6, 11.13.11, 11.13.14, 11.13.21 |
| 6-2 3 failing tests | Adopt | Stage 2 test updates |
| 6-3 Catcher-less constructor | Adopt | Fixed shape 3 (Decision 5) |
| 6-4 Kernel referencing adaptor | Adopt | Option B boundary port (avoids `cfg-std-forbid` with zero suppressions) |
| 6-5 Outdated docs | Adopt (rustdoc) | Implementation item 9; historical design docs untouched |
| 6-6 `panic = "abort"` | Adopt | Fixed shape 2, differences row |
| 6-7 Cause field name | Adopt | Decision 2 |
| 6-8 `Kill` type | Adopt | Fixed shape 7 (Decision 4) |
| 6-9 `Failed` type name | Adopt | `type_name::<Failure>()` |
| 6-10 Environment difference bullet | Adopt | Replaced with correspondence table row |
| 6-11 Filter divergence | Adopt | #382 |
| 7-1 Escalation sender and message | Adopt | Fixed shape 8 |
| 7-2 Cause field | Adopt | Decision 2 |
| 7-3 `Kill` as `&str` | Adopt | Decision 4 |
| 7-4 Panic `cause_name` always `RuntimeException` | Partial adopt | Cause text uses payload type (Decision 2); `cause_name` dispatch reported outside #336 |
| 7-5 Any panic in catcher-less system terminates | Adopt | Fixed shape 2, 2 differences rows |
| 7-6 `EventFilter` exact match | Adopt | #382 |
| 7-7 No concrete `Error` cause | Reject (out of scope) | Reported |
| 7-8 Default `pre_restart` unwatch | Reject (out of scope) | Same as 1-8; reported |
| 7-9 `pre_restart` lacks message param | Reject (out of scope) | Public trait signature change; reported |
| 7-10 Port name after `class ` | Adopt | Decision 2 correspondence row |

Other prototype findings reported: `EventFilter` counting (#382) and `PoisonPill` remaining `&str` (Decision 4 scopes to `Kill`).

**Handoff to test author (Sonnet)**: #336 closes with T2–T8 (T1 goes to #301). Build expected strings from
`core::any::type_name::<T>()` (unstable across lib/`tests/`); use only upstream `EventFilter`s and assert negatives via
`EventStream` subscription:

| # | Location & System | Input | Expectation | Current (`e683bd2`) |
|:---|:---|:---|:---|:---|
| T2 | `tests/`, `FraktorSpec` | T1 minus recipe panic: child under `one_for_one(3, 10s)` parent (counting decider returning `Restart`), `init % 3 == 0` panics `"Don't wanna!"` in `pre_restart`, `receive` replies to unit struct `DieReply` then panics `"Expected"`, replies `Pong` to `Ping` | 2 upstream `filter_events` (`RuntimeException`/`Expected` ×1, `PreRestartException`/`Don't wanna!` ×1); event stream has exactly 1 `Error` with `"Don't wanna!"` and `PreRestartException`; `Ping` → `Pong`, `inits == 2`, decider called once (`Actor.scala:213-217`), system alive (decider on parent `supervisor_strategy()` per #350) | Red (`RuntimeException`) |
| T3 | Same as T2 | Inspect `PreRestartException` `Error` from T2 | `cause_message() == format!("{}: exception in preRestart(class {}, class {})", path, type_name::<&str>(), type_name::<DieReply>())`, source = child path, message = `"Don't wanna!"`, `"Expected"` precedes it | Red (no `cause_message`) |
| T4 | `tests/`, `FraktorSpec` | `all_for_one(3, Unbounded)` parent with `a` (panics `"Expected"` in `receive`, clean `pre_restart`) and `b` (normal messages only, panics `"Don't wanna!"` in `pre_restart`) | Exactly 1 `PreRestartException` from `b` with `format!("{}: exception in preRestart(class {}, None)", b_path, type_name::<&str>())`; `b` `post_restart` == 1, replies to `Ping` | Red |
| T5 | `tests/`, `FraktorSpec`, public API only | Parent spawns `"kid"` in `pre_start`; `pre_restart` calls `context.child("kid")`, `unwatch`, `stop`, then panics `"Don't wanna!"` (`Actor.scala:628-631`) | `kid` `post_stop` precedes parent `post_restart` (`FaultHandling.scala:114`); 1 `PreRestartException` | Red on `PreRestartException` |
| T6 | `tests/`, `FraktorSpec` | `Kill` to child under `one_for_one(3)` (`ActorLifeCycleSpec.scala:53`) whose `pre_restart` panics `"Don't wanna!"` | `cause_message` uses `type_name::<ActorKilledException>()` and `type_name::<Kill>()`, restarts and answers next message; **control**: `default_strategy()` stops child with 1 `ActorKilledException` and 0 `PreRestartException` (`FaultHandling.scala:218-223`) | Red (no `Kill` type) |
| T7 | `tests/`, **default `ActorSystem::new` (no explicit catcher)** | Childless actor without custom `pre_restart` whose `post_stop` panics `"Don't wanna!"` fails on `DieReply` (`actor_trait.rs:76-79`) | 1 `PreRestartException` with `DieReply` `cause_message`, `post_stop` → `post_restart`, system alive (`!is_terminated()`) | Red (unwinds & terminates) |
| T8 | In-crate unit test (`stage4b_tests.rs` style; `Failure` is `pub(crate)`), caught system | Escalation: `p`'s decider panics `"Parent won't"` on `c`'s failure; `p`'s `pre_restart` records `context.sender()` then panics `"Don't wanna!"` | `p`'s `PreRestartException` uses `type_name::<Failure>()`, `sender() == c` (`:306`, `ActorCell.scala:615-618`) | Red (`sender()` is `p`, no type) |

**Landing order (2 phases, operational decision)**:

- Phase 1 (Sonnet red, before muse production): add T2–T5, T7 in `tests/`, T6 in a separate `tests/` file (compile-red on
  missing `Kill`/`ActorKilledException`), T8 in crate unit tests; do not touch existing lib tests yet
- Phase 2 (Sonnet, after muse production): switch `executor_value_test.rs:1678`, `:1713` and
  `tests/actor_system_send_stage1.rs:70-79` to `ActorSystem::without_failure_catcher` (keeping expectations; default-catcher
  reentrancy tracked in [#392](https://github.com/fraktor-io/fraktor-rs/issues/392)); update 22 `"Kill"` test sites across
  11 files to `Kill`; verify T2–T8 green

Prototype (`review-336-proto.patch`) passed 1,717/1,717 tests across 150 binaries; Option B prototype passed 1,709/1,709.

**Handoff to muse (production functions/branches on `e683bd2`)**:

1. `RunOutcome::Failed { message, cause_type: &'static str }` (`supervision/run_outcome.rs:28-36`) + `FailureCatcher` doc
2. `UnwindCatcher::run` (`adaptor/unwind_catcher.rs:42-49`): set `cause_type` via downcast
3. Update `RunOutcome::Failed` matches (10 in `executor_value.rs`, `weak_actor_system.rs:157`, `test_actor_ref_value.rs:413`)
4. Add `cause_type` to `Failure`, `RestartCause` (`dispatch/system_message.rs:32-60`), 5 `Failure` sites,
   `run_child_terminated_hook`, `decide_catching`, `Decision::DeciderPanicked`
5. Add `Option<&'static str>` failed-message type to `ActorCell` (`actor_cell.rs:40-52`) alongside `failed_sender`; write
   at `Kill` (`:3048`), `receive` failure (`:3080`), `handle_failed` head (item 8); clear at `:3008`/`:4037` (later #311)
6. Replace `fault_recreate` `:3994-3996` with `Error::with_cause_and_message` (`Logging/error.rs:122`) for `PreRestartException`
7. Add `Kill` and `ActorKilledException`; replace `KILL` string checks (`:1150`, `:1303`, `:3045`, `dead_letters_shared.rs:114`)
   with `message.is::<Kill>()` (also #335 `/user` `Kill`)
8. Add defaulted `ShardBoundary::failure_catcher()`, return `Some(Arc::new(UnwindCatcher))` in `ChannelBoundary`, install in
   `ActorSystem::with_setup`, add `test-support` `without_failure_catcher` / `clear_failure_catcher`; verify
   `--no-default-features`, `thumbv7em-none-eabihf`, and `tools/syn-check`
9. Update docs (`actor_system_value.rs:153-158`, `executor_value.rs:3866-3872`, `:3286-3299`)
10. Keep `fault_recreate` catcher-less branch (`:3987-3990`) and `:4000-4008` unchanged

**Public API changes**:

| Change | Kind |
|:---|:---|
| Add `cause_type: &'static str` to `RunOutcome::Failed` | **Breaking** (external `FailureCatcher` impls and `Failed { message }` patterns) |
| Add `Kill`, `ActorKilledException` | Additive |
| String `"Kill"` no longer triggers `Kill` | **Behavioral change** (send `Kill` instead) |
| Add defaulted `ShardBoundary::failure_catcher()`; `ChannelBoundary` returns `UnwindCatcher`; `ActorSystem::new` installs it | Additive (non-breaking trait method); **behavioral change** (panics on `ChannelBoundary` route to supervision) |
| `ActorSystem::without_failure_catcher` (`test-support`) | Additive (`test-support` only) |
| `pre_restart` panic `Error` becomes `PreRestartException` with `cause_message` | Behavioral change |

Release-note text for PR body:

```text
Breaking changes:
- Added `cause_type: &'static str` (Rust type name of the panic payload) to `RunOutcome::Failed`. Update external `FailureCatcher` implementations to return `RunOutcome::Failed { message, cause_type }`, and update `RunOutcome::Failed { message }` patterns to `{ message, .. }`.
- Made `Kill` a public type. The string `"Kill"` is now an ordinary message; send `Kill` to kill an actor.
- Added defaulted `ShardBoundary::failure_catcher()` (default `None`), with `std` `ChannelBoundary` returning `UnwindCatcher`. `ActorSystem::new` (plus `with_setup`, `with_extensions`, and `with_dead_letter_trampoline`) installs the boundary's catcher, so actor panics on `ChannelBoundary` route to supervision rather than unwinding to callers (matching upstream). Return a catcher from custom boundaries to catch panics, or use `test-support` `ActorSystem::without_failure_catcher` for catcher-less systems (public config tracked in #393).
```
#### 11.13.21 #335: Aligning Guardian Failures and `/user` Stopping with Upstream (2026-11-29, Rev 2 Same Day)

In [#335](https://github.com/fraktor-io/fraktor-rs/issues/335), we kept guardians as cell-less handles and stopped top-level
children through normal stopping on `/user` failure, shutting down the system after the last child stops. Remaining gaps from
this design (termination result, branch stop order, creation error type, `Kill` suppression) were closed in follow-up work.

##### Current `main` Behavior

Links point to public `main` `74ebe2fcd` (2026-12-03).
[Pekko differences table](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/docs/pekko-differences.md#L91-L94)

- `ActorSystem::when_terminated()` and `terminate()` return a `TerminationFuture` backed by the same **termination result**:
  `Terminated` pointing to root (`existence_confirmed = true`, `address_terminated = true`) for normal shutdown and
  `/user`/`/system` failure/stop. Normal shutdown completes the future after termination callbacks. After a failure of root,
  such as a `Kill` for it, the future never completes and no termination callback runs, as in Pekko: the failure breaks
  `causeOfTermination`, and the bubble walker ignores the end of root that follows (`ActorRefProvider.scala:462`,
  `:483-491`). `system_termination.qnt` states this. Up to
  [#2688](https://github.com/fraktor-io/fraktor-rs/issues/2688), so also at the revision linked here, the future completed
  with the failure.
  [#408](https://github.com/fraktor-io/fraktor-rs/issues/408)
  [Public API](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs#L820-L867)
  [Building termination result](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L6524-L6537)
  [Termination callbacks & completion](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L7791-L7810)
  [Success/failure/retry tests](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/when_terminated_test.rs#L94-L261)
- **Branch stop order** is `/user` → `/system` → root for normal shutdown and `/user` failure/stop (notifying `Terminated`
  per branch), or `/system` → `/user` → root if root or `/system` fails/stops before `/user` begins stopping (preserving
  in-progress order if `/user` already started). Normal shutdown waits for registered `TerminationHook`s before stopping
  `/system`; root/`/system` failure drops hooks and cancels waits.
  [#409](https://github.com/fraktor-io/fraktor-rs/issues/409)
  [Branch stop & progress](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2975-L3064)
  [Termination hooks & branch completion](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L3353-L3410)
  [Driving branches at shutdown](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L6232-L6313)
  [`post_stop` & `Terminated` order tests](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/guardian_failure_test.rs#L638-L735)

  In Pekko root-initiated stop, root requests `/system` then `/user` in name order and waits for both; fraktor's observed
  completion/notification order matches Pekko's stop-request issue order.
  [Pekko stop requests](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L180-L212)
  [Pekko child name order](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala#L79-L122)
- Stopping `/user` **rejects child creation**: `try_actor_of`, `WeakActorSystem::try_spawn_child`, and TestActor creation
  return `ActorCreationError::IllegalState(IllegalStateException::terminating())`
  (`cannot create children while terminating or terminated`), distinct from `InvalidName` and `Configuration`. T6 tests
  normal top-level creation after `/user`'s first `Kill` before system termination.
  [#410](https://github.com/fraktor-io/fraktor-rs/issues/410)
  [Error type](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor/actor_creation_error.rs#L35-L43)
  [Top-level spawn](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L3439-L3453)
  [Weak child spawn](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4033-L4056)
  [TestActor spawn](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4102-L4124)
  [T6](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/guardian_failure_test.rs#L294-L319)
- **`Kill` arriving at a stopping guardian becomes a `DeadLetter`** preserving original sender and recipient (T11: 2nd `Kill`
  to `/user` emits 1 `DeadLetter`, keeping 2 `Error`s). `PoisonPill` (public type in #403) and `Terminated` become
  `SuppressedDeadLetter` addressed to dead letters.
  [#411](https://github.com/fraktor-io/fraktor-rs/issues/411)
  [Stopping delivery branch](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L3178-L3211)
  [Default suppressed types](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor/dead_letters_shared.rs#L62-L79)
  [Undelivered classification](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor/dead_letters_shared.rs#L132-L166)
  [T11](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/guardian_failure_test.rs#L345-L458)

#219 was closed in PR #581: passing `Terminated` to `ActorContext::unhandled` fails with `DeathPactException` and default
`/user` strategy stops on `FailureKind::DeathPact` (exercised by top-level watcher R7).
[PR #581](https://github.com/fraktor-io/fraktor-rs/pull/581)
[#219 in differences table](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/docs/pekko-differences.md#L29)
[Top-level watcher test](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/death_pact_spec.rs#L510-L535)

`ActorSystem::with_setup` reads `GuardianSupervisorStrategy` per system; `inline_decide` skips failures under stopping
`/user`, failing `/user` with the child's cause on `Directive::Escalate` or decider panic while live. #271 added normal
shutdown `post_stop` driving; #396 child termination hooks and #397 `Identify` replies are also implemented.
[Strategy init](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs#L155-L163)
[Failure decision](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L6857-L6926)
[Normal shutdown](issue-271-terminate-hooks.md)
[Supervision & Identify differences](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/docs/pekko-differences.md#L81-L85)

##### Scope Verified by #417 Tests

Local commit `55770b63b` on `640bd1f73` recorded 35 passing `guardian_failure_test` and 10 passing
`guardian_supervisor_strategy_test` cases (45 total, including `6bb062602` for stopping-state child spawn).
[#417](https://github.com/fraktor-io/fraktor-rs/issues/417)

| #417 Item | Observed in Tests |
|:---|:---|
| M1 | `main` test sends `Kill` directly to `/user` `ActorRef`, verifying child stop and hook `sender`; negative control removing direct delivery left child alive. [Direct send test](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/user_guardian_child_terminated_spec.rs#L961-L976) |
| M2 | Pinned build sends `PoisonPill` to `/user`, `Kill` to root, `Kill` to `/system`, ending with 1 root `Error`; negative control omitting `/system` down-flag in root branch emitted 2 extra `/system` `Error`s. |
| M3, M4 | While `/user` waited for children, weak spawn under `/user` and default-parent auto-named TestActor spawn returned `IllegalState`; negative controls removing each check succeeded. Auto-name isolated M4 from downstream name checks. |
| M5 | Finite restart window panicked without clock and succeeded with clock on both weak and TestActor spawns (negative control removed both checks together; individual removal untested). |
| M14 | Pinned build subscribed from another system to 2nd `Kill` `DeadLetter` on stopping root (1 event, sender/recipient verified; negative control 0). Existing stopping-`/system` test subscribes to `StopChild` `DeadLetter`; 2nd `Kill` to `/system` checks `Error` count only. [StopChild test](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/system_termination_test.rs#L955-L984) [2nd Kill to /system](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/tests/guardian_failure_test.rs#L499-L516) |

M6 was verified via `is_terminated_finishes_shutdown_after_last_child_stops_in_direct_receive`: CallingThread
`TestActorRef::receive` processed pending `Terminate` outside `run_task`, scheduling shutdown on last child stop; on
`50eb51e9b` (base `6acfe38ea`) `is_terminated()` returned `true`, while negative control `c9fcf7306` (omitting `with_guard`
shutdown drain) returned `false`.
[Direct receive system messages](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4265-L4278)
[Last-child stop scheduling](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2975-L2995)
[Termination query & lend](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs#L869-L872)
[Pre-lend pending drain](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L7755-L7784)

M6 exercised `lend` (`try_lend` calls the same `with_guard`, untested as first consumer; nested `run_task` tests observe
outermost completion; lock contention and concurrent delivery/supervision/watch/hook overlaps remain unverified).
[Nested run_task test](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value_test.rs#L8434-L8484)

Two cleanup tasks remain from #417: `user_guardian_down` (closing reception and outbound watch) vs `user_guardian_stopping`
(recording child-stop start, distinct while root waits on `/system`), and unifying `apply_directive`'s two all-for-one
branches (preserving sibling scope, per-child history lookup, and short-circuit order). Moving top-level decisions into
`/user`'s own turn is tracked in [#488](https://github.com/fraktor-io/fraktor-rs/issues/488).
[Watch close](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L1756-L1768)
[Stop start & idempotency](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2951-L3004)
[Two all-for-one branches](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L7032-L7126)

##### #335 Design Record

Historical record from #335 design and prototyping (pre-implementation observations, temporary gaps, and test expectations).

Temporary divergences are fixed before further porting (owner decision, 2026-11-28). Upstream: Apache Pekko v2.0.0; fraktor
lines: `main` (`379a2df`, refreshed from `87910e2` after #385 shifted `executor_value.rs` lines by +12/+41). Section numbered
11.13.21 because #336 uses 11.13.20. Rev 2 incorporates independent Opus adversarial review (`review-335-design.md`;
disposition below).

**Upstream behavior**:

1. **`/user` construction and strategy**: `/user` is a full actor child of root guardian (`ActorRefProvider.scala:565-591`,
   `:588` `initChild`, `:580` `Props(classOf[LocalActorRefProvider.Guardian], guardianStrategy)`). `guardianStrategy` (`:534`)
   calls `guardianSupervisorStrategyConfigurator.create()` once (`pekko.actor.guardian-supervisor-strategy`, `ActorSystem.scala:423`,
   default `DefaultSupervisorStrategy` at `reference.conf:123`; built-ins `DefaultSupervisorStrategy` and
   `StoppingSupervisorStrategy`, `actor/FaultHandling.scala:94-104`). `Guardian` handles only `Terminated(_)` (stop self) and
   `StopChild(child)`, with child-preserving `preRestart` (`ActorRefProvider.scala:322-333`)
2. **Top-level actor (`/user` child) failure**: `handleInvokeFailure` sends `Failed` to `/user` (`dungeon/FaultHandling.scala:215-234`);
   `/user` runs `guardianStrategy.handleFailure` (`actor/FaultHandling.scala:365-389`): `Restart`/`Stop` logs 1 `Error`
   (`:404-422`); `Escalate` logs nothing (`:385-387`, `:415`), returns `false`, and `/user` rethrows child's cause (`:314`).
   Counts live in per-child `ChildRestartStats`; all-for-one treats all `/user` children in name order as siblings (`:561-565`)
3. **`/user`'s own failure** (`Kill` `ActorCell.scala:594` or `Escalate` above): `Failed` reaches root guardian, whose
   `rootGuardianStrategy` (`ActorRefProvider.scala:525-529`) logs `guardian failed, shutting down system` (source
   `LocalActorRefProvider`, `Logging.scala:362`, `ActorRefProvider.scala:411-412`), returns `Stop`, logs 2nd `Error` (source
   `<system>/user`, `actor/FaultHandling.scala:381-383`, `:416-418`), and stops `/user`
4. **`PoisonPill` to `/user`**: `self.stop()` (`ActorCell.scala:595`), stopping `/user` with 0 errors (same path as
   `terminate()` `finalTerminate` `guardian.stop()`, `ActorSystem.scala:1143-1148`)
5. **Stopping `/user` terminates the system**: `/user` stops all children (`FaultHandling.scala:180-212`, `postStop`
   deepest-first), runs `finishTerminate` (`:247-276`), notifies `/system` (watching `/user`, `ActorRefProvider.scala:620-627`),
   which runs termination hooks and stops (`:346-352`, `:373-377`), notifying root (`:327`), whose bubble walker calls `stop()`
   (`:483-493`, `:464-468`) and completes `terminationPromise` (`:428-430`) after termination callbacks (`ActorSystem.scala:1031-1033`)
6. **Stopping `/user`**: mailbox is suspended (`FaultHandling.scala:218`, `:203`) → `SuspendedState` (`ActorCell.scala:501-504`),
   stashing incoming top-level `Failed`s (`:515-519`, `:529`, `SystemMessage.scala:274-277`) and dropping them on close (no
   extra `Error`, restart, or 2nd `guardian failed`); 2nd `Kill` etc. drain to dead letters (`Mailbox.scala:354-369`); failed
   top-level actors stop via `Terminate`
7. **`Kill`/`PoisonPill` to root and `/system`**: root failure hits bubble walker → logs `guardian {} failed, shutting down!`
   (`Actor[pekko://<name>/]`, `ActorRefProvider.scala:485-488`, `ActorRef.scala:186-188`) and breaks `causeOfTermination`
   (`:487`), so `whenTerminated` never completes (`:462`, `:483`);
   `/system` failure emits 2 `Error`s (2nd source `/system`), stops root → stops `/user`; `PoisonPill` stops with 0 errors.
   Root and `/system` are not suspended while `/user` stops
8. **Spawning under stopping `/user`**: `IllegalStateException("cannot create children while terminating or terminated")`
   (`dungeon/Children.scala:313-314`)

Upstream output (from code reading):

| Scenario | Events Emitted (Order) | Outcome |
|:---|:---|:---|
| `Kill` to `/user` (`ActorSystemSpec.scala:331-337`) | 1. `Error`, `ActorKilledException("Kill")`, `LocalActorRefProvider`, `guardian failed, shutting down system`; 2. same cause, `pekko://Stop/user`, `Kill` | System terminates (`EventFilter[ActorKilledException]()` default `occurrences = Int.MaxValue`, `TestEventListener.scala:199`) |
| `StoppingSupervisorStrategy`, top-level `a` throws `Exception("hello")` (`:353-374`) | 1 `Error`, `Exception("hello")`, `a` path, `hello` (`occurrences = 1`) | Probe receives `Terminated(a)(existenceConfirmed = true, addressTerminated = false)`; system stays alive |
| Escalating `guardian-supervisor-strategy` (`:74-78`, `:376-392`) | 0 from `/user`; 1. `hello`, `LocalActorRefProvider`, `guardian failed, shutting down system`; 2. `hello`, `pekko://Stop/user`, `hello` | System terminates; `a`'s `postStop` runs |

**`ActorSystemSpec` (20 cases) at design time**:

| Cases (Lines) | Relies on Guardian Failure/Stop? |
|:---|:---|
| `shut down when /user fails` (`:331-337`), `allow configuration of guardian supervisor strategy` (`:353-374`), `shut down when /user escalates` (`:376-392`) | Yes; portable in #335 (T1–T3 below) |
| `return isTerminated status correctly` (`:253-264`) | Relies on termination chain `Terminated(rootGuardian)` (#271 + Stage 6 T6) |
| `reliable deny creation of actors while shutting down` (`:303-329`) | Relies on gradual `terminate()` stopping `/user` (#271 + T6) |
| `run termination callbacks in order` (`:215-235`), `awaitTermination after termination callbacks` (`:237-251`), `throw RejectedExecutionException when shutdown` (`:266-273`), `…or run termination callback when shutting down` (`:275-289`), `close method terminates ActorSystem` (`:339-343`) | No (`registerOnTermination`, `close`; outside #335) |
| `not allow top-level actor creation with custom guardian` (`:394-411`) | No (`guardianProps`; outside #335) |
| `Scala's Using automatically terminates ActorSystem` (`:345-351`) | No; already ported (`carried`) |
| Other 9 cases (name checks ×3, dead letters ×2, waves, find created, no username in `toString`) | No |

In the current ledger, `actor-tests:ActorSystemSpec` remains `status: unported`, `cases.total: 20`, `ported: 1`, `passing: 1`
(`carried` `Using` only; T1–T3 tests sit in `tests_not_counted` `deferred`).
[ActorSystemSpec ledger entry](https://github.com/fraktor-io/fraktor-rs/blob/74ebe2fcdfbeb4aea26ae11e8ef54a4eb09512a4/ledger/nodes.yaml#L1144-L1197)

**Pre-#335 fraktor** (`main` `379a2df`, `executor_value.rs`):

- Guardians are cell-less handles (`:474-482`); top-level names live in `user_children` (`:411`)
- Top-level spawns pass `SupervisorStrategy::default_strategy()` (`:1606`, `:1955`); failures run `inline_decide` (`:3638-3644`)
  with no `guardian-supervisor-strategy` config
- `inline_decide` decider panic (`:3651-3656`) publishes once and sends `Resume { caused_by_failure: true }` without stopping
  the system (shared with function-ref parents)
- Messages to `/user`, root, and `/system` (including `Kill`/`PoisonPill`) are unhandled (`:3433-3437`, `:3532-3539`)
- `WeakActorSystem::spawn_child(&user_guardian, …)` creates `/user`'s `ParentEntry` from the first child's strategy
  (`:1725-1727`, `:1788-1793`) and tracks counts in `ChildRecord` vs `ActorEntry.restart_history` (`:3853-3874`)
- Shutdown uses `stop_all` (`:3282`) without `post_stop` (fixed in #271)

Pre-#335 observations (`87910e2` / `379a2df`):

| Scenario | Events Emitted | Outcome |
|:---|:---|:---|
| `"Kill"` to `actor_selection(/user)` | `Warning` unhandled from deadLetters | `is_terminated() == false`, 0 `post_stop` |
| `"PoisonPill"` to `/user`, `"Kill"` to `/` or `/system` | 1 unhandled `Warning` each | System stays alive |
| `a` panics `"die"` (default strategy) | `Error` `RuntimeException` `hello` on `a` | `a` restarts (`a:post_stop`, `b:post_stop`, `a:after`) |

**Prototype comparison round 1** (`87910e2`, `cargo test -p fraktor-actor -p fraktor-testkit --no-fail-fast`):

| Option | Design | 3 Upstream Cases | Top-Level `post_stop` | Where Shutdown Runs | Full Suite |
|:---|:---|:---|:---|:---|:---|
| 1. Keep handles, schedule `stop_all` immediately | Schedule `stop_all` on guardian failure | All 3 pass | Skipped (`log == []`) | End of `run_task` | 1,716 passed, 0 failed |
| 2. Keep handles, stop top-level children in order then `stop_all` (**adopted**) | Send `Executor::stop` to all top-level actors; schedule `stop_all` when last stops | All 3 pass | Deepest-first (`b:post_stop`, `a:post_stop`) | Same | 1,718 passed, 0 failed (incl. 9 observation tests) |
| 3. Turn `/user` into a cell actor | Make `/user` a real cell parent | Not built (time-boxed) | — | — | Shifts top-level children to #350 Rule 1 (forcing `parent_not_top = true` broke 2 `stage4b_tests`) |

Option 1 drops upstream's normal-stop `post_stop` chain; Option 3 alters #350's owner decision. `stop_all` runs at end of
`run_task` (`:2992-3005`) after clearing `in_run` (`:3003`) so cells are back in mailboxes.

**Prototype comparison round 2** (`379a2df`, Option 2 + 7 decisions below):

| Comparison | Result | Adopted |
|:---|:---|:---|
| Top-level failure arriving while `/user` stops (`t` spawns failing `x` then panics, `/user` decider panics) | Stashing: 3 events (`t`, `guardian failed`, `/user`), `x` stops, system terminates; deciding: 3 extra events | Stashing (upstream item 6) |
| 2nd `Kill` to stopping `/user` (`run_one`) | Dead letters: stays 2 `Error`s, `b`/`a` `post_stop`, terminates | Dead letters (upstream item 6) |
| All-for-one `/user` (`all_for_one(1, Unbounded)`) with `a`, `c`, unnamed `spawn_child` `e` | 1st failure restarts all 3; 2nd stops all 3 | 1 ledger per child (Decision 3) |
| Windowed `/user` strategy without clock | Panics on top-level spawn, not system creation | Check on spawn (Decision 4) |
| `Kill`/`PoisonPill` to `/`, `/system` | `/` `Kill` emits 1 `Error`; `PoisonPill` 0; `/system` `Kill` 2; all run `a:post_stop` and terminate | Adopted |
| `try_actor_of` while stopping (after `run_one` `Kill`) | `Err` `cannot create children while terminating or terminated`, `!is_terminated()` | Adopted |
| Full suite (`--features fraktor-actor/test-support`) | 1,764 passed, 0 failed (2 ignored, incl. 5 observation tests) | — |

**7 decisions made before tests**:

1. **Per-guardian down flags; no 2nd failure events**: route messages to down guardians to `route_undeliverable` (root down
   marks all 3; `/system` marks `/system` + `/user`; `/user` marks `/user` only, so root `Kill` during `/user` stop still
   emits bubble-walker error; `Kill` suppression gap fixed later in #411)
2. **Do not decide top-level failures while `/user` stops**: `inline_decide` returns without publishing/deciding (function-ref
   parents unchanged)
3. **Single restart history per child for all-for-one**: `ChildRecord` if in `/user` `ParentEntry`, else `ActorEntry.restart_history`
4. **Check `require_restart_clock` on top-level spawn** (`try_spawn_user`, `try_spawn_child_from_weak`, `try_spawn_test_actor`),
   matching `set_clock` doc
5. **Construct `EventFilter` systems via public API** (`ActorSystem::with_setup` + `ChannelBoundary` + `EventSinkRegistry` +
   `attach_wait_driver` + `TestKit::new`; `intercept_any` for unbounded upstream filters, `intercept` for `occurrences = 1`)
6. **T6 input (`a`+`b` + `run_one` `Kill`), T5 root text (`guardian Actor[pekko://<name>/] failed, shutting down!`), T10
   order-independence** (name order only affects short-circuit in #333)
7. **Aligned issue numbers with `docs/pekko-differences.md`** (#271, #395–#398) and fixed section cross-reference to step 4

**Fixed shape** (Option 2 + 7 decisions):

| Entry Point | After Fix | Upstream |
|:---|:---|:---|
| Top-level actor failure | Decided by `/user` strategy (default `default_strategy`), ignoring cell's spawn strategy | `ActorRefProvider.scala:580`, `:534` |
| `/user` decider panic (upstream `Escalate`) | Fails `/user`: emits 2 `Error`s (table below) and stops `/user` | `FaultHandling.scala:314`, `ActorRefProvider.scala:525-529` |
| `Kill` (public `Kill` type from #336) to `/user` | Fails `/user` with `ActorKilledException` / `"Kill"` | `ActorCell.scala:594` |
| `PoisonPill` to `/user` | Stops `/user` with 0 events | `ActorCell.scala:595` |
| `Kill` to root | 1 `Error` (`guardian Actor[pekko://<name>/] failed, shutting down!`, source `LocalActorRefProvider`), stops `/user` | `ActorRefProvider.scala:485-488`, `ActorRef.scala:186-188` |
| `Kill` to `/system` | Same 2 `Error`s as `/user` (2nd source `pekko://<name>/system`), stops `/user` | `ActorRefProvider.scala:525-529`, `:327` |
| `PoisonPill` to root or `/system` | Stops `/user` with 0 events | `ActorCell.scala:595`, `ActorRefProvider.scala:327` |
| Other messages to guardians | Unhandled (`Identify` divergence fixed in #397, `ActorCell.scala:597`) | `ActorRefProvider.scala:326-329`, `ActorCell.scala:591-597` |
| Stopping `/user` | Sets stopping flag, sends `Executor::stop` to all top-level actors (or schedules shutdown if empty); idempotent | `FaultHandling.scala:180-212` |
| Messages to down guardian (incl. 2nd `Kill`) | Route to dead letters with 0 failure events (Decision 1) | `Mailbox.scala:354-369`, `ActorCell.scala:501-519`, `FaultHandling.scala:188, 203, 218` |
| Top-level failure while `/user` stops | Skipped (not published/decided); actor stops via `Terminate` (Decision 2) | `ActorCell.scala:501-519`, `SystemMessage.scala:274-277` |
| All-for-one `/user` strategy | Treats top-level actors as siblings using per-child history (Decision 3) | `actor/FaultHandling.scala:561-565` |
| Final top-level actor stops | Schedules shutdown; runs `stop_all` after run returns | Item 5 above |
| Top-level spawn while `/user` stops | Rejected (`InvalidActorNameException::terminating()`, `cannot create children while terminating or terminated`) | `Children.scala:313-314` |
| Function-ref parent decider panic | Unchanged (`Resume { caused_by_failure: true }`, failed-start child untouched) | Fraktor-specific (testkit `childActorOf` sets parent strategy upstream) |

Events emitted on `/user` and `/system` failure (2 `Error`s in order, `ACTOR_LOG_CLASS`, stream + sink):

| # | `cause_name` | `log_source` | `message` | Upstream |
|:---|:---|:---|:---|:---|
| 1 | Failure cause (`ActorKilledException` / `RuntimeException`) | `LocalActorRefProvider` | `guardian failed, shutting down system` | `ActorRefProvider.scala:527` |
| 2 | Same | Failed guardian path (`pekko://<name>/user` or `/system`) | Failure message (`Kill` or panic message) | `actor/FaultHandling.scala:381-383`, `:416-418` |

**Public API** (additive; factory closure so each system gets its own strategy instance, matching `SupervisorStrategyConfigurator`):

```rust
/// Creates the strategy the user guardian applies to the top-level actors.
///
/// Mirrors `pekko.actor.guardian-supervisor-strategy`: Pekko names a
/// `SupervisorStrategyConfigurator` class, whose `create()` gives each
/// system its own strategy when it builds `/user`; the port takes the
/// function itself. A system whose setup holds none uses
/// `SupervisorStrategy::default_strategy()`, as Pekko's default
/// `DefaultSupervisorStrategy` does.
#[derive(Clone)]
pub struct GuardianSupervisorStrategy { create: Arc<dyn Fn() -> SupervisorStrategy + Send + Sync> }

impl GuardianSupervisorStrategy {
  pub fn new<F>(create: F) -> Self where F: Fn() -> SupervisorStrategy + Send + Sync + 'static;
  pub fn create(&self) -> SupervisorStrategy;
}

impl Setup for GuardianSupervisorStrategy {}
```

`ActorSystem::with_setup` calls `create()` once.

**Functions and branches updated** (`main` `4e56e0a` post-#336 `executor_value.rs`):

1. Add `GuardianSupervisorStrategy`; read in `ActorSystem::with_setup` (`actor_system_value.rs:115-140`) without calling
   `require_restart_clock`
2. Add `/user` strategy, 3 guardian down flags, and shutdown-pending flag to `Executor` (`:381-423`, `:473-536`)
3. `inline_decide` (`:3675-3699`): skip if `/user` stopping; set `governing: Some(/user strategy)` when `parent` is `None`;
   route `/user` `DeciderPanicked` to guardian failure
4. `decision_inputs` (`:3717-3725`) and `apply_directive` (`:3808-3882`): use `/user` strategy when `table_parent` is
   `user_guardian`; handle all-for-one over top-level set with per-child history
5. `deliver` (`:3566-3573`) and `deliver_selection` (`:3461-3474`): route to `route_undeliverable` if target guardian down;
   handle `message.is::<Kill>()` and `POISON_PILL`
6. Add guardian-failure helper (idempotent; emits 1 or 2 `Error`s, sets flags, calls `/user` stop)
7. Add `/user`-stop helper (idempotent; collects deduplicated name-sorted union of `user_children` and
   `children_of(&user_guardian)` — shared by steps 4, 7, 8 — and sends `Executor::stop` to all, or schedules shutdown if empty)
8. End of `finish_terminate` (`:2335-2379`): schedule shutdown if `/user` stopping and top-level set empty
9. End of `run_task` (`:3011-3024`, after clearing `in_run`) and start of `lend` (`:3380-3391`): run `stop_all` if scheduled
10. Reject spawns and check `require_restart_clock` in `try_spawn_user`, `try_spawn_child_from_weak`, and `try_spawn_test_actor`
11. Unchanged: top-level `spawn_at` strategy, `choose_decision`, `ActorSystem::terminate` (#271), function-ref `Resume`,
    no pre-suspend on `/user` `Kill`, `dead_letters_shared.rs` `Kill` suppression (#411)

**Gaps remaining at #335 time**:

- `/system` teardown without `post_stop` or hooks → **#271**
- `Escalate` message using decider panic text instead of child cause → **#398**
- Extra `Error` published before `Escalate` → **#395**
- `/user` child termination hook → **#396**
- `whenTerminated` and failed root `TerminationFuture` → **#271**, **#408**
- Root/`/system` branch stop order → **#271**, **#409**
- Creation error type `IllegalStateException` → **#410**
- Default decider `DeathPactException` → **PR #581** (#219)

**Adversarial review disposition (`review-335-design.md`)**:

| Item | Decision | Reason & Updates |
|:---|:---|:---|
| 1-1 5 items already in differences table | Adopt | Rewrote with #271, #395–#398 (Decision 7) |
| 1-2 Wrong step number ("3 all-for-one") | Adopt | Fixed to 4 (Decision 7) |
| 1-2 Split all-for-one ledgers | Adopt | 1 per child (Decision 3) |
| 1-2 Duplicate failure events | Adopt | Per-guardian down flags (Decisions 1–2, T14) |
| 1-2 `PoisonPill` to root/`/system` events | Adopt | 0 events (T5) |
| 1-3 Top-level decisions while stopping in `.qnt` | Adopt | Added stashing in `rootDecide` + `DecideUnderADownGuardian` |
| 1-3 `World` comment field name | Adopt | Described as stopping flag |
| 1-4 `reference.conf:120-123` | Adopt | Fixed to `:123` |
| 1-5 `main` line numbers | Adopt | Refreshed to `379a2df` |
| 2-2 `whenTerminated` & branch stop order | Partial | Recorded as gaps (#271, #408, #409) |
| 2-3 Failures arriving while `/user` stops | Adopt | Decision 2 |
| 2-4 Pre-suspending children on `/user` `Kill` | Reject | No observable difference (`Terminate` is a system message) |
| 2-5 All-for-one porting | Adopt | Decision 3, T10 |
| 3 API factory closure | Adopt | `GuardianSupervisorStrategy` closure |
| 3 API `guardianStrategy` override | Reject | No provider type in fraktor |
| 3 API `DeathPactException` | Record | #219 |
| 3 Windowed strategy clock check | Adopt | Decision 4 |
| 3 Testkit entry point | Adopt | Decision 5 (no new testkit API) |
| 4 Quint backing | Verified | Recounted below |
| 5 T1 stronger than upstream | Adopt | Split T1 (`intercept_any`) and T1b (event assertion) |
| 5 T2/T3 system setup | Adopt | Decision 5 |
| 5 T3 count & `cause.getMessage` | Adopt | `intercept_any` (#382 tracks cause-message matching) |
| 5 T5 root message & `PoisonPill` | Adopt | Decision 6 |
| 5 T6 input | Adopt | Decision 6 |
| 5 T7 windowed form | Adopt | Decision 4, T7b |
| 5 T10 | Adopt | Decision 6 + unnamed `e` |
| 5 Missing scenarios | Adopt | Added T11–T14 |
| 6 8 unlisted gaps | Reported | 1/2/6/8 fixed in rev 2; 3/4/5 recorded; 7 is #219 |

**Handoff to test author (Sonnet)**:

| # | Input | Expectation | Prototype | Pre-#335 `main` | Turns Green |
|:---|:---|:---|:---|:---|:---|
| T1 | `ActorSystemSpec.scala:331-337`: system `Stop`, `EventFilter::typed("ActorKilledException").intercept_any` sending `Kill` to `/user` selection | `is_terminated()` true | True | False (unhandled warning) | #335 |
| T1b (design check) | Same with event sink | 2 `Error`s in order (`LocalActorRefProvider` / `guardian failed, shutting down system`, then `pekko://Stop/user` / `Kill`) | Match | False | #335 |
| T2 | `:353-374`: `stopping_strategy`, `a` panics `"hello"` on `"die"`, probe watches `a`, `intercept` (count 1) | Probe gets 1 `Terminated(a)` (`existence_confirmed = true`, `address_terminated = false`), system alive | Match | Missing type (default restarts) | #335 |
| T3 | `:376-392`: escalating `/user` decider panicking `"hello"`, `a` panics `"hello"`, `intercept_any` | `is_terminated()` true, `a` `post_stop` == 1 | Match (`b`, `a` `post_stop`; 3 events due to #395/#398/#382) | False | #335 (do not assert exact 2 events until #395/#398/#382) |
| T4 | `PoisonPill` to `/user`, `a` with child `b` | `is_terminated()` true, `b`/`a` `post_stop`, 0 `Error`s | Match | False | #335 |
| T5 | Separate systems: `Kill`/`PoisonPill` to `/` and `/system` | All terminate with `a:post_stop`; `/` `Kill` 1 `Error` (`guardian Actor[pekko://Stop/] failed, shutting down!`); `/system` `Kill` 2 `Error`s; `PoisonPill` 0 | Match | False | #335 |
| T6 | `a`+`b`, `run_one()` `Kill` to `/user`, check `!is_terminated()`, `try_actor_of` | `Err` `cannot create children while terminating or terminated`, then terminates on `run_until_idle` | Match | `Ok` | #335 |
| T7 | `one_for_one(1)` `/user` strategy, 2 failures | 1st restarts, 2nd stops | Verified | Missing config | #335 |
| T7b | Windowed `/user` strategy (i) without `set_clock`, (ii) with `set_clock` | (i) `try_actor_of` panics `a finite restart window needs a monotonic clock` (not system creation); (ii) succeeds | (i) Match | Missing config | #335 |
| T8 | `spawn_child(&user_guardian, …, stopping_strategy())` vs escalating `/user` | Former stops `x` only (Rule 3(d)); latter terminates system | Match | Latter resumes | #335 |
| T9 (guard) | Decider panic of a parent without a mailbox (the `/system` guardian; a function ref before #2508) | `Resume { caused_by_failure: true }` (`a_child_of_the_system_guardian_whose_decider_panics_is_resumed`) | Passes | Passes | Stays green |
| T10 | `all_for_one(1, Unbounded)` `/user` with `a`, `c`, unnamed `spawn_child` `e`; `a` fails then `e` fails | 1st restarts all 3; 2nd stops all 3, system stays alive | Match | Missing config (`:3778` panics) | #335 |
| T11 | T6 setup + 2nd `Kill` or `PoisonPill` to `/user` | Stays 2 `Error`s, terminates after `b`/`a` `post_stop`; 2nd `PoisonPill` emits `SuppressedDeadLetter` addressed to dead letters (`Actor.scala:47`, `ActorRef.scala:694-695`); do not assert `Kill` dead-letter class until #411 | 2 `Error`s, terminates | False | #335 |
| T12 | Escalating `/user`: `t` spawns failing `x` via `try_spawn_test_actor` then panics | 0 `ActorInitializationException`, 1 `guardian failed`, `x` stops, system terminates | Match | — | #335 |
| T14 | `a`+`b`: (i) 2× `Kill` to `/`, (ii) 2× `Kill` to `/system`, (iii) `Kill` to `/user` then `/` | (i) 1 `Error`; (ii) 2 `Error`s; (iii) 2 `/user` + 1 root `Error`; all terminate | Unrun (from upstream) | False | #335 |
| T13 | Only unnamed `spawn_child(&user_guardian)` `e`, `Kill` to `/user` | `e` `post_stop`, system terminates | Unrun | False | #335 |

Notes: `a_top_level_actor_is_decided_by_the_guardian_not_by_its_own_strategy` passes unchanged (point doc to T2); T1–T3 count
toward `ActorSystemSpec` `cases.ported` (node stays `unported` while temporary divergences remain); post-#336 (`4e56e0a`)
use `Kill` type (`PoisonPill` still `&str` then) and `ActorSystem::new`/`with_setup` (default `UnwindCatcher`); T11 checks
`SuppressedDeadLetter` recipient is dead letters (`Mailboxes.scala:69-71`, `ActorRef.scala:681, 694-695, 711`).

**Handoff to muse**: steps 1–11 above (notes which items were exercised in prototype vs derived from upstream).

**Quint** (`actor_termination.qnt`, updated in place):

- Added `fnRoot` and `guardianDown` to `World`, `stopGuardian` on guardian `DEscalate`, `rootDecide` skip when `guardianDown`
  (rev 2), ghost `guardianDowns`/`decidedUnderADownGuardian`, invariants `aDownGuardianLeavesNoActor`, `guardianGoesDownOnce`,
  `noDecisionUnderADownGuardian`, and narrowed `underAnAbandonedStart` to `fnRoot` only
- Added `killGuardian` (enabled after exhausting send/stop/fail budgets) and `rootIsAFunctionRef`; `init` splits `fnRoot` 50/50
- Added negative controls `GuardianIgnoresFailure`, `GuardianKeepsSpawning`, `DecideUnderADownGuardian`, and 8 `run`s (54
  total before merging #336, 58 after):

| `run` | What It Verifies |
|:---|:---|
| `aKilledGuardianStopsEveryActorTest` | `Kill` stops `c1` then `p` (1 `post_stop` each) and frees names |
| `aFailingGuardianDeciderStopsTheGuardianTest` | Guardian decider panic on `p` `receive` failure stops `p` |
| `aFailingGuardianDeciderOnAFailedStartStopsItTest` | Guardian decider panic on `p` start failure stops `p` and suspended `c1` |
| `aFailureUnderADownGuardianIsNotDecidedTest` | Start failure under down guardian is not decided (`guardianDowns == 1`); `Terminate` closes `p` |
| `noTopLevelActorStartsUnderADownGuardianTest` | Spawning `p` under down guardian fails (`.fail()`) |
| `guardianIgnoresFailureLeavesTheTopLevelActorTest` | `GuardianIgnoresFailure` leaves `p` `Alive` (`aDownGuardianLeavesNoActor`) |
| `guardianKeepsSpawningStartsATopLevelActorTest` | `GuardianKeepsSpawning` spawns `Alive` `p` (`aDownGuardianLeavesNoActor`) |
| `decideUnderADownGuardianGoesDownTwiceTest` | `DecideUnderADownGuardian` fails guardian twice (`guardianGoesDownOnce`, `noDecisionUnderADownGuardian`) |

(a) Broken variants (2026-11-29, `quint 0.32.0`, seed `0x1`):

| Check | Result |
|:---|:---|
| `controls` | All 31 rows as expected (all 3 #335 negative controls fail on `Fixed`) |
| Positive `run`s on faulty modes | All 4 rev-1 runs fail on `GuardianIgnoresFailure`, `noTopLevelActorStartsUnderADownGuardianTest` fails on `GuardianKeepsSpawning`, `aFailureUnderADownGuardianIsNotDecidedTest` fails on `DecideUnderADownGuardian` |
| `modes --repeat 3 --seed 0x1` (20/10k, 28 modes) | 23 hit 3/3 (incl. `GuardianIgnoresFailure` and `GuardianKeepsSpawning`); 5 hit 0/3 (`DropRecreateWhileWaiting`, `NoChildCheck`, `ResumeWithoutCause`, `SuspendThePerpetrator` — 2/3 when `fnRoot = true` at 40/50k — and `DecideUnderADownGuardian`) |
| `mutants --seed 0x1` | All 11 as expected |
| `bash scripts/quint-check-specs.sh` | Exit 0 (54 passing, 0 violations, mean length 20.99) |

(b) Witnesses (`witnesses --seed 0x1`, 20/10k): `action_killGuardian` 1,360 (13.60%),
`receive_failGuardianDeciderFailsGoesDown` 64, `receive_failFunctionRefDeciderFailsResumes` 83,
`deep_guardianDownWithAnOpenActor` 2,296, `deep_guardianDownUnderAFailedStart` 2,247, `deep_functionRefRoot` 5,075,
`resumeWithCause` 112 (was 238), `resumeWithoutCause` 25 (was 42).

(c) Production mapping:

| Model | Production (After Fix) |
|:---|:---|
| `guardianDown` | `/user` stopping flag on `Executor` (root/`/system` flags outside model) |
| `stopGuardian` | `/user`-stop helper sending `Executor::stop` to top-level set |
| `rootDecide` `DEscalate` (guardian) | `inline_decide` `/user` `DeciderPanicked` + guardian-failure helper |
| `rootDecide` `guardianDown` guard | Top of `inline_decide` skip (Decision 2) |
| `rootDecide` `DEscalate` (`fnRoot`) | `inline_decide` function-ref branch (`:3651-3656`) |
| `rootDecide` `DRestart`/`DStop` | `/user` strategy decision |
| `killGuardian` | `deliver`/`deliver_selection` guardian `Kill`/`PoisonPill` (`not(guardianDown)` models dead-letter routing) |
| `spawn` `guardianDown` guard | Spawn rejection (step 10) |
| `aDownGuardianLeavesNoActor` | Basis for scheduling shutdown on final top-level stop |
| `guardianGoesDownOnce`, `noDecisionUnderADownGuardian` | Idempotent stop + skip while stopping |
| `GuardianIgnoresFailure`, `GuardianKeepsSpawning`, `DecideUnderADownGuardian` | Guard against pre-#335 behavior and implementation omissions |

(d) Scope and unmodeled aspects:

- `killGuardian` scheduling options tested (20/10k, seed `0x1`):

  | When `killGuardian` Enabled | Mean Length | Traces with `killGuardian` | Restart Branches (`sys_recreateWaits`, `sys_recreatePostRestartFails`, `deep_waitsInCreation`) |
  |:---|:---|:---|:---|
  | Anytime (`rootChildren` non-empty) | 9.16 (`main`: 21.00) | — | Not measured |
  | Filtered `nondet` tuple | 20.80 | 38.50% | 99, 42, 758 |
  | After send/stop/fail budgets exhausted (**adopted**) | 20.96 | 13.60% | 149, 90, 1,027 |
  | (`main`) | 21.00 | — | 145, 81, 1,084 |

  Overlaps active restarts/stops while preserving exploration depth; pre-budget `Kill` and mid-stop failures are pinned by
  scripted `run`s.
- Confirmed `underAnAbandonedStart` is needed only when `fnRoot = true` (removing it violates `settledMeansResumed` at
  20/10k seed `0x2`, passes when `fnRoot = false`).
- Unmodeled: event contents, per-guardian flags, `stop_all` `/system` teardown, entry-point distinctions (`Kill`/`PoisonPill`/
  root/`/system`), `/user` all-for-one (verified by T1–T13). Sampling, not proof.
- **Merged with #336** (`4fe9f31`, 58 `run`s: 26 positive, 31 negative, 1 boundary): `quint-check-specs.sh` exit 0 (mean
  20.98), `controls` 33/33, `mutants` 11/11, `modes` 25/30 hit 3/3, `witnesses` restart counts match prior sums (114+35=149,
  59+31=90).

**Boundaries with #336, #301, #311**:

- **#336** (11.13.20): `ChannelBoundary` default `UnwindCatcher` catches top-level and `/user` decider panics; `/user` `Kill`
  uses `Kill` type; `/user` has no `pre_restart`
- **#301**: `PostRestartException` routes to `/user` strategy (default `Stop`, `actor/FaultHandling.scala:219`) and skips if
  `/user` stopping
- **#311**: `/user` `Terminate` carries no sender; all-for-one `/user` siblings follow #311 automatically
#### 11.13.22 #311: Aligning Hook `sender()` Without `currentMessage` with Upstream (2026-11-29)

Design for [Issue #311](https://github.com/fraktor-io/fraktor-rs/issues/311). Temporary divergences are fixed before further
porting (owner decision, 2026-11-28). Fraktor lines refer to `main` `4e56e0a` (PR #407 for #336 merged; identical code/lines
to `69c5f16`), upstream to Apache Pekko v2.0.0. Rewritten 2026-11-29 incorporating independent Opus adversarial review
(`review-311-design.md`), operational decisions, and round-2 prototype.

**Operational decisions (2026-11-29)**:

1. Include 2 related sites beyond the title's sibling `pre_restart`: start-failure write (P2) and `post_stop` between first
   and second half (P5)
2. Update the 4 existing tests (`supervision_all_for_one_regression.rs:195, 295, 323, 355`) to upstream expectations
3. Align `pre_start` and `post_restart` with `currentMessage` (`deadLetters`)
4. Align child termination hook (`executor_value.rs:2453`) with `currentMessage` instead of passing parent self

**Upstream behavior**: Hook `sender()` and `preRestart` `message` both come from `currentMessage`:

- `sender()` (`ActorCell.scala:615-618`): `system.deadLetters` if `currentMessage` or envelope sender is `null`, else
  envelope sender
- `message` (`dungeon/FaultHandling.scala:101, 104`): `Some(currentMessage.message)` or `None`
- Only 2 sites set `currentMessage`: top of `invoke` (`ActorCell.scala:572`, `:607`) and top of `handleFailure`
  (`dungeon/FaultHandling.scala:306`, `Envelope(f, f.child, system)` before table lookup `:307`); `Timers.scala:60` and
  `DeathWatch.scala:88` swap only `message` inside `invoke`
- Only 2 sites clear it to `null`: `invoke` success (`ActorCell.scala:578`) and `clearActorFields` (`:738`), called at
  4 places: `faultRecreate` `finally` (`:110`), `finishRecreate` failure (`:300`), `finishTerminate` (`:273`), and start
  failure `failActor` (`ActorCell.scala:662-666`, when `_actor ne null`; constructor failure already has `null`)
- Other system messages (`ActorCell.scala:490-555`) do not touch `currentMessage`; `Recreate` carries no sender
  (`Dispatch.scala:161-162`)
- All-for-one siblings (`AllForOneStrategy.processFailure`, `actor/FaultHandling.scala:554-567`) and survivors
  (`dungeon/FaultHandling.scala:293-294`) see whatever remains in their own `currentMessage`
- Child termination hook passes `this` (`dungeon/FaultHandling.scala:327-340`, `:335`), reading parent's `currentMessage`
- Cancelled `Terminated` after `unwatch` still passes through `invoke` (`:572`), is ignored by `receivedTerminated`
  (`DeathWatch.scala:68-94`), and clears `currentMessage` at `:578`
- Stashing (`SystemMessage.scala:231, 236, 241, 247, 274-277`) matches fraktor `should_stash` (`executor_value.rs:2173-2185`)

Per-scenario upstream values:

| Scenario | Upstream `currentMessage` | `sender()` | `preRestart` `message` | Upstream Lines |
|:---|:---|:---|:---|:---|
| Perpetrator `preRestart` (`receive` failure) | Failed envelope | Envelope sender | `Some(msg)` | `ActorCell.scala:572`, `FaultHandling.scala:101, 104` |
| Perpetrator `preRestart` (`Kill`) | `Kill` envelope | `Kill` sender | `Some(Kill)` | `ActorCell.scala:572, 594` |
| Parent `preRestart` after `Failed` (escalation; 11.13.20 item 8) | `Envelope(Failed, child)` | Child | `Some(Failed)` | `FaultHandling.scala:306` |
| **Involved sibling / survivor `preRestart`** (never received or last receive succeeded) | `null` | **`deadLetters`** | **`None`** | `ActorCell.scala:578`, `actor/FaultHandling.scala:563`, `FaultHandling.scala:293-294` |
| Sibling restarted after own failure, then involved again before receiving | `null` (cleared at `:110`) | `deadLetters` | `None` | `FaultHandling.scala:110` |
| Sibling that decided its own child's `Failed` and received nothing since | `Envelope(Failed, grandchild)` | Grandchild | `Some(Failed)` | `FaultHandling.scala:306` |
| Sibling that also failed and awaits parent decision | Own failed envelope | Own failed sender | `Some(msg)` | `ActorCell.scala:572` |
| Start-retried child involved before receiving | `null` | `deadLetters` | `None` | `ActorCell.scala:662-666`, `FaultHandling.scala:171-178` |
| Start-failed perpetrator | — | `preRestart` does not run (`faultCreate`) | — | `FaultHandling.scala:93-96` |
| `preStart` (initial, including spawned inside parent `receive`) | `null` (`Create` is child's first system message) | `deadLetters` | — | `ActorCell.scala:661-676, 490-555` |
| `preStart` (start retry) | `null` | `deadLetters` | — | `FaultHandling.scala:171-178` |
| `postRestart` (incl. default calling `preStart`) | `null` (after `:110`; `Failed` stashed during wait) | `deadLetters` | — | `FaultHandling.scala:110, 288`, `Actor.scala:645-647` |
| `postStop` (normal stop) | `null` | `deadLetters` | — | `ActorCell.scala:578`, `FaultHandling.scala:254` |
| `postStop` (failed perpetrator decided `Stop`) | Failed envelope | Failed sender | — | `FaultHandling.scala:254` |
| `postStop` (parent stopped after deciding child `Failed` without receiving) | `Envelope(Failed, child)` | Child | — | `FaultHandling.scala:306, 254` |
| `postStop` (inside default `preRestart`) | Same as `preRestart` | Same as `preRestart` | — | `Actor.scala:627-633` |
| `postStop` (old instance stopped while waiting on children after first half) | `null` (`:110`) | `deadLetters` | — | `FaultHandling.scala:110, 254` |
| `postStop` (start-retried child stopped before receiving) | `null` | `deadLetters` | — | `ActorCell.scala:662-666`, `FaultHandling.scala:254` |
| `postStop` (stopped after cancelled `Terminated`) | `null` (`:578`) | `deadLetters` | — | `DeathWatch.scala:68-94`, `ActorCell.scala:572, 578` |
| Child termination hook | Parent's | Parent's `currentMessage` (child right after `Stop` decision, `deadLetters` after successful receive) | — | `FaultHandling.scala:306, 335` |

The rule is "whatever remains in `currentMessage`," not "always `deadLetters` for siblings" (see rows 6–7). Checked 21
`preRestart` overrides across upstream `actor-tests`/`testkit` (none assert sibling `sender()`/`message` or
`preStart`/`postRestart`/hook `sender()`); `supervision_all_for_one_regression.rs` is a non-ported fraktor regression test.

**Current fraktor** (`main` `4e56e0a`, `ActorCell` fields `failed_sender` and `failed_message_type` at `actor_cell.rs:49-50`):

| Site | Lines (`executor_value.rs`) | `failed_sender` | `failed_message_type` | Upstream |
|:---|:---|:---|:---|:---|
| Top of `invoke` | `:3068-3069` | `None` | `None` | `ActorCell.scala:572` (`null` on success `:578`) |
| **Early `return` on cancelled `Terminated`** | **`:3055-3064`** (before `:3068`) | **Untouched** | **Untouched** | Passes `invoke`, `null` at `:578` |
| `Kill` | `:3109-3110` | `Kill` sender | `Kill` | `ActorCell.scala:572, 594` |
| `receive` failure | `:3144-3145` | Failed message sender | Payload type (`:3136`) | Stays set (`:572`) |
| Top of `handle_failed` | `:3640-3641` | Child | `Failure` | `FaultHandling.scala:306` |
| **Start failure** (`create_now`) | **`:2244`** | **Self** | **Unset** | `ActorCell.scala:662-666` (`null`) |
| **Top of second half** (`finish_recreate`) | **`:4134-4135`** | `None` | `None` | **End of first half** (`FaultHandling.scala:110`) |

Context sender passed to hooks:

| Hook | Lines | Passed Value | Upstream |
|:---|:---|:---|:---|
| `pre_restart` (`fault_recreate`) | `:4066` | Stored, else **self** | Stored, else `deadLetters` |
| `post_stop` (`run_post_stop`) | `:2339`, `:2483-2485` | Stored, else `deadLetters` | Same |
| `pre_start` (`create_now`) | `:2227` | **Always self** | `deadLetters` |
| `post_restart` (`finish_recreate`, incl. default `pre_start`) | `:4141` | **Always self** | `deadLetters` |
| Child termination hook (`run_child_terminated_hook`) | `:2453` | **Always parent self** | Parent's stored, else `deadLetters` |
| `receive` | `actor_cell.rs:175` | Envelope sender | Same |

Non-test `ActorContext::new(` calls total 7, of which 3 pass self (`:2227`, `:4141`, `:2453`).

Measurements on `69c5f16` / `4e56e0a` (throwaway worktree):

| # | Scenario | Current | Upstream |
|:---|:---|:---|:---|
| P1 | `all_for_one(3)` `a`, `b`; `b` replies to normal msg, `a` fails `receive` | `a` = sender, `b` = **`b` self** | `a` = sender, `b` = DL |
| P2 | `all_for_one(5)` `y`, `x`; `x` fails 1st start and retries; `y` fails before `x` receives | `x` `pre_restart` = **`x` self** (`:2244`) | DL |
| P3 (control) | `b` in P1 spawns `g`, `g` fails, `b` restarts `g`, then `a` fails before `b` receives | `b` = `g` | `g` |
| P4 | `one_for_one(3)` `p` (child-preserving `pre_restart`) and `c` (replied to normal msg); `p` fails | `c` = **`c` self** | DL |
| P5 | `one_for_one(3)` `c` whose `pre_restart` records `sender()`, stops child, stops self | `pre_restart` = sender, `post_stop` = **sender** | `pre_restart` = sender, `post_stop` = DL (no `post_restart`) |
| S1 | `all_for_one(5)` (Restart init, Stop rest): `x` fails 1st start & retries, `y` fails → all stop | `x` `pre_start` ×2 & `post_stop` = **`x` self**, `y` `pre_start` ×2 = **`y` self**, `y` `post_stop` = sender | `x` `preStart` ×2 & `postStop` and `y` `preStart` ×2 = DL; `y` `postStop` = sender |
| S4 | `all_for_one(5)` `a`, `b` (custom `post_restart`); `b` fails & restarts, then `a` fails; `b`'s 2nd `pre_restart` panics | `b` `pre_restart` = sender, **`b` self**; `post_restart` ×2 = **`b` self**; `PreRestartException` ends `None)` | `b` `preRestart` = sender, DL; `postRestart` ×2 = DL; ends `None)` |
| PS | `one_for_one(3)` parent spawns `c` via ask `Props`; `c` fails, default `post_restart` calls `pre_start` | Both = **`c` self** | Both = DL |
| H (incl. A2) | `Stop` parent P spawns & watches C; child-terminated hook records `sender()` and unwatches C; C fails, then stop P | Hook = **P self**, P `post_stop` = **C** (early return `:3055-3064`) | Hook = C (`:306`), P `postStop` = DL (`:578`) |
| H2 | Parent with child-terminated hook spawns child; `system.stop` child | Hook = **P self** | DL |
| G1 | `b` in P3 answers 1 normal msg after deciding `g`, then `a` fails | `b` = **`b` self** (fallback `:4066`) | DL |

**Fixed shape**:

1. **Unify into one `FailedMessage` record**: replace the 2 `ActorCell` fields with `failed_message: Option<FailedMessage>`
   (`pub(crate) struct FailedMessage { sender: ActorRef, message_type: &'static str }` in `kernel/executor/failed_message.rs`),
   making partial writes impossible
2. **Keep the 3 write sites**: `Kill` (`:3109-3110`), `receive` failure (`:3144-3145`), `handle_failed` head (`:3640-3641`)
3. **Stop writing on start failure** (delete `:2244`; Decision 1)
4. **Clear at top of `invoke` (before early return `:3055-3064`) and end of first half** (after `PreRestartException` `:4093`,
   before `restore_stack` `:4096`; delete second-half clear `:4134-4135`)
5. **`pre_restart` fallback → `self.dead_letters()`** (`:4066`)
6. **`pre_start` (`:2227`) and `post_restart` (`:4141`) → `self.dead_letters()`** (Decision 3)
7. **Child termination hook (`:2453`) → `cell.failed_sender().unwrap_or_else(|| self.dead_letters())`** (Decision 4)

Prototype V5 matched upstream on all 11 scenarios.

**Public API**: unchanged (`FailedMessage` is `pub(crate)`). Behavioral release-note text for PR body:

```text
Behavioral changes (aligned with upstream Apache Pekko v2.0.0 `currentMessage`, `ActorCell.scala:615-618`):
- Involved all-for-one siblings and surviving children restarted after parent restart now see dead letters instead of self as `sender()` in `pre_restart` (and `post_stop` called by default `pre_restart`). Siblings that decided a child failure or failed themselves retain that sender per upstream.
- `pre_start` (initial and retry) and `post_restart` (including `pre_start` called by default `post_restart`) now see dead letters instead of self as `sender()` (`ActorCell.scala:661-676`, `dungeon/FaultHandling.scala:110, 288`).
- Child termination hooks (`SupervisorStrategy::with_child_terminated`) now see the sender of the parent's last handled message (the child right after a failure decision, else dead letters) instead of parent self (`dungeon/FaultHandling.scala:335`).
- Start-retried children involved in a restart or stopped before receiving a normal message now see dead letters in `pre_restart` and `post_stop` (`ActorCell.scala:662-666`).
- Actors stopped while waiting on children after restart first half now see dead letters in `post_stop` (`dungeon/FaultHandling.scala:110`).
- Actors stopped after receiving only a cancelled `Terminated` following a child failure decision now see dead letters in `post_stop` (`dungeon/DeathWatch.scala:82-94`, `ActorCell.scala:578`).
```

**Prototypes compared** (`cargo test --workspace --all-features --no-fail-fast`):

| Variant | Contents | P1 | P2 | P3 | P4 | P5 | S1, S4, PS, H, H2 | Full Suite |
|:---|:---|:---|:---|:---|:---|:---|:---|:---|
| Current | — | Self | Self | `g` | Self | Sender | All red | — |
| V1 | `:4066` fallback only | DL | **Self** | `g` | DL | Sender | Not run | Not run |
| V2 | V1 + delete `:2244` | DL | DL | `g` | DL | Sender | Not run | Not run (same as V3) |
| V3 | V2 + unify `FailedMessage` | DL | DL | `g` | DL | **Sender** | Not run | 1,767 passed across 153 binaries, 4 existing failed |
| V4 | V3 + move clear to end of first half | DL | DL | `g` | DL | DL | Not run | 1,768 passed across 153 binaries, same 4 failed |
| **V5 (adopted)** | V4 + `:2227`/`:4141` DL, `:2453` stored, move `invoke` clear before early return | DL | DL | `g` | DL | DL | All match upstream | 1,773 passed across 154 binaries (incl. 10 proto tests; G1 run separately), same 4 failed; `--no-default-features` and `tools/syn-check` clean |

Mutation verification on V5:

| Mutation | Failed Prototype Tests |
|:---|:---|
| M1: remove `invoke` top clear | G1, H |
| M2: remove end-of-first-half clear | P5, S4 |
| M3: move `invoke` clear back after early return | Already proven by H red on `main` (no restart involved) |

**Quint**: not modified (`actor_termination.qnt` does not model `sender()` or `currentMessage`, and hook execution order is
unchanged); record lifetime is enforced by `FailedMessage` and verified by R1–R17 + mutations.

**Boundaries with #336, #301, #335, #396, #400, #402, #405, #413**:

- **#336** (merged `4e56e0a`): unifies `failed_message_type` into `FailedMessage` and updates clear sites; `PreRestartException`
  text unaffected
- **#301**: record is already `None` before second half, matching upstream `:300`
- **#335 / #396**: `/user` `Terminate` carries no sender; #396 hook follows step 7
- **#400**: cancelled `Terminated` from default `pre_restart` unwatch cleared by step 4
- **#402**: `pre_restart` message argument shares `FailedMessage` lifetime
- **#405**: no interference; **#413**: item 1 absorbed into #311 (R10/R11/R8), items 2–3 stay in #413

**Adversarial review disposition (`review-311-design.md`)**:

| Item | Decision | Placement or Reason |
|:---|:---|:---|
| A1 `:2244` leaks to `post_stop` (S1) | Adopt | Fixed shape 3, R9, PR body |
| A2 Early return on cancelled `Terminated` | Adopt | Verified upstream & H; Fixed shape 4, R16, PR body |
| A3 R2 `:248` comment | Adopt | R2b (`FaultHandling.scala:254`), R2 `:101,104` |
| A4 `failActor` `_actor ne null` guard | Adopt | Added to "Upstream behavior" |
| A5 Scope of upstream tests read | Adopt | Listed all 21 sites |
| B1 #407 merged | Adopt | Intro & #336 boundary |
| B2 11.13.20 line numbers | Adopt | Added `4e56e0a` addendum to 11.13.20 |
| B3 7 stale passages pre-decisions | Adopt | Updated to Decisions 1–4 |
| B4 Differences table #311 row | Adopt | Updated closing row below |
| 2 Scenario table | Adopt | Added under "Upstream behavior" |
| 3 4 existing tests | Adopt | R1–R4 (Decision 2) |
| E1 #413 item 1 | Adopt | Folded into #311 (R10, R11) |
| E2 #413 item 2 & hook | Adopt | Fixed shape 7; #413 item 2 in boundary |
| E3 #301 | Adopt | #301 boundary |
| E4 #335, #396 | Adopt | #335/#396 boundary |
| E5 #400 | Adopt | #400 boundary |
| E6 #402 | Adopt | #402 boundary |
| E7 #405 | Adopt | #405 boundary |
| E8 rustdoc | Adopt | Implementation item 9 |
| E9 Stale design passages | Adopt | Same as B3 |
| T1 `pre_start`/`post_restart` tests | Adopt | R12–R15 |
| T2 `:2244` → `post_stop` | Adopt | R9 |
| T3 R2 comments | Adopt | R2, R2b |
| T4 Guard first-half clear on `pre_restart` side | Adopt | R10 + R8 |
| T5 Child termination hook | Adopt | R16, R17 |
| T6 Cancelled `Terminated` | Adopt | R16 |
| N1 Hook `sender()` | Adopt | Fixed shape 7 |
| N2 Cancelled `Terminated` clear | Adopt | Fixed shape 4 |
| N3 Start-retried `post_stop` | Adopt | Fixed shape 3 |
| N4 `pre_start`/`post_restart` | Adopt | Fixed shape 6 |
| Unchecked edge: timer-sent `Kill` `message` | Reject (out of scope) | Reported (`Timers.scala:56`, `executor_value.rs:1182-1185, 1358-1361`) |

No other unlisted divergences found. Closing row for `docs/pekko-differences.md`:

```text
| Temporary (restore upstream) | Hook `sender()` without `currentMessage` (restarted siblings' `pre_restart`, etc.) | `ActorCell.scala:572, 578, 615-618, 661-676, 662-666`, `dungeon/FaultHandling.scala:101, 104, 110, 254, 288, 306, 335`, `dungeon/DeathWatch.scala:82-94` | Fixed. Hooks read a single `currentMessage`-equivalent record (sender + type) and fall back to dead letters when absent (involved siblings/survivors `pre_restart`, `pre_start`, `post_restart`, child termination hooks, and `post_stop` after start retry or mid-restart wait). Never written on start failure; cleared at top of `invoke` (including cancelled `Terminated`) and end of restart first half (design 11.13.22) | #311 | #311 PR | closed |
```

**Handoff to test author (Sonnet)**: place in `crates/actor/bundle/tests/supervision_all_for_one_regression.rs`, deriving
dead letters path from `spec.system().dead_letters().path().to_string()` and indexing by actor path + hook (not cross-sibling
order due to #333):

| # | Input | Expectation (Upstream) | Current (`4e56e0a`) |
|:---|:---|:---|:---|
| R1 | Existing `all_siblings_restart_and_only_the_failed_child_inherits_the_message_sender` | `:195` → `(sibling, DL)`; perpetrator `:196` stays sender | Red |
| R2 | Existing `kill_restarts_all_siblings_when_permitted_and_stops_them_when_exhausted` | `:323` → `(second, DL)`; perpetrator `:322` stays `Kill` sender; fix `:321` comment to `ActorCell.scala:572,594,615-618 / dungeon/FaultHandling.scala:101,104` | Red |
| R2b | Existing `kill_stops_all_siblings_and_cannot_bypass_a_zero_restart_limit` (`:248` comment only) | Fix comment to `ActorCell.scala:572,594,615-618 / dungeon/FaultHandling.scala:254` | Green (comment only) |
| R3 | Existing `initialization_retry_creates_the_failed_child_and_restarts_its_sibling` | `:355` → `vec![(sibling, DL)]` | Red |
| R4 | Existing `initialization_failure_stops_all_siblings_and_obeys_restart_permission` | `restart == true` `:295` → `(sibling, DL)` (both default `pre_restart` `post_stop` and stop `post_stop`) | Red |
| R5 | P2 | `x` `pre_restart` = DL | Red |
| R6 | P4 | `c` `pre_restart` = DL, `p` = sender | Red |
| R7 (control) | P3 | `b` `pre_restart` = `g` | Green |
| R8 | P5 | `pre_restart` = sender, `post_stop` = DL (no `post_restart`), `is_actor_terminated(&c)` before `terminate()` (guards M2) | Red |
| R9 | S1 | `x` `post_stop` = DL, `y` `post_stop` = `y`'s failed sender | Red |
| R10 | S4 | `b` `pre_restart` = sender then DL; 1 `PreRestartException` with `None)` (guards M2) | Red |
| R11 | G1 | `b` `pre_restart` = DL (guards M1; absorbs #413 item 1) | Red |
| R12 | PS 1st (`pre_start` inside ask `Props`) | Child `pre_start` = DL | Red |
| R13 | S1 `pre_start` | `x` and `y` `pre_start` ×2 = DL | Red |
| R14 | S4 `post_restart` | `b` `post_restart` ×2 = DL | Red |
| R15 | PS 2nd (default `post_restart` → `pre_start`) | DL | Red |
| R16 | H | Hook `sender()` = C (once), P `post_stop` = DL (guards M1, M3) | Red |
| R17 | H2 | Hook `sender()` = DL | Red |

**Relation to #413 item 1**: folded into #311 (R11 + R16 guard `invoke` clear; R10 + R8 guard end-of-first-half clear); items
2–3 stay in #413.

**Handoff to muse (`4e56e0a`)**:

1. Add `kernel/executor/failed_message.rs` (`FailedMessage { sender, message_type }`) and wire in `kernel/executor.rs`
2. Replace 2 `ActorCell` fields (`actor_cell.rs:49-50`) with `failed_message: Option<FailedMessage>` and `set_failed_message`
3. Move `set_failed_message(None)` in `invoke` (`:3053-3069`) right after `envelope.into_message()`, before `:3055`
4. Update `:3109-3110`, `:3144-3145`, `:3640-3641` to `set_failed_message(Some(FailedMessage { … }))`
5. Delete `:2244` in `create_now`; pass `self.dead_letters()` at `:2227`
6. Change `:4066` in `fault_recreate` to `self.dead_letters()` fallback; call `set_failed_message(None)` after `:4078-4093`
7. Delete `:4134-4135` in `finish_recreate`; pass `self.dead_letters()` at `:4141`
8. Pass `cell.failed_sender().unwrap_or_else(|| self.dead_letters())` at `:2453` in `run_child_terminated_hook`
9. Update rustdoc on `fault_recreate`, `finish_recreate`, `create_now`, `run_child_terminated_hook`, `post_stop_with_context`,
   `pre_start`, `post_restart`, `SupervisorStrategy::with_child_terminated` (keep `failed_sender` and `ActorContext::sender` doc)
10. Keep `run_post_stop`, `finish_terminate`, and `receive` context unchanged
11. Run `cargo test --workspace --all-features`, `cargo check -p fraktor-actor --no-default-features`, `tools/syn-check`, and
    `license_headers.py --check`
#### 11.13.23 #347: Aligning Callers That Write `mark_dying` with Upstream (2026-11-29)

Design for [Issue #347](https://github.com/fraktor-io/fraktor-rs/issues/347). Temporary divergences are fixed before further
porting (owner decision, 2026-11-28). Unless noted, fraktor lines refer to `main` `5eaad7b` (post-#336 PR #407), upstream to
Apache Pekko v2.0.0; rebased and re-measured on `860398c` after #335 (`72aa4b3`) and #311 (`860398c`) landed.

**`860398c` line numbers** (for muse; `executor_value.rs`): `mark_dying` `:248-252`, `stop_children_and_wait` `:2440`,
`stop_children_of` `:2449`, `Executor::stop` `:2464` (mark `:2474`), `stop_and_reply` `:2891`, listener stop `:3730`,
`inline_decide` `:3877`, `apply_directive` `:4028` (`/user` all-for-one `:4067`, parent all-for-one `:4112`, denied Restart
`:4131`, Stop `:4134`), `stop_user_guardian` `:1625` (stop `:1637`), `PoisonPill` `:3313`, `fault_recreate` wait `:4353`,
`finish_recreate` failure mark `:4422`; `actor_context.rs` `stop` `:569`, `stop_children` `:595`; `actor_system_value.rs`
`stop` `:443`; `weak_actor_system.rs` `stop` `:235`.

Addresses the first of Premise 3's two divergences (`Executor::stop` marking parent table regardless of caller); the second
(`post_restart` failure marking from child run) waits for #301.

**Upstream behavior**:

Only `Children.stop` (`dungeon/Children.scala:132-145`) writes `toDie`, gated by `:133` `childrenRefs.getByRef(actor).isDefined`
(matching `ChildRestartStats` for that exact ref, not `ChildNameReserved` or another incarnation; `ChildrenContainer.scala:129-132, 192-195`).
Updates via CAS loop (`:134-137`), and calls `actor.stop()` (`:144`, `Dispatch.scala:168-170`) unconditionally outside `if`.

`NormalChildrenContainer` transitions to `TerminatingChildrenContainer(c, Set(actor), UserRequest)` (`:140`); existing
`TerminatingChildrenContainer` adds to `toDie` preserving wait reason (`:203`); empty/terminated containers ignore (`:78-111`).
Duplicate stops keep 1 entry in `toDie` while calling `stop()` twice (`handle_terminate` in fraktor also aligned in #348,
`532b2d7` `:2512-2527`; 11.13.24). Unstarted `RepointableRef` (`UnstartedCell`, `Children.scala:139-142`) has no fraktor
equivalent (cell and `Create` exist at spawn) and is omitted.

| Caller | When (Own Run) | Upstream Lines | Marks `toDie`? |
|:---|:---|:---|:---|
| Parent | `context.stop(child)` (user `receive`/hooks) | `dungeon/Children.scala:132-145` | Yes |
| Parent | Default `preRestart` | `Actor.scala:627-633` (`:630`) | Yes |
| Parent | `terminate` | `dungeon/FaultHandling.scala:188` | Yes (all children) |
| Parent | `faultCreate` | `dungeon/FaultHandling.scala:166` | Yes (all children) |
| Parent | Decision `Stop` (incl. denied `Restart`) | `actor/FaultHandling.scala:565` (all-for-one), `:677` (one-for-one) | Yes |
| Parent | Emergency stop (throw inside failure handling) | `dungeon/FaultHandling.scala:235-243` (`:242`) | Yes (all children) |
| `/user`, `/system` | `StopChild` (`system.stop` on top-level) | `ActorSystem.scala:975-976`, `ActorRefProvider.scala:328, 357` | Yes (guardian table) |
| Stopping actor itself | `context.stop(self)` | `Children.scala:133` (not in own table) | No |
| Other actor | `context.stop(x)` (not own child) | `Children.scala:133` | No |
| Outside run | `system.stop(x)` (non-top-level) | `ActorSystem.scala:977` (`actor.stop()` only) | No |
| Stopping actor itself | `PoisonPill` | `ActorCell.scala:595` (`self.stop()`) | No |

Guardian tables are never read for restart waits (see "Guardians" below). Marks clear when parent handles
`DeathWatchNotification` (`ChildTerminated`, `Children.scala:246-263`, `ChildrenContainer.scala:157-160, 181-188`).

What reads `toDie`:

- **Whether restart waits**: `faultRecreate` `:114` `setChildrenTerminationReason(Recreation(cause))` returns `true` iff
  `TerminatingChildrenContainer` (non-empty `toDie`, `Children.scala:181-187`); observable only on child-preserving
  `preRestart` (`faultCreate` and `terminate` mark all children beforehand)
- **Messages while waiting**: `UserRequest` alone is not `WaitingForChildren` (`isNormal == true`, `ChildrenContainer.scala:55-60, 219`),
  so State 2 begins only when `:114` switches reason to `Recreation`
- **Survivors**: `finishRecreate` `:280` snapshots all children still in table (including non-parent-stopped children, which
  receive `Recreate` → `!isNormal` → `faultResume(null)` without restarting)
- **Child spawn rejection**: `isTerminating` checks reason == `Termination` (or terminated container), independent of
  `UserRequest` marks
- **Supervision**: `handleFailure` checks UID regardless of marks (`FaultHandling.scala:305-324`)

No upstream tests directly exercise child-preserving `preRestart` combined with non-parent stops (checked `git grep` on
`shallDie`/`toDie`/`isTerminating`/`isNormal` and `preRestart` overrides in `actor-tests`).

**Current fraktor** (`main` `5eaad7b`, `executor_value.rs`):

| Site | Lines | Caller | vs Upstream |
|:---|:---|:---|:---|
| `Executor::stop` mark | `:2286-2301` (`:2295-2297`) | Marks `entry.parent` regardless of caller | Non-parent callers diverge |
| ↳ `ActorContext::stop` | `actor_context.rs:569-571` | Own child, self, or non-child | Only own child matches |
| ↳ `ActorSystem::stop`, `WeakActorSystem::stop` | `actor_system_value.rs:439-441`, `weak_actor_system.rs:235-237` | Outside run | Diverges |
| ↳ `stop_and_reply` | `:2706-2710` | Self | Diverges |
| ↳ Dead letters listener stop | `:3533` | Self | Diverges (parent table unread) |
| ↳ `stop_children_of` | `:2271-2275` | Parent | Matches |
| ↳ `apply_directive` stop branches | `:3857-3859`, `:3876-3878`, `:3880` | Deciding parent | Matches |
| ↳ `stop_children_and_wait` | `:2262-2268` | Parent (`wait_for_all_children` already marked all) | Matches |
| `finish_recreate` failure branch | `:4162-4168` | Child self | Diverges (#301) |
| `PoisonPill` | `:3123-3129` | Enqueues `Terminate` only, no mark | Matches |

Measurements (`5eaad7b`, re-run on `72aa4b3` and `860398c`; top-level `g` with child-preserving `pre_restart`, children `x`
(with child `y`) and `s`):

| # | Stop Op on `x` | `main` `5eaad7b` | Options A & B | Option C | Upstream |
|:---|:---|:---|:---|:---|:---|
| R1 | `system.stop(&x)` | `g:pre_restart`, `y:post_stop`, `x:post_stop`, `g:post_restart` (**waits**) | `g:pre_restart`, `g:post_restart`, `y:post_stop`, `x:post_stop` | Same as A | Does not wait |
| R2 | `x` calls `context.stop(&me)` | Waits | Does not wait | Does not wait | Does not wait |
| R3 | Sibling `s` calls `context.stop(&x)` | Waits | Does not wait (`s` restart between `g:post_restart` and `y:post_stop`) | Does not wait | Does not wait |
| R4 | `x` calls `stop_and_reply_after_termination(dead_letters, "bye")` | Waits | Does not wait (`"bye"` in dead letters) | Does not wait | Does not wait |
| R5 | `"PoisonPill"` to `x` | Does not wait | Does not wait | Does not wait | Does not wait |
| K1 | `g` calls `context.stop(&x)` | Waits | Waits | Waits | Waits |
| K2 | `g` `pre_restart` calls `context.stop_children()` | Waits | Waits | Waits | Waits |
| K3 | `g` one-for-one `Stop` decider on `x` `"boom-x"` | Waits | Waits | **Does not wait** | Waits (`FaultHandling.scala:677`) |
| K4 | `g` all-for-one `Stop` decider on `x` `"boom-x"` | Waits | Waits | Not measured | Waits (`FaultHandling.scala:565`) |
| K5 | `x` `one_for_one_with_window(1, 60s)`, 2nd `"boom-x"` | Waits | Waits | Not measured | Waits (`FaultHandling.scala:677`) |
| X | `g` calls `context.system().stop(&x)` | Reentrancy panic (`sync.rs:61-63`; #392) | Same | Same | Does not wait |

All existing tests pass under Option A (`5eaad7b`: 1,483 `fraktor-actor` / 1,768 workspace; `72aa4b3`: 1,507; `860398c`:
1,519 + 1 ignored excluding proto test). Mutation tests on Option A (`72aa4b3`):

| Mutant | Reverted Site | Broken K | Existing Tests |
|:---|:---|:---|:---|
| M1 | `stop_children_of` | K2 | 7 fail |
| M2 | All-for-one stop branch (`:3857-3859`) | K4 | **All pass** (1,507) |
| M3 | Denied Restart (`:3877`) | K5 | **All pass** (1,507) |
| M4 | Stop (`:3880`) | K3 | **All pass** (1,507) |
| M5 | `ActorContext::stop` | K1 | 6 fail |

Because existing tests miss M2–M4, K3–K5 are added as green guards below.

**Fixed shape** (Option A; lines on `4e8ab9f`, identical `crates/` to `860398c`):

1. **`Executor::stop` (`:2464-2479`) does not mark**: delete `:2473-2475`; document as upstream `InternalActorRef.stop`
2. **Add `pub(crate) fn stop_from_context(&mut self, owner: &ActorRef, target: &ActorRef)`**: mirrors `Children.stop`,
   calling `mark_dying(target)` on `parent_entry_mut(owner)` if present, then `self.stop(target)` unconditionally
3. **Migrate callers**:

   | Caller | Lines | After Fix | Upstream |
   |:---|:---|:---|:---|
   | `ActorContext::stop` | `actor_context.rs:569-571` | `self.executor.stop_from_context(self.self_ref, target)` | `Children.scala:132-145` |
   | `stop_children_of` | `:2449-2453` (`:2451`) | `self.stop_from_context(parent, &child)` | `Actor.scala:630` |
   | Parent all-for-one stop branch | `:4111-4113` (`:4112`) | `self.stop_from_context(parent, &sibling)` | `actor/FaultHandling.scala:565` |
   | One-for-one denied Restart & Stop | `:4131`, `:4134` | `stop_from_context(table_parent, child)` if `Some`, else `stop(child)` | `actor/FaultHandling.scala:677` |
   | `ActorSystem::stop`, `WeakActorSystem::stop` | `actor_system_value.rs:443-445`, `weak_actor_system.rs:235-237` | Keep `stop` | `ActorSystem.scala:977` (top-level guardian mark omitted; see below) |
   | `stop_and_reply` | `:2891-2895` | Keep `stop` | Same as `context.stop(self)` |
   | Dead letters listener | `:3730` | Keep `stop` | Self-stop |
   | `stop_children_and_wait` | `:2440-2446` | Keep (`wait_for_all_children` marks all) | `FaultHandling.scala:166, 188` |
   | `stop_user_guardian` | `:1625` (`:1637`) | Keep `stop` | Upstream marks; omitted (see "Guardians") |
   | `/user` all-for-one stop branch | `:4067` | Keep `stop` | Same |
   | `finish_recreate` failure branch | `:4419-4423` | Keep (#301) | `FaultHandling.scala:298-302` |
   | `PoisonPill` | `:3313-3319` | Keep | `ActorCell.scala:595` |

4. **11.13.4 Rule 1**: eliminates all non-parent / external writes to parent tables; matches Rule 2.2

**Guardians**: Upstream marks guardian tables on `StopChild`, `/user` `terminate`, and `/user` all-for-one `Stop`, but
fraktor guardians never restart and nothing reads guardian `dying`, so keeping `stop` has zero observable difference (revisit
if guardians gain cells in #396).

**Options compared** (`5eaad7b`):

| Option | Shape | R1–R4 | K3 | Diff | Assessment |
|:---|:---|:---|:---|:---|:---|
| A (**adopted**) | Separate `stop` (unmarked) and `stop_from_context` (marks owner's table) | Matches upstream | Waits | 2 files, +20 −8 | Directly mirrors `InternalActorRef.stop` & `Children.stop`; 6 test calls unchanged |
| B | Single `stop(caller: Option<&ActorRef>, target)` | Matches | Waits | 4 files, +13 −14 + 6 tests | Easy to accidentally pass parent from `system.stop` |
| C | Infer caller from `running` stack inside `stop` | Matches | **Does not wait** | 1 file, +2 −1 | Fails on `Failed` system messages outside `enter_frame` and breaks in multi-threaded Stage 5 |

**Public API**: unchanged (`stop_from_context` is `pub(crate)`). Release-note text for PR body:

```text
- An actor restarting with a child-preserving `pre_restart` no longer waits for children stopped by non-parent callers
  (`ActorSystem::stop`, `WeakActorSystem::stop`, self-stop via `ActorContext::stop` or
  `stop_and_reply_after_termination`, or another actor's `ActorContext::stop`). Children stopped by the parent itself
  (`ActorContext::stop`, default `pre_restart`, or supervision `Stop`) are still waited for. `post_restart` runs
  immediately after `pre_restart` only when no parent-stopped children remain unfinished (matching Pekko).
- Consequently, a child stopped by a non-parent may still be in the parent's child table with its name reserved when
  `post_restart` runs, so spawning a child with the same name in `post_restart` is rejected with
  `InvalidActorNameException` (matching Pekko `ChildrenContainer.scala:142-144`) until the child finishes stopping.
```

**Boundaries with #335, #311, #348, #301, #336**:

- **#335** (merged `72aa4b3`): `stop_user_guardian` and `/user` all-for-one keep `stop`; merged `.qnt` passes 62 `quint test`s
- **#311** (merged `860398c`): no overlap; all 1,520 tests pass
- **#348**: exposes #348 condition (2) (non-parent-stopped child becomes a survivor receiving `Recreate` — fixed in 11.13.24)
- **#301**: `finish_recreate` failure mark (`:4162-4168`) moves to #301
- **#336** (merged): `pre_restart` `context.stop` before panic still marks via `stop_from_context`

**Handoff to test author (Sonnet)**:

Non-ported fraktor regression tests (not counted in `ledger/nodes.yaml`), using `stage4a` helpers (`with_catcher`,
`dead_letters_of`, `WeakActorSystem::spawn_child`). Common setup: top-level `g` (child-preserving `pre_restart`), child `x`
(with child `y`, `post_restart` not calling `pre_start`), sibling `s`; no `run_until_idle` between stop op and `g` `"boom"`;
every case asserts premise `g:pre_restart` precedes `y:post_stop`.

Red (fail on `main`, pass after fix):

| # | Stop Operation | Expectation |
|:---|:---|:---|
| R1 | `system.stop(&x)` | `g:post_restart` immediately follows `g:pre_restart` (in `g`'s own log) |
| R2 | `x` calls `context.stop(&context.self_ref())` | Same |
| R3 | `s` calls `context.stop(&x)` | Same, plus `s:pre_restart` and `s:post_restart` once each (guards M6) |
| R4 | `x` calls `context.stop_and_reply_after_termination(context.dead_letters(), "bye")` | Same, plus `"bye"` in dead letters after `x`'s stop/watcher notification |
| R6 | `system.stop(&x)` + `g` `post_restart` calls `context.actor_of(…, "x")` | Respawn rejected with `InvalidActorNameException` (`ChildrenContainer.scala:142-144`; main succeeds because it waited) |

All R1–R4/R6 also assert `y:post_stop` before `x:post_stop` (1 each), `is_actor_terminated(&x)`, no `x:pre_restart`/
`x:post_restart`, and 1 each of `g:pre_restart`/`g:post_restart`.

Green guards (pass before and after):

| # | Operation | Expectation |
|:---|:---|:---|
| K1 | `g` calls `context.stop(&x)` | `g:pre_restart`, `y:post_stop`, `x:post_stop`, `g:post_restart` |
| K3 | `g` one-for-one `Stop` decider, `x` `"boom-x"` then `g` `"boom"` | Same as K1 (guards M4) |
| K4 | `g` all-for-one `Stop` decider, `x` `"boom-x"` then `g` `"boom"` | `g:post_restart` after `x:post_stop`, `s` also stopped (guards M2) |
| K5 | `x` `one_for_one_with_window(1, 60s)`, 1st `"boom-x"` restarts, clear log, 2nd `"boom-x"` then `g` `"boom"` | Same as K1, no 2nd `x:pre_restart` (guards M3) |
| R5 | `"PoisonPill"` to `x` | Same as R1 |

Note: K3–K5 send `"boom-x"` before `g` `"boom"` with no intermediate `run_until_idle` (reversing would stash `Failed` while
`g` restarts). Mutation coverage verified on Option A:

| Mutant | Caught By |
|:---|:---|
| `main` (`Executor::stop` marks any caller) | R1–R4, R6 |
| M2: revert parent all-for-one (`:4112`) | K4 |
| M3: revert denied Restart (`:4131`) | K5 |
| M4: revert Stop (`:4134`) | K3 |
| M5: revert `ActorContext::stop` | K1 + 6 existing tests |
| M6: drop `self.holds(child)` in `mark_dying` (`:249`) | R3 (`s:post_restart` missing) + 2 existing |
| M7: `stop_from_context` marks target's parent instead of owner | R2, R3 |

**Handoff to muse**: apply steps 1–3 only (keep `finish_recreate`, `stop_user_guardian`, `/user` all-for-one,
`stop_children_and_wait`, `ActorSystem::stop`, `WeakActorSystem::stop`, `stop_and_reply`, `PoisonPill` unchanged); rely on
`mark_dying`'s `self.holds(child)` without duplicating; update rustdoc on `Executor::stop`, `stop_from_context`, and
`ActorContext::stop`.

**Quint** (`actor_termination.qnt` updated in place):

Prior model's `handleFailed` `stopAll` did not write `toDie` (`deep_marksAChildWithoutWaiting` was 0). Updated:

- `handleFailed` stop branches write stopped children to `toDie`
- Added ghost `asked`, flags `restartWaitedForAnUnaskedChild` / `restartedBeforeAnAskedChildEnded`, invariant
  `restartWaitsForWhatTheParentStopped`, modes `MarkAnyStop` and `UnmarkedStopDecision`, and 4 `run`s (60 → 62 after #335,
  64 after PR #439 review)

**(a) Broken variants** (`quint 0.32.0`, `scripts/quint_actor_termination_evidence.py`):

| Check | Result |
|:---|:---|
| `MarkAnyStop` against prior `invariant` (without new invariant; 20/20k & 40/20k) | 0 violations (motivated adding `restartWaitsForWhatTheParentStopped`) |
| `markAnyStopWaitsForAChildStoppedFromOutsideTest` | Violates `restartWaitsForWhatTheParentStopped` |
| `unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest` | Violates `restartWaitsForWhatTheParentStopped` |
| `controls --seed 0x1` | Both new runs fail on `Fixed`; 0 `UNEXPECTED` |
| `modes --seed 0x1` (20/10k) | `MarkAnyStop` 1/1, `UnmarkedStopDecision` 1/1 |
| `mutants --seed 0x1` | All 11 as expected |
| Note (review A8) | `UnmarkedStopDecision` also caught only by new invariant + `aChildStoppedByADecisionIsWaitedForTest` (`wait == WRecreation and toDie == Set("c1")`) |

**(b) Witnesses** (`witnesses --seed 0x1`, 20/10k): all 7 actions fire; `sys_failedStop` 986,
`deep_marksAChildWithoutWaiting` 986 (was 0), `deep_aStoppingChildKeepsARecreate` 546 (was 533), `sys_recreateWaits` 116,
`deep_waitsInRecreation` 152. Re-run on `860398c` (#335 merged): 62 `quint test`s pass, 0 violations at 20/20k & 40/20k,
`all --seed 0x1` 0 `UNEXPECTED`.

**(c) Production mapping** (`4e8ab9f` `executor_value.rs`):

| Model | Production (After Fix) |
|:---|:---|
| `stop(n)` (unmarked) | `Executor::stop` (`:2464-2479`), `ActorSystem::stop`, `WeakActorSystem::stop`, `stop_and_reply`, `PoisonPill`, non-child `ActorContext::stop` |
| `handleFailed` `stopAll` (marks `toDie`) | `apply_directive` `:4112`, `:4131`, `:4134` → `stop_from_context` |
| `restartActor` `stopKids` | Default `pre_restart` `stop_children_of` → `stop_from_context` |
| `handleTerminate`, `faultCreate` `toDie: y.children` | `stop_children_and_wait` → `wait_for_all_children` |
| `toDie` | `ParentEntry.dying` (`:198`) and `mark_dying` (`:248-252`) |
| Ghost `asked` & 2 flags | Verification-only (absent in production) |
| `MarkAnyStop` | Pre-fix `Executor::stop` mark (`:2473-2475`) |
| `UnmarkedStopDecision` | Prior model & Option C |

**(d) Scope and unmodeled**: sampling over 20/10k–20k & 40/20k (not a proof); unmodeled: concurrent writers (Stage 5),
parent stopping own child inside `receive`, guardian/function-ref marks, hook log order, `post_restart` failure mark (#301),
failed-start `Termination` `Recreate` (#348).

**PR #439 review fix (2026-11-29, `65f1e17`, `quint 0.32.0`)**: CodeRabbit noted `MarkAnyStop` adding a child to `toDie`
after `WRecreation` already began was missed because `restartWaitedForAnUnaskedChild` was only set in `restartActor`.
Fixed in `stop`'s `MarkAnyStop` branch and added 2 `run`s (`aChildStoppedFromOutsideDuringTheRestartWaitIsNotWaitedForTest`,
`markAnyStopWaitsForAChildStoppedDuringTheRestartWaitTest`; 64 passing):

| Check | Result |
|:---|:---|
| New `Fixed` run switched to `MarkAnyStop` | Fails on `toDie == Set("c1")` (pins order, not the flag fix) |
| New `MarkAnyStop` run on pre-fix `stop` | Fails (invariant not violated); passes on fixed spec |
| `all --seed 0x1` | 0 `UNEXPECTED`; `controls` fails new `MarkAnyStop` run on `Fixed` |

Witnesses unchanged (same seed, `Fixed` untouched); `scripts/quint-check-specs.sh` passes.

**Differences table updates**: split #347, #301, and #348 rows in `docs/pekko-differences.md`; closing row for #347 PR:

```text
| Temporary (restore upstream) | Callers that write `mark_dying` | `dungeon/Children.scala:132-145`, `ActorSystem.scala:970-979`, `ActorRefProvider.scala:328, 357` | Fixed (#347). Removed unconditional mark from `Executor::stop`. Only own-child `ActorContext::stop`, default `pre_restart`, and supervision `Stop` mark the parent's table (`Terminate` and start retry wait on all children). `ActorSystem::stop`, self-stop, and other actors' stops do not mark. Guardian-table marks (`StopChild`, etc.) omitted since unread (design §11.13.23 "Guardians"). `post_restart` failure mark moved to #301 | #347 | Divergence queue (`work/design-queue.md` 6c) | closed |
```

Updated earlier cross-references (Premise 3, 11.13.4, 11.13.11, 11.13.12, 11.13.18 item 7) to point here.
#### 11.13.24 #348: Aligning `Recreate` to a Failed-Start Stopping Actor with Upstream (2026-11-29)

Design for [Issue #348](https://github.com/fraktor-io/fraktor-rs/issues/348). Temporary divergences are fixed before further
porting (owner decision, 2026-11-28). Written atop #347 (`fb0a114` on `wip/347-mark-dying`, same production `crates/` as
`main` `4e8ab9f`), upstream Apache Pekko v2.0.0 (`actor/src/main/scala/org/apache/pekko/actor/`).

**Fixes from 2 reviews** (2026-11-29 against `d706c4d`: adversarial review running live Pekko v2.0.0 via `sbt` + advisory
review; dispositions by operations):

- Pulled removing `handle_terminate`'s early return into #348 so duplicate `Terminate` re-sends stop to all children per
  upstream `dungeon/FaultHandling.scala:188` (step 5 below); otherwise a recreated child under a stopping parent could never
  be stopped by re-stopping the parent
- Grounded upstream behavior in **live Pekko v2.0.0 `sbt` runs** rather than code reading alone
- Split missing `Error` publish into #438 ("Other divergence found")
- Finalized test inputs (G1 order, R1/R2 full log vs partial order, R3 parent hooks, R4/R4G re-stop reds)
- Corrected upstream line readings (`faultRecreate`, `faultResume`, `faultCreate` assert, last-child-to-die trigger)

Zero open pre-test decisions remain (operations notified owner of R3's Pekko-matching behavior; rebased onto `main`
`49582f6` after #347 `b75608a` and #442 merged).

**Line mapping** (`executor_value.rs`):

| Function | `main` `4e8ab9f` | `main` `49582f6` (= `b75608a` = `5542ab2`) |
|:---|:---|:---|
| `WaitReason::Termination` | `:178` | `:177` |
| `ParentEntry::is_terminating`, `wait_for_all_children` | `:242`, `:256` | `:241`, `:255` |
| `Executor::is_terminating`, `is_waiting`, `parent_entry` | `:624`, `:629`, `:673` | `:623`, `:628`, `:672` |
| `system_invoke`, `stash_state`, `should_stash` | `:2302`, `:2336`, `:2347` | `:2300`, `:2334`, `:2345` |
| `handle_create`, `stop_children_and_wait` | `:2380`, `:2440` | `:2378`, `:2438` |
| `handle_terminate` (early return `b75608a` `:2498-2500`) | `:2488` | `:2496` |
| `handle_child_terminated` | `:2581` | `:2589` |
| `fault_resume`, `fault_create`, `finish_create`, `fault_recreate` | `:4249`, `:4268`, `:4279`, `:4308` | `:4263`, `:4282`, `:4293`, `:4322` |

**Dependency on #347**: #347 (Option A) landed in `b75608a`; re-running steps 1, 3, 4, 5 with 8 temporary tests on `49582f6`
passed 1,537/1,537 (1 ignored) with exact log matches on R1–R4/R4G/R4-gp/G1/G2. Modified functions (`stash_state`,
`fault_recreate`, `handle_terminate`) do not overlap #347.

**Upstream behavior**:

When `Recreate` arrives at a failed-start (instanceless) actor waiting in `Termination`, it is recreated and remains
suspended:

1. **`Termination` is not a "waiting for children" state**: `calculateState` (`ActorCell.scala:501-504`) returns State 2
   only for `Creation`/`Recreation` (`WaitingForChildren`, `ChildrenContainer.scala:58-60`, `Children.scala:203-206`), and
   State 1 for `Termination` (suspended at `FaultHandling.scala:203`)
2. **State 1 stashes only `Failed`**: `Recreate`, `Suspend`, and `Resume` inherit only `StashWhenWaitingForChildren`
   (`SystemMessage.scala:231, 236, 241-242, 274-277`) and run immediately in State 1 (`ActorCell.scala:515-520, 535-537`):

   | State | Upstream Condition (`calculateState`) | Stashed |
   |:---|:---|:---|
   | 0 | Not waiting on children, not suspended | None |
   | 1 | Suspended (including `Termination`) | `Failed` |
   | 2 | Waiting on children in `Creation` or `Recreation` | `Failed`, `Recreate`, `Suspend`, `Resume` |

   `Create`, `Terminate`, and `DeathWatchNotification` are never stashed.
3. **`faultRecreate` first branch** (`FaultHandling.scala:92-96`): `actor eq null` precedes `isNormal` (`:97`), publishing
   `Error` `"changing Recreate into Create after "` and calling `faultCreate`; created `!isNormal` (stopping) calls
   `faultResume(null)` (`:115-117`) to balance suspends without restarting; created `isNormal` runs normal restart
4. **`faultResume`** (`:136-152`): `actor eq null` publishes `Error` and calls `faultCreate` (`:137-140`); fatal with cause
   calls `faultRecreate` (`:141-144`, #301); else lifts 1 suspend, clears perpetrator if caused, and forwards `Resume` to
   children (`Children.scala:216-222`)
5. **`faultCreate` overwrites `Termination` with `Creation`** (`:158-169`): asserts suspended (`:159`) and
   `perpetrator == self` (`:160`, set by `create` `:683-684` / `terminate` `:205`), stops children (`:166`), and overwrites
   reason to `Creation` (`:168`, `Children.scala:181-187`)
6. **Final child-to-die triggers `finishCreate`** (`Children.scala:246-263`, `FaultHandling.scala:171-178, 347`): lifts 1
   suspend (`:172`), clears perpetrator (`:173`), runs `create(None)` (`:174`) → 2nd `preStart`
7. **Remains suspended**: suspend = 1 (start failure) + 1 (`terminate`) − 1 (`finishCreate`) = 1 (more if extra `Suspend`
   arrived, e.g. R3); `isTerminating` becomes `false`; actor stays alive without processing normal messages until stopped
   again (`postStop` runs, queued messages drain to dead letters)
8. **Duplicate `Terminate` re-stops all children** (`FaultHandling.scala:180-211`): `children.foreach(stop)` (`:188`) runs
   before `wasTerminating` (`:198`); 2nd `Terminate` skips suspend (`:203`), `setFailed` (`:205`), and `Debug` (`:206`)

Consequences verified on **live Pekko v2.0.0 (`sbt`)** after condition (3) (R3 below):

| Action After R3 | Pekko v2.0.0 |
|:---|:---|
| Do nothing | ~2 s with no `Terminated` for `p` or `c1`; no `p:pre_restart`, `p:post_restart`, or `p:post_stop` |
| `system.stop(p)` again | `c1:post_stop`, `p:post_stop`; both `Terminated` arrive |
| `system.stop(gp)` (`gp > p > c1`) | `c1:post_stop`, `p:post_stop`, `gp:post_stop` |
| `PoisonPill` to `/user` | `whenTerminated` completes within 5 s; `c1:post_stop`, `p:post_stop` |
| `system.terminate()` | `whenTerminated` completes within 5 s |
| `system.stop(c1)` | `c1:post_stop`, `p:post_stop` |

**Reachability conditions** (failed-start `c1` with children waiting in `Termination` receiving `Recreate`/`Resume`):

| # | Condition | Upstream | In Fraktor |
|:---|:---|:---|:---|
| (1) | Parent `p` decides `Restart` on `c1`'s start failure (`FaultHandling.scala:674-675`, `:562-563`) | Non-default strategy (default stops on `ActorInitializationException`, `:219`) | Reachable via `one_for_one_restarting_initialization_failures` or custom decider (R1) |
| (1') | `p` decides `Resume` (`faultResume` `:137-140` → `faultCreate`) | Non-default | Unreachable (no `Directive::Resume`; 11.13.7) |
| (2) | `p` restarts with child-preserving `preRestart` and sends survivor `Recreate` to non-parent-stopped `c1` before deciding `c1`'s `Failed` (`:280, 293-297`) | Reachable | Reachable **after #347** (R2; see "(2) and decision order" below) |
| (3) | Stopping created parent `p` receives `Recreate` → `faultResume(null)` → `Resume` to `c1` (`:115-117`, `Children.scala:216-222`) | **Reachable under default strategy** (`p` calls `context.stop(self)` then throws) | Reachable after this fix (R3, confirmed on live Pekko v2.0.0 and Quint `aStoppingParentsResumeCreatesAFailedStartAgainTest`) |

**(2) and decision order**: When `p` unstashes `c1`'s `Failed` in the same run after sending survivor `Recreate`, default
`Stop` queues `Terminate` right behind `Recreate` so `c1` returns to `Termination` and stops (G1, fixed by manual
dispatcher order); `Restart` stashes the 2nd `Recreate` in `Creation` and restarts `c1` after `finishCreate` (R2).

**Current fraktor** (`main` `4e8ab9f`):

| Site | Lines | Current | vs Upstream |
|:---|:---|:---|:---|
| `stash_state` | `:2336-2344` (`:2337`) | Returns 2 on `is_waiting` (includes `Termination`) | **Diverges** (upstream: `Creation`/`Recreation` only) |
| `should_stash` | `:2347-2359` | Stashes `Suspend`/`Resume`/`Recreate`/`Failed` in State 2 | Matches |
| `system_invoke` | `:2302-2329` | Drops stash with entry on close | Unstash matches; closed-drop tracked in #445 |
| `fault_recreate` | `:4308-4359` | `!is_created` → `fault_create`, else restart | **Diverges**: missing `!isNormal` → `faultResume(null)` branch; missing `Error` publish (#438) |
| `fault_resume` | `:4249-4263` | `!is_created` → `fault_create` | Matches (missing `Error` publish, #438) |
| `fault_create` | `:4268-4274` | `stop_children_and_wait(Creation)` overwrites `waiting` | Matches (timeout already cleared at `create_now` `:2420`) |
| `finish_create` | `:4279-4288` | Lifts 1 suspend, clears failure/perpetrator, creates | Matches |
| `handle_terminate` | `:2488-2499` | Early return if `is_terminating` | **Diverges**: upstream re-sends `Terminate` to all children (`:188`), adding suspend only once (`:198-205`); R4 |
| `handle_child_terminated` | `:2581-2605` | Dispatches continuation on last child | Matches |
| `handle_create` | `:2380-2386` | No-op if waiting | Unchanged |

**Places that relied on State 2**: `finish_recreate` `post_restart` failure stop (11.13.6) now drops 2 → 1 and unstashes
`Recreate`, which hits the new `fault_resume(false)` branch without restarting (verified in G2 and Quint
`aFailedRestartOnlyStops`); sections 11.13.5–11.13.9 and 11.13.23 are superseded by this section.

**Fixed shape** (for muse; `4e8ab9f` lines):

1. Add `ParentEntry::waits_for_children(&self) -> bool` (`matches!(self.waiting, Some(WaitReason::Creation | WaitReason::Recreation(_)))`)
2. (No `Executor::waits_for_children` helper; advisory review 17)
3. Update `stash_state` `:2337` to `self.parent_entry(&cell.self_ref()).is_some_and(ParentEntry::waits_for_children)` and
   update docs on `stash_state` and `system_invoke`
4. Add stopping branch to `fault_recreate` after `!cell.is_created()` (`:4310-4313`) and before `unstash_all` (`:4315`):
   ```rust
   if self.is_waiting(&target) {
     // Pekko's faultRecreate for an actor that is not normal
     // (dungeon/FaultHandling.scala:115-117): one suspend is undone and the
     // children are resumed without the cause; the actor goes on with its stop.
     self.fault_resume(cell, mailbox, false);
     return;
   }
   ```
5. Remove `handle_terminate` early return (`b75608a` `:2496-2507`):
   ```rust
   fn handle_terminate(&mut self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
     let self_ref = cell.self_ref();
     // Pekko's terminate (dungeon/FaultHandling.scala:180-211) asks every
     // child to stop each time, also in an actor that already stops (:188),
     // and adds the suspend only the first time (:198-205).
     let was_terminating = self.is_terminating(&self_ref);
     self.clear_receive_timeout(self_ref.key());
     self.unwatch_all_of(&self_ref);
     if self.stop_children_and_wait(&self_ref, WaitReason::Termination) {
       if !was_terminating {
         mailbox.suspend();
       }
       return;
     }
     self.finish_terminate(cell);
   }
   ```
6. Unchanged: `should_stash`, `handle_create`, `fault_create`, `finish_create`, `fault_resume`, `remove_child`,
   `finish_recreate` failure branch (#301), #347 sites

**Prototypes compared**:

| Variant | Contents | R1, R2 | Full `fraktor-actor` Suite |
|:---|:---|:---|:---|
| Option A (**adopted**) | `waits_for_children` + `fault_recreate` stopping branch | Upstream | 1,534 passed, 0 failed, 1 ignored |
| Current `main` | `Termination` = State 2 | `c1` stops (diverges) | 1,534 passed |
| Option A + step 5 (**adopted**, on `5542ab2`) | Also remove `handle_terminate` early return | R1–R4/R4G/R4-gp/G1/G2 all match | 1,537 passed, 0 failed, 1 ignored (incl. 8 temp tests) |
| Option C (state fix without stopping branch) | Stopping created actor restarts on `Recreate` | Upstream | **7 fail** (`a_stopping_actor_that_fails_is_not_restarted` + 6 #347 reds); rejected |

**Public API**: unchanged. Release-note text for PR body:

```text
- Actors waiting for children to terminate (`Termination`) no longer stash `Recreate`, `Suspend`, or `Resume` and handle
  them immediately (matching Pekko); only `Failed` is stashed.
- Consequently, when `Recreate` arrives at a failed-start actor waiting in `Termination`, the stop is undone and the actor
  is recreated after its prior attempt's children stop (`pre_start` runs again), remaining suspended until stopped again
  (matching Pekko).
- Because the recreated actor stays alive until re-stopped, a parent waiting on it stays in `Termination` until re-stopped
  — reachable even under the default strategy when a parent calls `context.stop(self)` then fails (confirmed on Pekko v2.0.0).
- Re-stopping a terminating actor now re-sends `Terminate` to all children without adding suspend (matching Pekko), so
  re-stopping the parent, an ancestor, or sending `PoisonPill` to `/user` stops the recreated child and parent (confirmed
  on Pekko v2.0.0).
- Duplicate stops keep `post_stop`/`Terminated` counts unchanged but may emit `SuppressedDeadLetter(Terminate)` (0 → 1 on
  double-stopping `q > k > kk`, matching Pekko v2.0.0).
- A stopping parent receiving `Recreate` now sends cause-less `Resume` to children, emitting `DeadLetter(Resume)` for
  closed children (0 → 1, matching Pekko v2.0.0).
- Created stopping actors still do not restart.
- `Error` publishing when converting `Recreate`/`Resume` into `Create` for instanceless actors waits for #438.
```

**Overlaps**: #347 (merged `b75608a`; updated `aChildStoppedFromOutsideIsNotWaitedForTest`), #301 (`FailedFatally` +
`faultCreate` `:160` assert to revisit in #301), Stage 4c (#255 external system messages).

**Other divergence found**: missing `Error` publish (`"changing Recreate/Resume into Create after …"`,
`FaultHandling.scala:94-95, 138-139`) tracked in [#438](https://github.com/fraktor-io/fraktor-rs/issues/438) (confirmed on
live Pekko v2.0.0 in R1 and R3).

**Handoff to test author (Sonnet)**:

Non-ported fraktor regression tests (not counted in `ledger/nodes.yaml`), using `stage4a` helpers and shared `Log` with
actors `C1` (1st `pre_start` spawns `G` then panics), `G` (spawns `gg` so `g` finishes after parent decision), recording
strategy `one_for_one(10)`, and `P` (calls `context.stop(self)` then panics). Follow-up check for R1/R2: send `"hello"`,
`run_until_idle`, then `system.stop(&c1)`, `run_until_idle`.

Red:

| # | Input | Expectation (After Fix) | Current Observation |
|:---|:---|:---|:---|
| R1 (cond (1)) | Spawn `c1` under `p` with recording `Restart` strategy, immediately `system.stop(&c1)`, `run_until_idle` | `["c1:pre_start 1", "g:pre_start", "decide:restart", "gg:pre_start", "gg:post_stop", "g:post_stop", "c1:pre_start 2"]`, `!is_actor_terminated(&c1)`, `"hello"` unhandled/not dead-lettered, 2nd stop yields `["c1:post_stop"]` + `["hello"]` in dead letters + `is_actor_terminated(&c1)` + name `"c1"` reusable | Missing `"c1:pre_start 2"`, `c1` stops, `"hello"` dead-lettered |
| R2 (cond (2); requires #347) | `g0` (child-preserving `pre_restart`) `"boom"`, spawn `c1` under `g0` with `Restart`, `system.stop(&c1)`, `run_until_idle` | `["c1:pre_start 1", "g:pre_start", "g0:pre_restart", "g0:post_restart", "decide:restart", "gg:pre_start", "gg:post_stop", "g:post_stop", "c1:pre_start 2", "c1:pre_restart", "c1:post_restart", "c1:pre_start 3"]`, `!is_actor_terminated(&c1)`, same follow-up as R1 | Under #347 alone: stops without final 4 lines |

Green guards (on `b75608a`):

| # | Input | Expectation |
|:---|:---|:---|
| G1 (cond (2) + `Stop`) | Same as R2 with recording `Stop` strategy | `["c1:pre_start 1", "g:pre_start", "g0:pre_restart", "g0:post_restart", "decide:stop", "gg:pre_start", "gg:post_stop", "g:post_stop"]`, `c1` stops, `"hello"` dead-lettered |
| G2 (11.13.6 `post_restart` stop / #301 boundary) | `x` (spawns `G`, fails `"boom-x"`, spawns `k` in `post_restart` then panics) under child-preserving `P`; `"boom-x"` + `P` `"boom"` | `["x:pre_restart", "P:pre_restart", "P:post_restart", "gg:post_stop", "g:post_stop", "x:post_restart", "k:pre_start", "k:post_stop"]`, `x` stops with 1 `pre_restart` and 1 `post_restart` (Option C gives 2) |

Full logs reflect manual FIFO dispatcher; upstream partial orders are `c1:pre_start 2` after `g:post_stop` (R1) and
`c1:pre_restart`/`post_restart`/`pre_start 3` after `c1:pre_start 2` (R2, proving `Creation` stashing; also Quint
`aSurvivorThatFailedToStartIsCreatedAgainAndRestartedTest`). Premise guards: `decide:restart` < `g:post_stop` (R1) and
`g0:post_restart` < `decide:*` < `g:post_stop` (R2, G1).

Fault-catching matrix:

| Fault | Caught By |
|:---|:---|
| Pre-fix `stash_state` (`Termination` = State 2) | R1, R2, R3 |
| Option C (missing `fault_recreate` stopping branch) | G2, R3, + 7 existing |
| `handle_terminate` early return (omitting step 5) | R4, R4G |
| Missing #347 (`Executor::stop` marks any caller) | R2, G1, + #347 reds |

**R3** (cond (3), default strategy, red): top-level `p` (`P`), default-strategy `c1` (without `gg` needed for top-level `p`),
`p.tell("stop and fail")` → `["c1:pre_start 1", "g:pre_start", "g:post_stop", "c1:pre_start 2"]`, neither `p` nor `c1`
terminated, no `p:pre_restart`/`p:post_restart` (matches live Pekko v2.0.0; Rust `c1` ends with suspend 2 vs Quint 1 due
to `receive` failure `Suspend`).

**R4** (re-stop, red): after R3, `system.stop(&p)` → `["c1:post_stop", "p:post_stop"]`, both terminated (matches Pekko v2.0.0).

**R4G** (`/user` stop, red): after R3, `PoisonPill` to `/user` → `["c1:post_stop", "p:post_stop"]`, `system.is_terminated()`
(matches Pekko v2.0.0).

**Handoff to muse**: apply steps 1, 3, 4, 5 only; place `fault_recreate` stopping branch after `!cell.is_created()`; do not
add #438 `Error` publishes; update docs on `stash_state`, `system_invoke`, `fault_recreate`, `handle_terminate`, and
`WaitReason::Termination`.

**Quint** (`actor_termination.qnt` updated in place):

- `stateOf(md, a)`: State 2 for `WCreation`/`WRecreation` only (mode `StashWhileTerminating` keeps `WTermination` = 2)
- `faultRecreate`: adds `wait == WTermination` → `faultResume(false)` (omitted in `RestartWhileTerminating`)
- `handleTerminate`: re-sends `Terminate` to all children without adding suspend (omitted in `NoRestopWhileTerminating`)
- Added `Actor.undone`, `Actor.stoppedSinceUndo`, ghost `restartedWhileTerminating`, invariants
  `terminationKeepsOnlyFailed`, `noRestartWhileTerminating`, `undoneStopStaysSuspended`, `aStopAfterAnUndoEnds`, and 8 new
  `run`s (72 passing total after #347 rebase; updated `aChildStoppedFromOutsideIsNotWaitedForTest`, extended G1 run, updated
  `scripts/quint_actor_termination_evidence.py`)

**Narrowed invariants** (each counterexample verified as upstream behavior at 40 steps, seed `0x1`):

| Counterexample (40 steps, seed `0x1`) | Upstream Lines | Narrowed Invariant |
|:---|:---|:---|
| R1: recreated `c1` remains at suspend 1 | `FaultHandling.scala:172, 203` | `settledMeansResumed` |
| Recreated `p` stays suspended with stashed child `Failed` | `ActorCell.scala:515-518` | Same |
| Cond (3): `p` stays in `Termination` until re-stopped (confirmed on live Pekko v2.0.0) | `:115-117`, `Children.scala:216-222`, `:137-140` | `waitsEnd`, `settledMeansResumed` |
| Stop undone after `/user` started stopping (stashed `Recreate` unstashed by `/user` `Terminate`) | `ActorCell.scala:545-548`, `:93-96`, `:200-210` | `aDownGuardianLeavesNoActor` |
| `p` restart waits on recreated `c1`, leaving sibling `c2` suspended | `:114`, `:293-297` | `settledMeansResumed` |

The 3 invariants exclude `inAnUndoneLine` (undone actors and their lineage/siblings when not subsequently re-stopped), while
`aStopAfterAnUndoEnds` ensures re-stopped actors terminate (violated by `NoRestopWhileTerminating`).

**(a) Broken variants** (`49582f6`, `quint 0.32.0`, 0 `UNEXPECTED`):

| Check | Result |
|:---|:---|
| `modes` (35 modes, 20/10k, seed `0x1`) | 28/35 hit 1/1 (`StashWhileTerminating`, `RestartWhileTerminating` 1/1; `NoRestopWhileTerminating` hits at 40/20k, plus 6 deep modes pinned by `run`s) |
| `controls` (39 rows) | All 39 as expected (incl. `noRestopWhileTerminatingLeavesTheStuckParentTest`) |
| `mutants` (12 rows) | All 12 as expected (`undoneStopStaysSuspended` violates at 40/20k) |
| Manual check: 2nd `Terminate` increments suspend | Caught by `aStuckParentStoppedAgainEndsTest` |
| Pre-narrowing check | Reproduced all 5 upstream counterexamples; `terminationKeepsOnlyFailed` catches `StashWhileTerminating` |

**(b) Witnesses** (`witnesses --seed 0x1`, 20/10k): all 7 actions fire; `sys_recreateUndoesAStop` 449,
`sys_recreateWhileTerminatingResumes` 27, `sys_resumeUndoesAStop` 15, `sys_terminateAgainStopsTheChildren` 3,500;
`deep_anUndoneStop` 464, `deep_createdAgainAfterAnUndoneStop` 21, `deep_waitsForAnUndoneStop` 35,
`deep_stoppedAfterAnUndoneStop` 50, `deep_aStoppingActorKeepsMoreThanFailed` 0. 72 `quint test`s pass; `invariant` 0
violations at 20/20k and 40/20k (3 seeds).

**(c) Production mapping** (`4e8ab9f` `executor_value.rs`):

| Model | Production (After Fix) |
|:---|:---|
| `stateOf` 2 (`WCreation`, `WRecreation`) | `stash_state` (`:2336-2344`) `ParentEntry::waits_for_children` |
| `stateOf` 1 (`suspend >= 1`, incl. `WTermination`) | `stash_state` `mailbox.suspend_count() > 0` |
| `shouldStash` | `should_stash` (`:2347-2359`) |
| `faultRecreate` `not(a.inst)` | `fault_recreate` `!cell.is_created()` (`:4310-4313`) |
| `faultRecreate` `WTermination` → `faultResume(false)` | `fault_recreate` `is_waiting` branch |
| `faultResume` `not(a.inst)` | `fault_resume` `:4250-4253` |
| `faultCreate` (`WTermination` → `WCreation`) | `fault_create` `wait_for_all_children` |
| `finishCreate` | `finish_create` (`:4279-4288`) |
| `handleTerminate` (re-stop children, no extra suspend) | `handle_terminate` step 5 (`was_terminating`) |
| `Actor.undone`, `stoppedSinceUndo`, `restartedWhileTerminating`, `inAnUndoneLine` | Verification-only |
| `StashWhileTerminating` | Pre-fix `stash_state` (`is_waiting`) |
| `RestartWhileTerminating` | Option C |
| `NoRestopWhileTerminating` | Pre-fix `handle_terminate` early return |

**(d) Scope and unmodeled**: sampling over 20/10k–20k & 40/20k (not a proof); unmodeled: `Error` publishes (#438),
`Directive::Resume`, chains deeper than 4 (`gg`, `R4-gp`), 2nd `/user` stop, un-restopped undone lines, #301 instanceless
fatal actors, manual dispatcher ordering, `setFailed(self)` / `Debug` (`:205-206`).

**Differences table closing row** (`docs/pekko-differences.md`, closed in #348 PR):

```text
| Temporary (restore upstream) | `Recreate` to a failed-start stopping actor and re-sending `Terminate` to a stopping actor | `dungeon/ChildrenContainer.scala:55-60`, `dungeon/Children.scala:132-145, 181-187, 203-206`, `ActorCell.scala:501-520, 545-551`, `dungeon/FaultHandling.scala:92-117, 136-151, 158-178, 180-211, 345-348` | Fixed (#348). Actors waiting in `Termination` sit in suspended state (stashing only `Failed`) and handle `Recreate`/`Suspend`/`Resume` immediately. Instanceless actors fall into `fault_create`, recreate, and stay suspended (undoing stop until re-stopped, reachable under default strategy when a parent stops itself then fails). Created stopping actors balance suspends via `fault_resume` without restarting (emitting `DeadLetter(Resume)` for closed children, 0 → 1, matching Pekko v2.0.0). Re-sending `Terminate` to a stopping actor re-stops all children without adding suspend, so R4/R4G terminate child then parent (confirmed on Pekko v2.0.0; `SuppressedDeadLetter(Terminate)` 0 → 1 on double stop). Remaining paths: another `Recreate` re-undoing stop (upstream), `/user` stop undone relying on `stop_all` (#271), silent drop for removed entries (#444), missing `Error` publish (#438) | #348 | Divergence queue (`work/design-queue.md` 6c) | closed |
```

Updated cross-references in 11.12.3, 11.13.6, 11.13.8, and 11.13.23.

**Pre-existing gaps recorded during pre-merge review (outside #348)**:

- Added to differences table (`open`): silent drop when re-stopping removed child entry (#444), dropping remaining system
  messages on close mid-replay (#445, distinct from #323), missing `Debug` `"stopping"` log (#446, `FaultHandling.scala:206`)
- **P3 (`setFailed(self)` in `terminate`, `:205`)**: omitted in `handle_terminate` (unmeasured outside R3)
- **P5 (non-local children during abort, `:190-195`, and `RepointableRef` `:139-142`)**: no non-local children or
  `UnstartedCell` in fraktor; scope is local normal termination
### 11.14 Decisions for Stage 5 ([Issue #256](https://github.com/fraktor-io/fraktor-rs/issues/256))

#### 11.14.1 Discrepancies Between the Stage 5 Row and `main` (`main` `5cf96363a`, 2026-12-05)

The Stage 5 row in §6 assumes that mailbox executions can run concurrently after Stage 4. `main` is not structured that way.

| Item | Assumption in the Stage 5 row | `main` |
|:---|:---|:---|
| Entry point into the system | Borrows its own cell and short-locked shared tables | Every entry point acquires a single system-wide permit (`GatedExecutor`, `spin::Mutex`) via `Executor::lend` (69 sites). `receive` also runs inside the permit (`lend` from `run_until_idle`). Another thread panics immediately (D5, `execution_permit.qnt`) |
| Executor port | `TaskExecutor` (`execute`, `shutdown`) in kernel | port has only `WakeSignal`. kernel has only `ManualExecutor` |
| `Dispatchers` | Table mapping id to dispatcher | Table that only looks up id and kind. Holds no execution |
| Permit handling | Not stated in the row | Not yet decided what Stage 5 should do with it |
| Entry point for passing an execution context | Not in the row | The #267 design (PR #1212) deferred implementing the form passed as an `ActorSystemSetup` value to this stage |

#### 11.14.2 What Is Visible in Upstream

- `DispatcherActorsSpec`: A slow actor (50ms per message) must not block a fast actor. With throughput 5, turns rotate, so even serial execution is expected to pass (estimate; unmeasured)
- `DispatcherActorSpec`: The throughput case uses `fixed-pool-size = 1`, which is serial to begin with
- `PinnedActorSpec`: `tell` and `ask` only
- `ConsistencySpec`: Passes even without overlapping execution. Upstream has no public API to read "maximum concurrently executing mailboxes". Adding one would be a test-only API, so do not add it
- What is required is allowing calls into the system from another thread (without refusing) and having pool threads drive mailboxes

#### 11.14.3 Split Plan (Owner Decision, 2026-12-05)

| Stage | Issue | Contents |
|:---|:---|:---|
| 5a | #256 | Allow the permit to wait. `DispatcherExecutor` in port; `ThreadPoolExecutor`, Pinned, thread naming, and `scaled_pool_size` in adaptor-std; `Dispatchers` registry and per-dispatcher execution; rejection handling (I15); execution context entry point corresponding to `BootstrapSetup`. Mailbox execution is driven one at a time by pool threads acquiring the permit |
| 5b | #1223 | `BlockingBoundedQueue` (`pushTimeOut > 0`), §11.8 L2, and actor-level tests when a bounded queue is full |
| 5c | #1224 | Remove the permit and run mailbox executions concurrently. Inventory of `ExecutorState` and a spec replacing `execution_permit.qnt` |
| Separate | #1225 | Atomicity of `EventStream` configuration operations |
| Separate | #1226 | Schedule `ReceiveTimeout` and FSM timers via the Scheduler port |

Stage 5a is stacked on `main` after merging #1191 (the path that tells `StopChild` to the guardian without acquiring the permit on the sender's thread) (Operations, 2026-12-05).

Conditions attached by the owner to 5a (2026-12-05):

1. Making the permit wait must not turn an immediate panic into a deadlock. Verify via MBT (invariants, Rust replay, and negative controls) that waiting while holding a permit never occurs (11.14.5). What MBT verifies is waiting entered by the system library itself (waiting between permits, and library-internal sleeps such as `await_envelope`). Waits entered by user code inside `receive` (latches, blocking ask) are invisible to the library and are recorded under "Remaining differences" below
2. Record 5a's serial execution in `docs/pekko-differences.md` as a temporary divergence in concurrency from upstream, referencing #1224. Do not count it as ported in the ledger
3. Actually port upstream's `DispatcherActorsSpec` and `ConsistencySpec` in 5a and verify they pass even under serial execution. If they do not pass, there is an observable semantic difference, so stop and escalate to Operations
Do not add "maximum concurrently executing mailboxes" (11.14.2). Mark §7.5 S1–S7 and P1–P3 as unmeasured while local Rust builds are halted.

#### 11.14.4 Shape of 5a

**Execution context entry point (#267 Question 1)**: Upstream provides `BootstrapSetup.defaultExecutionContext: Option[ExecutionContext]` (`ActorSystem.scala:154-163`); when supplied, the default dispatcher drives mailboxes with it (`DefaultExecutorServiceConfigurator` in `AbstractDispatcher.scala:597-622`). The fraktor type corresponding to `ExecutionContext` is the already-public `kernel::scheduler::TaskExecutor` (`execute(Box<dyn FnOnce() + Send>)`). Add a 1:1 `BootstrapSetup` (`default_execution_context: Option<Arc<dyn TaskExecutor>>`) as a `Setup` and pass it through `ActorSystemSetup`. When omitted (the default of `ActorSystem::new`), keep the current manually driven dispatcher.

**Dispatcher executor**: Upstream's dispatcher holds an `ExecutorService`, whose `execute` can refuse with `RejectedExecutionException` (`Dispatcher.scala:146-172`). The public `TaskExecutor::execute` could not return a rejection when this was designed; since #3040 it returns `Result<(), ExecutionFailure>` as well. Beside it, add `DispatcherExecutor` (`execute(task) -> Result<(), RejectedExecution>`, `shutdown`) to port. Because a `…Service` suffix hits syn-check's `ambiguous-suffix`, do not use Java's `ExecutorService` name. The wrapper around `TaskExecutor` passes on what `execute` returns (as `ec.execute(command)` throws to its caller upstream).

| Location | Type | Contents |
|:---|:---|:---|
| port (crate root) | trait `DispatcherExecutor`, `Runnable`, and `RejectedExecution` | `execute`, `offer`, `shutdown`. Plays the role of Java's `ExecutorService`, `Runnable`, and `RejectedExecutionException`. A refusal returns the task and may say why (#2480) |
| kernel `dispatch` | `MessageDispatcher`'s `register_for_execution` | After `canBeScheduledForExecution` and `setAsScheduled`, calls `execute`. On rejection, retries once; if rejected again, calls `set_as_idle`, publishes `Error` (`"registerForExecution was rejected twice!"`) to the event stream, and returns an error to the caller. §3.5 and I15 |
| kernel `dispatch` | `Dispatchers` | Add registration from id to dispatcher (executor, throughput, and deadline) to the existing lookup-only table. Row in §3.2 table |
| adaptor-std | `ThreadPoolExecutor` | Up to N threads, which start with the tasks and end while they are idle ([#2399](https://github.com/fraktor-io/fraktor-rs/issues/2399)). One queue, a `Mutex`, and a `Condvar`. Thread names are `<system-name>-<dispatcher-id>-<number>` |
| adaptor-std | `scaled_pool_size(min, factor, max)` | Same formula as `ThreadPoolConfig.scaledPoolSize` |
| adaptor-std | Pinned | 1 thread, throughput `u32::MAX`. Refuses registrations from non-owners (`PinnedDispatcher.scala`) |

**Making the permit wait**: Pool threads acquire the system permit for the duration of one mailbox run. Keep the permit as the current `spin::Mutex` `try_lock`, and branch on whether to wait when acquisition fails based on the system's execution setup.

- System without an execution context (`ActorSystem::new`, `no_std`): As today, immediately refuse another thread with a panic (D5). Existing `already borrowed` tests continue to pass as-is
- System with an execution context: Wait for the permit to be released using port's `WakeSignal`. The caller releasing the permit calls `notify`. kernel never blocks itself; what waits is the signal supplied by the adaptor

**Deadlock freedom when waiting for the permit (W1–W3)**:

| No. | Possible deadlock | Rule |
|:---|:---|:---|
| W1 | Cross-system nesting: thread A holds system 1's permit while waiting for system 2, and thread B holds system 2's permit while waiting for system 1 | Only a thread holding no system permit may wait. If it holds even one, refuse immediately as today. Holding status is checked by looking up each gate's `holder` (execution context ID) in a static kernel table counting held permits |
| W2 | Same-thread reentrancy | As today, identified via `holder` and reused. Never waits |
| W3 | Holding the permit, acquiring another lock (§3.2 locks 1–4), then trying to acquire the permit | The permit is level 0 (outermost) in §3.2's lock order. Never re-enters the system inside `LockCell::with` (I16), so this cannot happen |

By W1, a waiting thread holds nothing, so no cycle can form in the wait-for graph.

**Remaining differences (recorded as temporary in `docs/pekko-differences.md`)**: Waits entered by user code inside `receive` still hold the permit in 5a. Stage 5c (#1224) removes the permit and fixes this. Upstream runs distinct actors concurrently, so none of these block.

- A wait that can only be unblocked when another thread calls into the system (such as a user latch): previously the other thread panicked; in 5a it remains blocked
- Blocking `ask` to an actor in the same system: `WaitDrivers` drives the system on the waiting thread only when that thread is registered via `attach_wait_driver`. Pool threads are not registered (Operations confirmation, 2026-12-05: in a pooled system, blocking waits do not drive the system; introduced in 5a-2). Consequently, an `ask` inside a pool thread's `receive` cannot receive a reply before timeout because the responder's mailbox cannot acquire the permit. In upstream, the responder runs on another thread

#### 11.14.5 Quint and MBT for 5a

- Add a `wait` step and a waiting-thread map `waiting: int -> int` to `execution_permit.qnt`. Invariants are `waiterHoldsNothing` (a waiting thread holds no system permit) and `noWaitCycle` (the wait-for graph has no cycle). The negative control lets a thread wait while holding a permit, violating `noWaitCycle` in 4 steps with 2 threads and 2 systems
- Include library-internal sleeps in the same model (11.14.3 Condition 1). Currently `ActorSystem::await_envelope` waits for arrival inside `Executor::lend`, i.e., while holding the permit. Add `sleep` (sleeping while awaiting arrival) and `wake` (waking on arrival). Arrival is delivered by a pool thread that acquires the permit to drive mailboxes. Extend `waiterHoldsNothing` to sleeping threads as well. Add an edge in the wait-for graph from a sleeping thread to the thread delivering the arrival. The negative control is the current behavior of sleeping while holding the permit, which violates `noWaitCycle` with 2 threads (the sleeper waits for arrival while the pool thread waits for the permit). Rust replay verifies that `await_envelope` releases the permit before sleeping
- Verify with `run` that systems without an execution context never enter `wait` and stay `REFUSED`
- Rust replay extends the existing `execution_permit_mbt_test.rs` (and `tools/no-std-reentry-verify`) and rejects the broken variants
- Add `reject` and I15 (if rejected and the retry is also rejected, the scheduled bit is cleared) to `mailbox_scheduling.qnt`. The negative control leaves the bit set. Rust replay extends `mailbox_scheduling_mbt_test.rs`

#### 11.14.6 Wiring Shape of 5a-2 (Upstream Correspondence)

| Upstream | Shape in 5a-2 |
|:---|:---|
| `Dispatcher.registerForExecution` (`Dispatcher.scala:146-172`) | `MailboxRun::hand_over` gives the mailbox to `DispatcherExecutor::execute` when its dispatcher has an executor, and to the queue of `ManualExecutor` otherwise. Since #101 the mailbox keeps the executor and the system (`ExecutorLink`), and only a refusal asks the dispatcher again. The task holds a `Weak` reference to the system gate, waits for and acquires the permit, and runs one turn via the existing `run_task`. If rejected, retry once; if rejected again, call `set_as_idle`, publish `Error` (`"registerForExecution was rejected twice!"`) to the event stream, and drop the run (returning the reservation count as well) |
| `MailboxRun`'s `Again` | On a pool, `ExecutorLink::hand_over` gives it to the executor again (#101). Otherwise it goes through `ManualExecutor::submit_queued` |
| `Dispatchers.registerConfigurator` (`Dispatchers.scala`) | Register per-id executor construction (fixed count, the 3 values of `scaled_pool_size`, or Pinned), throughput, and deadline via methods on `Dispatchers`. Do not add fields to `DispatcherConfig` (11.14.4) |
| `BootstrapSetup.defaultExecutionContext` | Used as the default dispatcher's executor |
| `MonitorableThreadFactory` naming | Pass `<system-name>-<dispatcher-id>` to `ThreadPoolExecutor::new` |

Even in a pooled system, `ManualExecutor`'s queue is used for non-Run work (envelopes arriving from boundaries, `/user` turns, continuations of debug publishing). When that queue becomes non-empty, submit one task to the default dispatcher's executor that acquires the permit and drains the queue until empty (guarded by a flag so duplicate tasks are not submitted).

In a pooled system, "reserved termination" that currently waits on `manual.is_empty()` also counts runs handed to pools. Counting uses the existing `ReservationTracker` (number of live runs), which stays incremented until `MailboxRun` is dropped.

Blocking waits (`WaitDrivers`) do not drive the system in a pooled system; they only wait (Operations confirmation, 2026-12-05; upstream's `Await.result` likewise never drives the system on the caller's thread).

#### 11.14.7 Changes in 5a-2a Relative to 11.14.4 (2026-12-06)

Split 5a-2 into two PRs (Operations, 2026-12-06). 5a-2a covers the permit-waiting gate and its Quint/MBT. 5a-2b covers dispatching Runs to `DispatcherExecutor`, I15, `Dispatchers` registration, Pinned, thread naming, and `BootstrapSetup`. `reject` and I15 in `mailbox_scheduling.qnt` were moved to 5a-2b to keep them 1:1 with Rust replay.

11.14.4 specified that systems "given an execution context" wait for the permit. Because the execution context API (`BootstrapSetup`) lands in 5a-2b, 5a-2a decides whether to wait using a different setup value.

| 11.14.4 | 5a-2a | Reason for change |
|:---|:---|:---|
| Systems given an execution context (`BootstrapSetup.default_execution_context`) wait | Systems with `DispatcherPrerequisites` in setup wait | What kernel needs in order to wait is a factory for creating signals to sleep waiting threads. The execution context API does not play that role. Upstream's `DispatcherPrerequisites` (`AbstractDispatcher.scala`) passes platform values like `ThreadFactory` to dispatchers, which is a close match. In 5a-2b, whether executors are also passed through this value is decided |
| Wait with port's `WakeSignal` | Add `WakeSignalFactory` (creates one `WakeSignal` per waiting thread) to port, and `CondvarSignalFactory` to adaptor-std | Multiple threads can wait on one system. Sharing a single signal cannot wake the specific thread handed the permit. Waiting order is FIFO; the caller releasing the permit hands it to the head waiter and wakes only that signal |
| `await_envelope` releases the permit before sleeping | `GatedExecutor::sleep_released`. Only inside a permit-acquiring call (not inside a reentrant reuse) and when holding no other waiting system's permit, release and sleep; on wake, join the back of the FIFO queue to reacquire | Releasing during reentrant reuse would give up a permit that an outer call still expects to hold. Waiting to reacquire while holding another permit would violate W1 |

Public API changes:

- `fraktor-actor-port`: trait `WakeSignalFactory`
- `fraktor-actor-adaptor-std`: `CondvarSignalFactory`
- `fraktor-actor-kernel`: `kernel::dispatch::DispatcherPrerequisites` (`Setup`)

The new steps in `execution_permit.qnt` (`WAITING` result of `wait`, `HANDED` handoff, `sleep` and `wake`) are replayed by `execution_permit_mbt_test.rs` against the real `GatedExecutor`. The three negative controls — waiting while holding a permit (`waits-while-holding`), leaving a released permit free for a later arrival to barge in (`leave-barges`), and sleeping while holding a permit (`sleeps-holding`) — are all rejected by replay at the first diverging step.

For Apalache verification of `execution_permit.qnt` (`quint-verify.json`), adding wait and sleep steps enlarged the state space so 5 steps in PR checks no longer fit in 60 seconds (~390 seconds locally, up from 20 seconds before). With 2 threads, at most 1 thread can wait on a given system (the holder never waits on its own system), so the wait queue was represented as a single slot (`waiters: int -> int`) and `unwindAll`'s handoff target was changed from a set fold to a direct lookup in `waiting` (semantically identical). Even then, 5 steps took ~190 seconds, so PR verification was set to 4 steps / 90 seconds and full verification to 5 steps / 300 seconds (~36 seconds for 4 steps). W1 violation (waiting while holding a permit across 2 threads and 2 systems) occurs in 4 steps and sleep violation occurs in 3 steps, so negative-control depth fits within 4 steps. Deeper paths are covered by `quint run` random replay (100 traces × 30 steps) in MBT.

Two fixes to `await_envelope` sleeping (PR #1376 review):

- On boundaries without arrival notification (`ArrivalNotice`), poll the boundary once for `POLL_SLICE` (1 ms) while holding the permit, and on each poll call `sleep_released` with duration 0 to hand the permit to any waiting caller. Draining from the boundary after releasing the permit would let another caller pop a later envelope from the same boundary and deliver it first before the earlier envelope is enqueued, breaking same-sender-to-same-recipient ordering (I9). When a clock is present, measure elapsed wait time with the clock, including time spent reacquiring the permit
- In permit-waiting systems, cap a single sleep on arrival notification at 10 ms (`SHARED_ARRIVAL_SLICE`). Because there is only one notification flag, when one of multiple concurrently sleeping callers consumes the flag, the others would keep sleeping without receiving a notice. Sleeping in short slices ensures they recheck for work

#### 11.14.8 Shape of 5a-2b (2026-12-06)

| Location | Type / API | Contents (upstream) |
|:---|:---|:---|
| port | trait `DispatcherExecutorFactory` (`create(name) -> Box<dyn DispatcherExecutor>`) | `ExecutorServiceFactoryProvider`. kernel cannot spawn std threads and the thread name (`<system-name>-<dispatcher-id>`) is determined when creating the system, so kernel receives a factory |
| adaptor-std | `ThreadPoolExecutorFactory` (fixed thread count) | `ThreadPoolExecutorConfigurator` (`fixed-pool-size`). Thread count may be computed via `scaled_pool_size` |
| kernel `dispatch` | `Dispatchers::with_executor(id, factory, throughput)`, `with_pinned(id, factory)` | `registerConfigurator`. Do not add fields to `DispatcherConfig`. Pinned uses throughput `u32::MAX`, creates one executor per actor, and shuts it down when the mailbox closes (`PinnedDispatcher`) |
| kernel `setup` | `BootstrapSetup` (`with_default_execution_context`) | `BootstrapSetup.defaultExecutionContext`. When supplied, the default dispatcher drives mailboxes with it (never rejects; throughput is 5 from `reference.conf`) |
| kernel `dispatch` | `DispatcherPool` (placed in `ManualExecutor`) | "Tickets" below |

> Changed by [#105](issue-105-direct-hand-over.md): while the system runs, the run of a mailbox waits in the mailbox, and the executor gets that mailbox. Only work of no mailbox, hand-driven systems, and the end of the system still use the queue described here.

**Driving with tickets**: Upstream passes the mailbox itself to the executor (`Dispatcher.registerForExecution`). Because 5a keeps the permit, tasks remain in `ManualExecutor`'s queue, preserving all existing queue-ordering rules (`/user` turns, `UserGuardianFailure`'s `after_run`, `prioritize_run`, `take_runs_of` for closed mailboxes, `close` on shutdown, `is_empty` for reserved termination). A caller pushing a task to the queue submits one "ticket" to that task's dispatcher executor. A ticket holds a `Weak` reference to the system gate, waits for and acquires the permit, and runs the first runnable task belonging to that dispatcher. A ticket that finds no runnable task is a no-op. When the queue transitions from "not runnable" to "runnable" (such as when a `/user` turn finishes), tickets are re-submitted to each dispatcher with remaining work. Extra tickets are harmless.

- Run tasks belong to the mailbox's dispatcher; all other tasks (envelopes from boundaries, etc.) belong to the default dispatcher. In systems where the default dispatcher has no executor, non-Run tasks are driven manually as today
- Manual callers (`run_until_idle`, `run_one`, and `await_envelope`'s "is there work?" check) inspect only tasks without an executor. Running an executor-backed task on the caller's thread would change the thread name. Waiting callers release the permit and sleep via `sleep_released` (11.14.7)
- Shutdown-time drivers (`drive_termination_hooks`, `drive_branch`, `deliver_pending_notices`) finish synchronously while holding the permit, so they run any task (`pop_any`)
- System shutdown (`close`) shuts down all executors. Already-queued tickets may run, but the queue is closed so they do nothing
- If an executor rejects a ticket, retry once; if rejected again, remove that mailbox's Run from the queue and, only if removal succeeded, clear the scheduled bit and publish `Error` (`"registerForExecution was rejected twice!"`, source `org.apache.pekko.dispatch.Dispatcher`) to the event stream (I15). Failure to remove means a spare ticket already ran it, and that run clears the bit. Nothing is published once the mailbox or the queue has closed, because the ticket has nothing left to run (upstream offers no closed mailbox to an executor, `Mailbox.scala:255-260`, [Issue #2628](https://github.com/fraktor-io/fraktor-rs/issues/2628)). The refused caller looks after the end of the system in every case, because its ticket may have been the last thing that would (`dispatcher_direct_run_impl.qnt`)

A system with executors requires a permit-waiting gate (11.14.7). A setup that registers an executor without `DispatcherPrerequisites` panics when constructing the system (`with_setup` returns `Self` and has no fallible return).

**Quint and MBT**: `shutdownPool` and rejected reservations (I15) in `mailbox_scheduling.qnt` are replayed by `mailbox_scheduling_mbt_test.rs` against the real `Mailbox`, `ManualExecutor`, and `DispatcherPool`. A run that wins reservation is pushed to the real queue; when real ticket submission is rejected, it executes the real path that removes the run from the queue and clears the bit. The negative control leaves the bit set on rejection (`reject-keeps-scheduled`).

**Verification with upstream Specs (11.14.3 Condition 3)**: Ported and passed `ConsistencySpec` (`consistency-dispatcher`, throughput 1, `scaled_pool_size(1, 1.5, 2000)` threads) and `DispatcherActorsSpec` (default dispatcher, throughput 5) under serial execution. No observable semantic differences were found.

Rules added during 5a-2b review (PR #1508):

- One ticket per task, matching upstream's `registerForExecution` calling `execute` per task. A ticket that finds no runnable work (e.g., the next turn while a `/user` turn is running) is banked on that dispatcher and re-submitted when the queue state changes (turn end, run return, task enqueue). Tasks pushed via `enqueue_user_failure` also submit tickets
- Addressed envelopes arriving from a boundary dispatch their run to the recipient mailbox's executor if it has one, rather than running on the caller's thread
- Callers move envelopes from the boundary into the queue one at a time, so that the envelopes keep their order. A caller's turn covers the poll and the push, and nothing else. It submits the ticket or raises the wake signal, reports a rejection, and drops an envelope that the closed queue has refused after its turn, because the executor, the signal, a subscriber, or a `Drop` may wait for a thread that waits for its turn ([Issue #2628](https://github.com/fraktor-io/fraktor-rs/issues/2628), `boundary_turn.qnt`)
- Capacity-configured internal actors (the default dead letter listener) also run on the default dispatcher's executor
- When `BootstrapSetup`'s execution context runs tasks synchronously on the caller's thread, a run submitting the next run from inside would deepen the call stack, so each caller hands over what it submits from inside in a loop of its own (corresponding to the thread-local batch of upstream's `BatchingExecutor`, `BatchingExecutor.scala:67-75`). One loop for the whole system would leave a message to whichever thread is in the loop, and that thread may be blocked inside an actor (#2992)
- A rejection met while another one is being reported on the same context goes to the standard output instead of the event stream (reentrancy guard in `DispatcherPool::publish_once`, corresponding to upstream's `DispatchFailureReporting`, #2398)
- When the rejected ticket was for a message or a system message sent to an actor, a second `Error` (`"swallowing exception during message send"`) names the receiving actor, as upstream's `Dispatch.handleException` does. (#2398)
- When the rejected ticket was for the run reserved at the end of another run, the second `Error` is `"Uncaught error from thread [<thread name>]"` from the log source of the system. No sender waits there, so in upstream the rejection leaves `Mailbox.run` (`Mailbox.scala:262-272`) and reaches the uncaught exception handler of the thread (`ForkJoinExecutorConfigurator.scala:82-96`, `ActorSystem.scala:875-880`). The brackets are empty on a host that cannot name its threads (#2398)
- When the rejected ticket was for the start of an actor, only the first `Error` is published. Upstream also fails the code that starts the actor: the caller of `context.actorOf`, or the guardian after `system.actorOf`. This is not done yet (#2483)
- Pinned executors are created with 1 thread (`DispatcherExecutorFactory::create_pinned`, corresponding to upstream's `PinnedDispatcher` setting `corePoolSize` and `maxPoolSize` to 1). Also stop the executor on failure before mailbox creation and for discarded routee mailboxes that are never registered in the table

#### 11.14.9 Shutdown Scheduling and Executor Recreation ([Issue #1513](https://github.com/fraktor-io/fraktor-rs/issues/1513), 2026-12-10)

Implements §4.3 T9–T11. Upstream references are `AbstractDispatcher.scala:196-305` (inhabitant count, `ifSensibleToDoSoThenScheduleShutdown`, `shutdownAction`), `Dispatcher.scala:52-56, 103-113, 146-150` (`LazyExecutorServiceDelegate`, `executeTask`, `shutdown`), and `reference.conf:617-618` (`shutdown-timeout = 1s`).

| Location | Type / API | Contents (upstream) |
|:---|:---|:---|
| kernel-domain `dispatch` | `DispatcherLifecycle`, `ShutdownSchedule`, `LifecycleStep` | Pure state machine over inhabitant count, UNSCHEDULED / SCHEDULED / RESCHEDULED, and executor presence. Returns the actions kernel must perform outside the lock on each step (schedule, shutdown, create) |
| kernel `dispatch` | `LazyDispatcherExecutor` | `Dispatcher` and `LazyExecutorServiceDelegate`. Takes decisions under the lock via the domain type above, and performs create, stop, and schedule outside the lock |
| kernel `dispatch` | `PoolAttachment` | Inhabitant lifetime from mailbox creation until close (or drop) (`attach` / `detach`) |
| kernel `dispatch` | `Dispatchers::with_shutdown_timeout`, `shutdown_timeout_of`, `DEFAULT_SHUTDOWN_TIMEOUT` | Per-dispatcher `shutdown-timeout`. Missing dispatchers fall back to the default dispatcher's value, and if absent, 1 second (upstream config falls back to `default-dispatcher`) |

Decisions:

- **Inhabitants**: Mailboxes on a shared pool slot (from creation until close) and `execute_default` / system `execution_context` tasks (from submission until completion or drop). Mailbox run tickets are not counted (upstream's `registerForExecution` does not count them either)
- **System holds 1 inhabitant on the default slot**: Guardian turns run on the default slot and have no mailbox. In upstream, guardian actors are attached to the default dispatcher so it stays alive while the system runs. To match, the system acquires 1 inhabitant on the default slot when creating the pool and releases it on system shutdown (`DispatcherPool::shutdown`)
- **Executor is created when the first inhabitant needs it**: Upstream's delegate is lazy, so unused dispatchers hold no threads. Do not create executors at system startup
- **At most one executor is created per generation**: The call that claims creation invokes the factory outside the lock. Waiting callers recheck whether a usable executor exists once creation finishes or the generation changes
- **Shutdown during creation**: Increment the generation when the last inhabitant leaves and when the system shuts down. Register the created executor only if the generation still matches the one when creation started. Stop any executor that fails registration outside the lock. After system shutdown, newly accepted work is `execution_context` tasks
- **Panic during creation**: Clear the creation reservation and wake waiting callers. Reclaim any unsubmitted run and return the mailbox to idle. If another ticket already took the run, return a ticket to the same slot
- **When scheduling is rejected**: If the scheduler is closed or missing, stop the uninhabited executor immediately. A `shutdown-timeout` exceeding the scheduler's upper limit is a configuration error at system startup
- **When a scheduled shutdown is dropped without executing**: Treat it the same as rejection (`Drop` on `ShutdownTimer`) so no dispatcher is left unstopped waiting on a lost schedule (Rust-specific "unrun Drop")
- **System shutdown**: Closing the scheduler runs pending shutdowns (`TaskRunOnClose`), and as mailboxes close and inhabitants leave, scheduling is rejected and executors stop immediately. Then `DispatcherPool::shutdown` releases the default slot's inhabitant and stops any remaining executors (T7). Tasks submitted to `execution_context` after shutdown recreate the executor, and on completion scheduling is rejected so it stops immediately (`DispatcherShutdownSpec`)
- **Driving the scheduler**: Uses a dedicated wait signal. Uses `DispatcherPrerequisites`'s factory when present. In `ActorSystem::new` using `ChannelBoundary`, uses the platform clock and thread and obtains a wait signal from the execution host. Calling `set_clock` on this path switches to manually advancing the wheel in `run_one` and `run_until_idle`. Threadless systems advance manually in the same way
- **Pinned**: Per-actor executors stop when the mailbox closes (#1565). When the default dispatcher is Pinned, the executor for non-mailbox work stops at system shutdown (#1566)
- **Fix to `dispatcher_execution_context.qnt`**: The run where a post-shutdown task was rejected twice (`shutdownCausesDoubleRejectionTest`) differed from upstream. Replaced with a run that recreates and executes (`shutdownRecreatesExecutorTest`)

**Formal verification**: `crates/actor/kernel/specs/impl/dispatcher_lifecycle_impl.qnt` defines the relationship between shutdown scheduling and inhabitants, and `tools/lean/product/DispatcherLifecycle` proves correspondence with Rust state transitions and invariants. MBT replays 8 traces against real executors and the real scheduler, including comparing schedule counts and shutdown counts when going idle again after the scheduler is dropped. The three negative controls are `noRecreate`, `ignoreInhabitants`, and `forgetSchedule`.

### 11.15 Landing Stage 7b Dispatch Ahead of Stage 6 ([Issue #259](https://github.com/fraktor-io/fraktor-rs/issues/259))

By owner approval (2026-12-07, approved), land only CallingThread dispatch from Stage 7b ahead of Stage 6 (#257). Lifecycle (inhabitant count, automatic shutdown, recreation, stopping on system shutdown) stays in #257. No separate independent reviewer is assigned (Owner, 2026-12-03); instead, write the Quint verification below. Spec: `crates/actor/kernel/specs/impl/calling_thread_dispatch_impl.qnt`.

#### Dispatch Does Not Depend on Lifecycle

None of the lifecycle entry points of upstream's `CallingThreadDispatcher` (Pekko v2.0.0 `testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala`) participate in dispatch:

- `shutdown(): Unit = {}` (:172): No-op. `shutdownTimeout` (:181) is never read anywhere.
- `registerForExecution` always returns `false` (:176-179): Never schedules onto a thread pool. Stage 6's inhabitant count and automatic shutdown count reservations, so they do not run for CallingThread.
- `register` (:183-191) calls `runQueue` after `super.register`. It only processes the creation system message on the creating thread, which is the dispatch path below itself.
- `unregister` (:193-200) removes from the per-thread queue table (`CallingThreadDispatcherQueues`, :53-134). fraktor does not split queues per thread (table below), so there is nothing to remove.

#### Three Upstream Scenarios and fraktor's Shape

| Scenario | Upstream | fraktor (#259) |
| --- | --- | --- |
| 1 Process on the sender's thread | `dispatch` (:232-246) enqueues and, unless suspended by `suspendSwitch.fold`, calls `runQueue` (:258-338). `process` (:279-306) processes all system messages (:282) and then regular messages one by one until the queue is empty (throughput is 0, :174) | CallingThread mailbox's `schedule`, on winning reservation, instead of pushing `ManualTask::Run`, acquires the system execution permit on the sender's thread (reusing it if already held by an outer frame) and drives the run to completion in place. One run processes until empty or suspended |
| 1' `tell` arriving from another thread | If the actor is being processed on another thread, waits with `ctdLock.tryLock(50ms)` before driving (:310-336). If not being processed, the arriving thread drives it itself | If the permit is free, the arriving thread drives it itself (same as upstream). If another thread holds the permit, do not wait; push `ManualTask::Run` and return, and the permit-holding thread drives it later. Waiting would deadlock with a relay actor that joins the arriving thread (#1257). Entering the system causes the #1257 failure. **Only this case differs from upstream** ("Remaining divergences" below) |
| 2 Reentrancy during processing | If the same thread is already driving (`ctdLock.isHeldByCurrentThread`, :310), only enqueue and process after the outer receive returns (class doc, :140-161) | Because the active run holds the mailbox's scheduled bit, a reentrant send loses reservation and only enqueues, and the outer run picks it up after returning from receive. No per-thread marker is needed (§3.2 revision) |
| 3 `tell` to a suspended actor | If `suspendSwitch` is set, only enqueue (:236-242). `resume` (:209-221) gathers other threads' queues (:214) and drives them on the resuming thread | `suspend` and `resume` arrive as system messages. A suspended mailbox cannot be reserved, so sends only enqueue. The thread sending `resume` drives the run (via Scenario 1's path) and processes the queued messages |

Per-thread queues (`CallingThreadMailbox.q`, :356-362; `gatherFromAllOtherQueues`, :117-133) are not ported. A fraktor mailbox has a single queue; regardless of which thread enqueues, the same run drains it. Upstream splits per thread to confine processing per thread, and `gather` merges them back on `resume`. With a single queue, same-sender ordering is preserved and nothing needs to be merged on `resume`.

#### What Is Ported in This Stage vs. Left to #257

| Ported (#259) | Left to #257 |
| --- | --- |
| Dispatch for Scenarios 1, 1', 2, and 3. Creation processing in `register` (occurs via Scenario 1's path) | Dispatcher inhabitant count, automatic shutdown, recreation, and stopping on system shutdown. CallingThread is a no-op for these (:172, :176-179), so landing #257 does not change dispatch behavior. Landed with `CallingThreadDispatcherModelSpec`: only `shutdown` is a no-op upstream, while `register` (:184), `detach` and `executeTask` keep the inhabitant count and the shutdown schedule of `MessageDispatcher` (`AbstractDispatcher.scala:196-305`), so the dispatcher uses the same `LazyDispatcherExecutor` with an executor that runs each task on its caller |
| Place testkit's test actor (#1213), `TestActorRef`, and `TestFsmRef` on the CallingThread dispatcher | `CallingThreadDispatcherModelSpec` (shared `ActorModelSpec` cases; requires hooks counting dispatcher stops and registers, §8 table). Ported: `Dispatchers::with_interceptor` takes a CallingThread dispatcher |

#### Waiting While Another Thread's CallingThread Run Holds the Permit (Operations Decision, Option A)

When another thread drove the system while a sender thread held the permit to execute a CallingThread run, systems without `DispatcherPrerequisites` panicked with `"already borrowed"` in `Executor::lend` (demonstrated by `crates/actor/bundle/tests/calling_thread_drive_test.rs`). Upstream waits on the per-actor lock (`ctdLock`, :310-336), so threads driving other work do not fail.

- `Executor::try_lend_calling_thread` marks a CallingThread run that newly acquires the permit via `GatedExecutor::enter_calling_thread_run`. The mark outlives the permit, so when the mark is cleared, the permit has already been returned.
- In non-waiting systems, `take_permit` waits until the permit is free only while the mark is set (`take_refusing_permit`). Only calls in a named context holding no other waited-for permit may wait (W1). A context holding a marked run is counted in `WAITING_HOLDS` as holding a waited-for permit, so it is refused without waiting on other systems. Same-thread reentrancy and unmarked concurrent access are still caught as `"already borrowed"` as before (`kernel/sync.rs` is unchanged).
- Deadlock freedom: There is no kernel path where the permit holder (the sender thread's run) waits for progress from the waiting thread. Calls into the system inside the run share the same context and reuse the permit, and cross-system marked runs refuse each other under W1. If user receive logic waits for the waiting thread's next step, they deadlock, which matches waiting for the next step of a thread blocked on `ctdLock` in upstream.
- Specification: Added `ctOwner` (owner of the marked run) and `callCallingThread` to `crates/actor/bundle/specs/execution_permit.qnt`, with invariants that calls during a marked run wait (`callingThreadRunIsWaitedFor`), the mark owner holds the permit (`ctOwnerHolds`), and no wait cycle exists (extending existing `noWaitCycle` and `waiterHoldsNothing` to marked permits). Negative controls — refusing without checking the mark (`refuses-calling-thread-waiter`) and the marked run leaving the permit free instead of handing it to a waiter (`calling-thread-run-leaves-it-free`) — are rejected by kernel MBT replay (`execution_permit_mbt_test.rs`).
- Waiting waits on the system-wide permit, differing from upstream waiting only on that actor. This is included in the #1831 entry (reverted in #1224).
- The permit acquired by a marked run is counted once (`ctOwner` is one per system). In non-waiting systems the mark counts as 1 in `WAITING_HOLDS`; in waiting systems the permit itself counts and the mark does not. Counting the mark as well would treat the thread as holding 2 permits on the same system, causing `sleep_released` to sleep without releasing the permit (PR #1980 review; covered by `a_calling_thread_run_that_sleeps_gives_the_permit_to_a_waiter` in `gated_executor_test.rs` and `calling_thread_run_sleep_matches_quint` replaying a pinned `stepCallingThreadSleep` trace from `execution_permit.qnt`, since random traces rarely hit this sequence).
- When a waiter fails to acquire the permit, it compares the mark count and mark entry count (`calling_thread_entries`) before and after the attempt, panicking with `"already borrowed"` only when no mark is active and the count did not change. Because the mark is held from before permit acquisition until after release, the waiter keeps waiting across back-to-back marked runs (`a_driver_keeps_waiting_while_calling_thread_runs_follow_each_other`). Waiter count is decremented only after acquiring the permit.

#### Remaining Divergences (Recorded in `docs/pekko-differences.md`)

- Scenario 1': A `tell` arriving while another thread holds the permit is not processed on the arriving thread; it is enqueued and driven by the next thread driving the system. Upstream waits on `ctdLock` and processes on the sending thread (:144-150, :310-330). Even when the permit is held by a CallingThread run on the sending thread itself, that run drives only its own mailbox. An actor left with a deferred reservation by this deferral is also not driven on the resuming thread on `resume` after `suspend`, remaining until the next drive (upstream runs it on the resuming thread, :152-160; spec `resumeAfterDeferralWaitsForADriveTest`). During creation of a CallingThread test actor, all CallingThread runs in the system are held until creation finishes, so a send to another CallingThread actor mid-creation returns before receive (upstream's `dispatch` runs on the sending thread, :232-246). All three stem from the single-permit-per-system ownership decision (`docs/guides/porting-rules.md`) and #1257. Tracked in #1831 with an entry added in #259's implementation PR. Reverted in #1224 (#234 Stage 5c: removing the system permit). The corresponding node is not counted as ported in the ledger. No upstream Spec case observes this.
- Resolved: `CallingThreadDispatcherModelSpec` waited for #257's hooks and is now ported (`crates/actor/bundle/tests/calling_thread_dispatcher_model_spec.rs`).

#### Conditions for Closing Rows 103 and 186

- Row 103: `TestFSMRefSpec`'s "allow access to state data" (`TestFSMRefSpec.scala:38-40`) passes without `settle` after `tell` (Neon's RED, `allows_access_to_state_data` in `crates/actor-testkit/bundle/tests/test_fsm_ref_spec.rs`).
- Row 186: Place the test actor on the CallingThread dispatcher so `TestProbeSpec`'s "reply to futures" (:32-39), "reply to messages" (:41-48), and "properly send and reply to messages" (:50-57) pass with `expect_msg_within(0, ..)` without relying on timeout-driven settle. Verify that `AutoPilot` runs before `tell` returns via a test that reads `AutoPilot`'s side effect immediately after sending.
- In systems that do not define the testkit dispatcher (`pekko.test.calling-thread-dispatcher`) (`ActorSystem::new` without `FraktorSpec`), the test actor runs on the default dispatcher and timeout waits settle the system (the #1213 behavior). In upstream, testkit's `reference.conf` always defines this dispatcher, so `TestKit` cannot be used without it (`Dispatcher [pekko.test.calling-thread-dispatcher] not configured`). Supporting this case in fraktor is a compatible extension; behavior in systems that define the dispatcher matches upstream.
- When the mailbox queue panics during a run driven on the sender's thread, re-reservation during unwind enqueues instead of driving on the sender's thread (`submit_queued`); driving would re-enter the same `dequeue` during unwind (`calling_thread_unwind_test.rs`). Upstream's `runQueue` stops on failure and rethrows to the sender (:279-306). Runs held during test actor creation are likewise enqueued if creation unwinds, and on system shutdown `stop_all` collects and drops them outside the lock. Deciding whether to hold and appending a held run occur under the same lock as draining them.
- A CallingThread child created by a suspended parent has `Suspend` messages equal to the parent's suspend count enqueued behind `Create` before reservation (`Children.scala:339-349` suspends before `actor.start()`). Sending `Create` then `Suspend` would let the child run immediately on the sender's thread and process a self-sent message from `pre_start` before `Suspend` (`calling_thread_child_suspend_test.rs`; spec `noReceiveUnderAFailedParent` in `actor_termination.qnt`, negative control `NoSuspendInheritance`).
- Scenarios 2 and 3 are verified with real actors by testing that a self-sent message inside receive is processed after returning from receive, and that messages sent while suspended are processed on the thread sending `resume`. Scenario 1' is verified with the #1257 relay-actor shape, confirming the sender does not fail and the message is processed by the permit-holding thread's subsequent run.

#### Quint Verification (`calling_thread_dispatch.qnt`)

1. **Breaking the design breaks invariants.** Each error the design avoids is modeled as a mode, and a `run` demonstrates the violation one by one (15 passing in `quint test`).

   | mode | Error | Violated invariant | run |
   | --- | --- | --- | --- |
   | `AlwaysSubmit` | Send only enqueues and never drives even when the sender can (pre-#259 behavior) | `deferredOnlyWhenPermitTaken` | `bugAlwaysSubmitTest` |
   | `NestedRun` | Reentrant send drives the actor a second time inside receive | `echoAfterItsSender` | `bugNestedRunTest` |
   | `RunWhileSuspended` | Send while suspended drives the actor | `nothingWhileSuspended` | `bugRunWhileSuspendedTest` (Rust replay rejects at `finishRun`) |
   | `ResumeIdle` | `resume` does not drive queued messages (omits upstream :217-218) | `noStrandedMessages` | `bugResumeIdleTest` |
   | `SenderEnters` | A sender without the permit enters the system and fails (**reintroducing past bug #1257**) | `senderNeverFails` | `bugSenderEntersTest` |

2. **All transitions are reachable.** Counting `mbt::actionTaken` in `quint run --mbt --max-steps 12 --n-traces 3000`, every one of `holdPermit`, `releasePermit`, `send`, `drive`, `process`, `finishRun`, `suspend`, `resume`, and `idle` occurred more than 500 times (2026-12-07).
3. **Correspondence table between spec state/actions and production functions.**

   | Spec | Production (added/used in #259) |
   | --- | --- |
   | `outerHolder` | `GatedExecutor` permit holder (`Executor::lend`, `try_lend`, reuse by an outer-holding thread) |
   | `runner`, `scheduled` | Mailbox run and cell checkout, `MailboxStatus` scheduled bit (`Mailbox::try_schedule`) |
   | `submitted`, `drive` | Pushing `ManualTask::Run` to `ManualExecutor::submit`, and `run_one` / `run_until_idle` driving it |
   | `send` | `ActorRef::send_message` → `Mailbox::send` → `Mailbox::schedule`. Adds the CallingThread branch |
   | `process`, `finishRun` | Single `invoke` in a run, and `set_as_idle` |
   | `suspend`, `resume` | System messages `Suspend` and `Resume` (Scenario 3) |
   | `queue`, `processed` | Mailbox queue and receive order recorded by the replay test |
   | `senderFailed` | Sender thread panic (same as `senderFailed` in the #1257 replay) |

4. **Verification bounds and blind spots.** Zero violations in `quint verify --max-steps 8` and `quint run --max-steps 12 --max-samples 3000`. Two threads, up to 3 external sends. Not covered: 3 or more threads, bounded queue full, per-type system message ordering (covered by `mailbox_scheduling.qnt`), stop and closed mailboxes (`mailbox_close_drain.qnt`), and fairness of permit-waiting systems (#256's `take_permit`).
5. **Correspondence with upstream behavior (checking for spec gaps).** Every row in the "Three Upstream Scenarios" table above has at least one spec action and invariant: Scenario 1 has the driving branch of `send` plus `syncSendIsProcessed` (a synchronous send may return unprocessed only when it records a reason; added to `invariant` in PR #1980 review), `sendRunsOnTheSenderTest`, and `syncSendStoppedBySuspendTest`; sending while another thread is driving is `sendWhileAnotherThreadRunsTest` (stops mid-execution, so not replayed in Rust; covered by `calling_thread_drive_test` and `calling_thread_cross_thread_stress_test`); Scenario 1' has `holdPermit`, `deferredOnlyWhenPermitTaken`, and `sendFromAnotherThreadWhilePermitTakenTest`; Scenario 2 has echo in `process`, `echoAfterItsSender`, and `reentrantSendIsDeferredTest`; Scenario 3 has `suspend`, `resume`, `nothingWhileSuspended`, `noStrandedMessages`, and `suspendedSendRunsOnResumeTest`.
6. **Past bug injection.** Injected #1257 (a sender without the permit enters the system and fails) as `SenderEnters`, which violates `senderNeverFails` (table above).

#### Implementation Order and Overlapping PRs

The implementation touches `executor/executor_value.rs` (run-driving entry point) and `dispatch/mailbox.rs` (the `schedule` branch). Because #1820 (#256 Stage 5a-3) and #1741 (the #1286 stage) modify `executor_value.rs`, build on `main` after both merge. MBT replays `calling_thread_dispatch.qnt` runs with real actors and 2 threads, and includes in the same PR Rust replay rejecting the 5 negative-control modes above.

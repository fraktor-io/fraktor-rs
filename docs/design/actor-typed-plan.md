# actor-typed boundary assessment and porting plan

English | [日本語](./actor-typed-plan.ja.md)

Status: Option B (standalone crates `crates/actor-typed/kernel` and `crates/actor-typed-testkit/bundle`) is adopted, and implementation and spec porting are in progress. The parent issue is #1177. The rest of this document records the boundary survey and the porting plan for groups T0 through T9 and H as of the start baseline (`20fd58ffd545`).

Pinned revisions: fraktor-rs main `20fd58ffd545`, Pekko v2.0.0 `9fbd2283b1cf`, and the legacy implementation `j5ik2o/fraktor-rs` main `e4c0651b0e9b`.

## Purpose

The owner policy (2026-12-05) states that actor-typed should move forward once the boundary API specifications stabilize, following the same approach as the actor module. This document gathers the evidence needed to decide whether to start.

1. The list of classic surfaces that Pekko actor-typed depends on (§1)
2. The corresponding fraktor APIs and their stability (§2)
3. Options for organizing the typed crates (§3)
4. The porting order for the 146 ledger nodes and the initial group (§4)
5. The readiness assessment and decisions required before starting (§5)

One constraint applies throughout. Neither the typed crates nor their tests use re-export paths from the `fraktor-actor` bundle crate. They import directly from the defining crates (`fraktor-actor-kernel`, `fraktor-actor-port`, and similar crates, per the owner policy on 2026-12-05 and operations guidance). Re-export design is outside the scope of this plan.

## Conclusion

- **Work can start immediately on the Behavior core and the synchronous test kit.** Pekko's `BehaviorTestKit`, `TestInbox`, and `StubbedActorContext` do not use a classic system (`ActorSystemStub` holds no classic system and throws from `classicSystem`). In fraktor, this group can be ported without touching any moving kernel surface (§4.2).
- **Most tests that run on a live system wait on three kernel surfaces.** Those surfaces are creating a system with a user-supplied guardian (#267, #734), an entry point equivalent to `systemActorOf` (missing; used by `TestProbe` and receptionist), and passing a child's failure cause to its parent (#714). None of them has started yet.
- **We recommend a new standalone `fraktor-actor-typed-kernel` crate (`no_std`, depending only on kernel and port)** (§3, Option B). Because typed has no external I/O output, splitting it into port and adaptor crates has no reason.
- **Restart, Resume, and Stop supervision can be caught inside the child in typed by using `execution_host().catch` from port.** This part does not depend on moving kernel surfaces (§2, row 5). However, only the std host catches panics. In the `no_std` bundle, `NoopExecutionHost::catch` calls `body()` without catching panics (`crates/actor/bundle/src/lib.rs`). Under `no_std`, panics unwind or abort according to the target, so `Behaviors::supervise` does not run (§5.2, Decision 3).

## 1. Classic surfaces that typed depends on (Pekko v2.0.0)

Pekko's typed layer runs on an adapter layer over classic (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/`). A typed actor interprets a `Behavior` inside `ActorAdapter`, which is a classic `Actor`. Line numbers in the table below come from v2.0.0 files.

| # | Surface | Upstream classic dependency |
|--:|:--|:--|
| 1 | Spawning | `ActorContextAdapter.spawn` (:80) to `ActorRefFactoryAdapter` to classic `actorOf`. `PropsAdapter` (:30-72) maps typed `Props` to classic `Deploy` (mailbox, dispatcher, tags) and forbids remote deployment |
| 2 | System creation and guardian | `ActorSystem.createInternal` (`ActorSystem.scala:313`) creates classic `ActorSystemImpl` with `guardianProps = PropsAdapter(GuardianStartupBehavior(...))`. Stopping the guardian terminates the system (`GuardianStartupBehavior`). `systemActorOf` (`ActorSystemAdapter.scala:128`) |
| 3 | ActorRef | `ActorRefAdapter` wraps classic `InternalActorRef`. Maps typed system messages (`Watch`, `Unwatch`, `Terminate`, `DeathWatchNotification`) to classic system messages (`ActorRefAdapter.scala:70`) |
| 4 | ActorContext | `ActorContextAdapter` provides `self`, `children` (:67), `child`, `stop` (:85, fails if the target is not a direct child), and `system` |
| 5 | Supervision | On child failure, the parent's classic `supervisorStrategy` (`ActorAdapter.scala:236`) always chooses Stop. `recordChildFailure` (:272) records the cause and turns `Terminated` into `ChildFailed(ref, cause)` (:94). Restart, Resume, and backoff are handled inside the child by interceptors in typed `Supervision.scala`. Classic children use the classic default decider (:55) |
| 6 | Lifecycle hooks | `preStart`, `preRestart`, `postRestart`, and `postStop` (:303-329) start the `Behavior` and emit `PreRestart` and `PostStop` signals |
| 7 | Watch and Terminated | `watch` (:114) and `watchWith` (:118) delegate to classic. Unhandled `Terminated` throws `DeathPactException` (:229) |
| 8 | Receive timeout | `setReceiveTimeout` (:127) delegates to classic. Incoming `ReceiveTimeout` is translated to the user message |
| 9 | Timers | `TimerSchedulerImpl` calls `scheduleOnce`, `scheduleWithFixedDelay`, and `scheduleAtFixedRate` on `system.scheduler` (:127-132). Generation numbers that drop stale timer ticks live inside typed |
| 10 | Stash | `StashBufferImpl` is a buffer inside typed. Overflow goes to dead letters and `Dropped` on the event stream (`StashBufferImpl.scala:254`, `Supervision.scala:125`) |
| 11 | Message adapter | `internalSpawnMessageAdapter` (:142) calls classic `ActorCell.addFunctionRef` |
| 12 | Ask | `AskPattern` uses classic `PromiseActorRef` (`AskPattern.scala:161`) and the provider's dead letters |
| 13 | Event stream | `EventStreamAdapter` maps typed commands to classic `EventStream.subscribe` (:41) |
| 14 | Dead letters | `ActorSystemAdapter.deadLetters` (:91). `UnhandledMessage`, `DeadLetter`, and `Dropped` are classic types |
| 15 | CoordinatedShutdown | Typed `terminate` (:120) calls classic `terminate`, which runs CoordinatedShutdown (doc in `ActorSystem.scala:114`) |
| 16 | Extensions | Typed `ExtensionsImpl` keeps its own registry. `AdapterExtension` is a classic extension that binds one typed system to one classic system |
| 17 | Scheduler | `SchedulerAdapter` wraps the classic scheduler |
| 18 | Dispatcher | `ActorSystemAdapter.dispatchers` (:96) calls classic `dispatchers.lookup`. `DispatcherSelector` maps to `Deploy.dispatcher` in `PropsAdapter` |
| 19 | Mailbox | `MailboxSelector` (default, bounded, from config) maps to `Deploy.mailbox` in `PropsAdapter` |
| 20 | Receptionist | `ReceptionistImpl` (:31) spawns `LocalReceptionist` via `systemActorOf` when not in a cluster, and watches registered refs |
| 21 | Routers and pubsub | `PoolRouterImpl`, `GroupRouterImpl`, and `TopicImpl` are typed Behaviors. Group routers use receptionist and send dropped messages to event stream and dead letters (`GroupRouterImpl.scala:99`, `TopicImpl.scala:96`) |
| 22 | Logging | slf4j `Logger` and MDC. `LoggingTestKit` in the test kit requires logback |
| 23 | Serialization | `ActorRefResolver` (`ActorRefResolver.scala:59-89`) and `ServiceKeySerializer` use classic provider and serialization |
| 24 | Test kit | `ActorTestKit` uses a real system. `TestProbe` reads the classic provider. `ManualTime` requires classic `ExplicitlyTriggeredScheduler`. `BehaviorTestKit` and `TestInbox` use only `ActorSystemStub` and no classic system |

## 2. Corresponding fraktor APIs and stability

The stability labels mean the following.

- **Stable**: no open issue or PR changes this surface's signature.
- **Moving**: open issues or PRs are changing this surface. It stabilizes when those issues or PRs close.
- **Missing**: no public entry point exists.

Paths are relative to `crates/actor/kernel/src/kernel/`, and line numbers come from main `20fd58ffd545`.

| # | Surface | fraktor API | Status | Moving or missing items |
|--:|:--|:--|:--|:--|
| 1 | Spawning | `ActorContext::actor_of` (`actor/actor_context.rs:466`), `ActorSystem::actor_of` (`actor_system/actor_system_value.rs:431`), `Props::new`, `with_dispatcher`, `with_mailbox` (`actor/props.rs:96`, `155`, `178`) | Spawning is stable. Deployment is moving | #1167 (deployment mailbox and dispatcher are not used on spawn), #1168 (deployment router) |
| 2 | System creation and guardian | `ActorSystem::new(name, boundary)` (`actor_system_value.rs:143`) does not accept a guardian. No public entry point exists for system actors | Missing | #267 (constructor taking a guardian, accessor for guardian), #734 (system with custom guardian). No issue exists for `systemActorOf` |
| 3 | ActorRef | `ActorRef::tell` (`actor_ref/actor_ref_value.rs:330`), `path` (:257). All constructors are `pub(crate)` (:108-231) | `tell` and `path` are stable | Callers outside kernel cannot construct `ActorRef`. Typed `ActorRef<T>` uses a typed-side trait just like Pekko, separating the kernel-wrapping implementation from the test implementation (Pekko's `DebugRef`, §3.3) |
| 4 | ActorContext | `self_ref`, `child` (`actor_context.rs:476`), `stop` (:727), `system` (:159) | Stable. `children` (name-ordered) was also made public in #715 | None |
| 5 | Supervision | Parent side uses `SupervisorStrategy::with_decider` (`supervision/supervisor_strategy.rs:335`). `Decider` is `Fn(&ActorRef, FailureKind) -> Directive` (:40) and does not receive the cause. Child side catches via `fraktor_actor_port::execution_host().catch` (`crates/actor/port/src/host.rs:99`) | Child-side Restart, Resume, and Stop are stable. Parent-side decisions are moving | #714 (pass cause to decider and `post_restart`). #1150 and PR #1173 (adding `FailureKind::NonException`, which breaks exhaustive matches on `FailureKind`) |
| 6 | Lifecycle hooks | `Actor::pre_start`, `post_stop`, `pre_restart`, `post_restart` (`actor/actor_trait.rs:100`, `106`, `133`, `145`) | Moving | #714 ports `postRestart(reason)` and is expected to change the `post_restart` signature |
| 7 | Watch and Terminated | `watch` (`actor_context.rs:577`), `watch_with` (:600), `unwatch` (:648), `is_watching` (:634), `Terminated` (`actor/terminated.rs:35`), `DeathPactException`, `FailureKind::DeathPact` | Stable, except the `ChildFailed` cause is moving | `ChildFailed(ref, cause)` requires the parent to know the cause and waits on #714 |
| 8 | Receive timeout | `set_receive_timeout` (`actor_context.rs:735`) | Stable | #293 (timer-tagged messages do not reset receive timeout) is a test port and does not change signatures |
| 9 | Timers | `ActorContext::timers` (`actor_context.rs:694`), `scheduler` (:679), `Scheduler`, `Cancellable` (`scheduler.rs`) | Moving | #257 (#234 Stage 6, dispatcher lifetime and scheduler port) |
| 10 | Stash | Typed `StashBuffer` lives inside typed. Overflow goes to `ActorSystem::dead_letters` (`actor_system_value.rs:818`) and `Dropped` (`actor/dropped.rs:35`) | Stable | None |
| 11 | Message adapter | `ActorContext::add_function_ref` (`actor_context.rs:371`), `FunctionRef` (`actor/function_ref.rs:51`) | Stable | None |
| 12 | Ask | `ActorRef::ask`, `ask_with_timeout` (`pattern/ask_future.rs:117`, `126`), `ask_with_status` (`pattern/status_ask_future.rs:32`) | Stable | Completed move into kernel in #931 S9 |
| 13 | Event stream | `ActorSystem::event_stream` (`actor_system_value.rs:724`), `EventStream::subscribe`, `publish` (`event/event_stream.rs:183`, `161`) | Stable | None |
| 14 | Dead letters | `ActorSystem::dead_letters` (`actor_system_value.rs:818`), `DeadLetter`, `UnhandledMessage` (`actor/unhandled_message.rs:29`) | Moving | #209 (publish `DeadLetter` to event stream) |
| 15 | CoordinatedShutdown | `actor_system/coordinated_shutdown/` (config only), `terminate` (`actor_system_value.rs:960`), `when_terminated` (:949) | Moving | #719 (PR #1169, phase graph and typed config), #727 (task registration and execution) |
| 16 | Extensions | `register_extension` (`actor_system_value.rs:553`), `extension` (:584), `ExtensionId` | Stable | None |
| 17 | Scheduler | `ActorSystem::scheduler` (`actor_system_value.rs:703`) | Moving | #257 |
| 18 | Dispatcher | `Props::with_dispatcher` (`actor/props.rs:155`), `dispatch/dispatchers` | Moving | #256, #257, #258 (#234 Stages 5 to 7a), #1167 |
| 19 | Mailbox | `Props::with_mailbox` (`actor/props.rs:178`), bounded queue (`dispatch/bounded_queue`) | Moving | #1167, #722 (mailbox creation failure) |
| 20 | Receptionist | No entry point to spawn system actors | Missing | Same as Surface 2. No issue exists |
| 21 | Routers and pubsub | Built inside typed as Behaviors. Does not use kernel `routing` | Stable (does not depend on kernel) | Group router and pubsub wait on Surface 20 |
| 22 | Logging | `kernel::actor::logging` (`LogEvent`, `LogLevel`, MDC values). Classic test kit `event_filter` (`crates/actor-testkit/bundle/src/event_filter/`) | Stable | Typed `LoggingTestKit` does not exist yet (new implementation). Upstream `LogCapturing` is a mixin that prints logs only on test failure and has no behavior to verify |
| 23 | Serialization | None | Missing | Serialization does not exist in fraktor. `ActorRefSerializationSpec` and `ServiceKeySerializationSpec` wait on it |
| 24 | Test kit | `ActorSystem::advance_scheduler_tick` (`actor_system_value.rs:715`), `fraktor-testkit` `ManualScheduler` (`crates/actor-testkit/bundle/src/manual_scheduler.rs:113`) | Moving | #257. `ActorTestKit` waits on Surface 2 |
| 25 | Execution host | `define_execution_host!` in port (`crates/actor/port/src/host.rs:251`). Only the bundle (`crates/actor/bundle/src/lib.rs`) defines the symbols | Stable | Need to decide which host runs unit tests in the typed crate (§5, Decision 1) |

Among the items raised by operations, #1166 (PR #1170, stopping `TestProbe`) is a fix in the classic test kit. Because typed `TestProbe` is implemented fresh, #1166 does not directly move the typed boundary. When porting the stop behavior of typed `TestProbe`, we follow the same upstream behavior and align with the conclusion of #1166.

## 3. Crate layout

### 3.1 Principles to uphold

- Kernel depends only on port. Adaptors do not know about kernel. Only the bundle wires kernel and adaptors together.
- Organize each crate into responsibility-based modules rather than a flat file layout.
- Import from the defining crate instead of re-export paths.

### 3.2 Comparison of options

| | Option A: module inside kernel | Option B: standalone crate (recommended) | Option C: split typed into 4 crates |
|:--|:--|:--|:--|
| Shape | Add `kernel::typed` to `fraktor-actor-kernel` | `crates/actor-typed/kernel` (`no_std`). Depends only on `fraktor-actor-kernel` and `fraktor-actor-port` | `fraktor-actor-typed-port`, `-kernel`, `-adaptor-*`, bundle |
| Upstream alignment | Upstream actor-typed is a separate module from classic and uses only classic's public and internal entry points. Option A erases that boundary | Matches upstream as a separate layer on top of kernel | Split does not exist upstream |
| Missing entry points | Can call kernel `pub(crate)` items directly (such as `children_snapshot`) without adding public APIs | Add missing entry points as public kernel APIs. Every one of them mirrors an upstream classic public surface and overlaps with classic porting work (#714, #715, #267, #734) | Same as Option B |
| Dependency direction checks | Unchanged | Add `fraktor-actor-typed-kernel: {kernel, port}` to `ALLOWED` in `scripts/check_crate_dependencies.py`, and add the same rule to `tools/actor-architecture` added in #930 | Typed port and adaptor crates would be empty |
| Test host | Rides on kernel's `tools/kernel-source-tests` | Typed lib unit tests have the same host issue as kernel (§5, Decision 1) | Same |
| Drawbacks | Makes kernel even larger. Relying on kernel internals means classic refactors can break typed | Adds one crate | Typed has no external I/O output. Time and execution both go through kernel, so nothing belongs in port or adaptor |

**Recommendation: Option B (proposed by the author).** Three reasons support it. It matches the upstream boundary. Every entry point added to kernel is also needed for classic porting, so no typed-only APIs are invented. Adding one line to the dependency check lets the compiler and CI enforce the boundary.

Reference value (Jev `jev-latest`, advisory): Option A 0.00, Option B 0.96, Option C 0.04, confidence 0.94. The input state contained only the summary of the three options and the principles above, without inspecting the repository.

### 3.3 Contents of Option B

**`crates/actor-typed/kernel` (`no_std`).** Proposed responsibility modules:

| Module | Contents (upstream counterparts) |
|:--|:--|
| `behavior` | `Behavior<T>`, `Behaviors` factories, `Signal` (`PreRestart`, `PostStop`, `Terminated`, `ChildFailed`, `MessageAdaptionFailure`), interceptors (`Behavior.scala`, `BehaviorImpl.scala`, `InterceptorImpl.scala`, `MessageAndSignals.scala`) |
| `actor_ref` | `ActorRef<T>` (typed-side trait), `RecipientRef` (`ActorRef.scala`, `ActorRefImpl.scala`) |
| `context` | `ActorContext<T>` (`ActorContextImpl.scala`, `scaladsl/ActorContext.scala`) |
| `adapter` | Kernel bridge. Implements kernel `Actor` to interpret Behaviors (all of `internal/adapter/`) |
| `system` | Typed `ActorSystem<T>` and guardian startup (`ActorSystem.scala`, `GuardianStartupBehavior.scala`) |
| `supervision` | `SupervisorStrategy`, Restart, Resume, Stop, and backoff interceptors (`SupervisorStrategy.scala`, `Supervision.scala`) |
| `timer` | `TimerScheduler<T>` (`TimerSchedulerImpl.scala`) |
| `stash` | `StashBuffer<T>` (`StashBufferImpl.scala`) |
| `ask` | Typed ask and `StatusReply` entry points (`AskPattern.scala`) |
| `eventstream` | `EventStream` commands (`eventstream/`, `EventStreamAdapter.scala`) |
| `receptionist` | `Receptionist`, `ServiceKey` (`receptionist/`, `internal/receptionist/`) |
| `routing` | `Routers`, pool and group routers (`internal/routing/`) |
| `pubsub` | `Topic` (`pubsub/`) |
| `delivery` | Reliable delivery (`delivery/`). Built in a late group |
| `props` | `Props`, `DispatcherSelector`, `MailboxSelector`, `ActorTags` (`Props.scala`) |

We do not split `scaladsl` and `javadsl`. Rust provides one DSL.

**`crates/actor-typed-testkit/bundle` (`std`).** Corresponds to upstream `actor-testkit-typed`. Dependencies are `fraktor-actor-typed-kernel`, `fraktor-actor-kernel`, `fraktor-actor-port`, the `fraktor-actor` bundle to assemble a `std` system (using the `adaptor` module defined by the bundle, not a re-export), and `fraktor-testkit`. Modules are `behavior_test_kit` (`BehaviorTestKit`, `TestInbox`, `Effect`, stub context and system), `actor_test_kit`, `test_probe`, `manual_time`, and `logging_test_kit`.

**Test location.** All 120 nodes from upstream `actor-typed-tests` and 26 nodes from `actor-testkit-typed` live directly under `crates/actor-typed-testkit/bundle/tests/`, where Cargo discovers them automatically (flattened in #1830 to avoid manual `[[test]]` conflicts in `Cargo.toml`). `fraktor-actor-typed-kernel` does not add dev-dependencies back on testkit or the bundle (the same rule as kernel in #931).

**Lessons from the legacy implementation (`modules/actor-core-typed` in `j5ik2o/fraktor-rs`).** Files reviewed: `Cargo.toml`, `src/` layout, `src/actor/typed_actor.rs`, `src/dsl/supervise.rs`, and `docs/rfc/0008-actor-typed-layer.md`.

- What worked: production dependencies included only kernel and utils, with no adaptor dependency. Typed had no runtime of its own and wrapped the untyped kernel (RFC 0008 §2), matching Option B.
- Fix 1: `fraktor-actor-adaptor-std-rs` appeared in dev-dependencies. In the new layout, adaptors stay out of the typed crate's test dependency graph as well.
- Fix 2: roughly 60 files sat flat directly under `src/` (`actor_ref.rs`, `backoff_supervisor_strategy.rs`, `dispatcher_selector.rs`, and others). In the new layout, files are grouped into the responsibility modules in §3.3.
- Fix 3: an extra `TypedActor<M>` trait layer sat between `Behavior` and kernel `Actor`. Upstream has no such layer, so we do not create it.
- Fix 4: `Behaviors::supervise(...).on_failure(...)` was placed on the parent's untyped `Actor::supervisor_strategy` (RFC 0008 TY-7, `dsl/supervise.rs:37`). Upstream always stops a failed typed child at the parent and handles Restart and Resume inside the child via an interceptor (`ActorAdapter.scala:236`, `Supervision.scala`). We restore the upstream shape.

## 4. Porting order

### 4.1 Grouping

The 146 ledger nodes in `ledger/nodes.yaml` (120 in `actor-typed-tests` and 26 in `actor-testkit-typed`) are partitioned by the kernel surfaces they wait on into 10 groups plus one group (H) that requires human decisions on how to port. The full node table is in the appendix. The grouping script is a lookup table that maps each node's class name to a group.

| Group | Contents | Nodes | Approx. cases | Waiting on (§2 numbers) |
|:--|:--|--:|--:|:--|
| T0 | Behavior core and synchronous test kit (`BehaviorTestKit`, `TestInbox`, stub context) | 9 | 110 | None |
| T1 | System, `ActorTestKit`, `TestProbe`, watch, stop, interceptors, stash | 45 | 225 | 2 (guardian), 20 (`systemActorOf`; `TestProbe` spawns a probe actor), 4 (#715), part of 7, 15 (`terminate`). Cases using timers belong to T3 |
| T2 | Message adapter, ask, `pipeToSelf` | 14 | 61 | T1 |
| T3 | Timers, receive timeout, scheduler, `ManualTime` | 7 | 12 | T1, 9, 17, 24 (#257) |
| T4 | Supervision | 4 | 81 | T1, 5, 6 (#714, #1150). Backoff waits on T3 (#257) |
| T5 | Logging (`LoggingTestKit`) | 9 | 57 | T1 |
| T6 | Dispatcher and mailbox selection | 9 | 19 | T1, 18, 19 (#256 to #258, #1167) |
| T7 | Event stream, extensions, receptionist, routers, pubsub | 19 | 72 | T1, 14 (#209), 20 (system actors) |
| T8 | Reliable delivery | 8 | 57 | T3, T7 |
| T9 | Coexistence with classic, serialization (including `ActorRefResolverSpec`) | 11 | 49 | T4, 23 (no serialization) |
| H | JUnit and ScalaTest integration, Scala version-specific tests, Java API compile tests, JVM classfile tests | 11 | 35 | Human decision (§5, Decision 2) |

Cross-check: 146 nodes (120 in `actor-typed-tests`, 26 in `actor-testkit-typed`). Per-group breakdowns appear in the appendix headings.

Some T1 nodes contain cases that use timers. For example, "allow probing for actor stop when actor has not stopped yet" in `TestProbeSpec.scala:57-62` uses `withTimers` and `startSingleTimer` to wait for stop. Those cases are ported in T3, and the node stays red until then rather than excluding those cases.

Order: T0, T1, T2, T3, T4, T5, T6, T7, T8, T9. Groups T2, T3, T5, and T6 are independent of one another and can run in any order after T1. Backoff in T4 schedules restarts and restart-count resets via `scheduleOnce` (`Supervision.scala:386`, `403`), so it comes after T3. The order above puts groups whose kernel dependencies stabilize earlier first.

### 4.2 Initial group

**T0a (recommended): `TerminatedSpec` (1), `OrElseSpec` (3), and `StashBufferSpec` (13).** Total: 17 cases.

- All three use only `TestInbox`, `BehaviorTestKit`, and `StubbedActorContext` and create no system (verified by reading upstream `TerminatedSpec.scala`, `OrElseSpec.scala`, and `scaladsl/StashBufferSpec.scala`).
- Porting them requires `Behavior<T>`, the `Behaviors` core (`receive`, `receiveMessage`, `receiveMessagePartial`, `same`, `unhandled`, `empty`, `ignore`, `setup`, `intercept`), `Signal`, the typed `ActorRef<T>` trait, `StashBuffer`, and the test kit stubs. None of the moving kernel surfaces are used.
- `TerminatedSpec` only compares `ChildFailed` as a value and does not use parent-side failure cause delivery (#714).
- This group validates the crate layout from §3.3 and the `ActorRef<T>` split (kernel wrapper vs. test implementation) up front, setting the base for all later groups.

**T0b (next): `BehaviorSpec` (24), `BehaviorTestKitSpec` (34), and `SyncTestingExampleSpec` (8).** `BehaviorSpec` extends `ScalaTestWithActorTestKit`, but its cases run on `BehaviorTestKit`. Only the last suite, `FullBehaviorSpec` (`BehaviorSpec.scala:346`), uses a real system and is deferred to T1. `BehaviorTestKitSpec` records `Effect` values for spawn, watch, timers, and ask, so the full `Effect` type set must be built. Handling of the Java suites (`BehaviorTestKitTest`, `SyncTestingExampleTest`, `StashBufferTest`) depends on Decision 2.

## 5. Readiness assessment and pre-start decisions

### 5.1 Assessment

- **T0 can start immediately.** It touches no moving kernel surface. In §2, T0 relies only on rows 3 (typed-side `ActorRef` trait), 10 (stash), and 25 (host), all of which are stable.
- **T1 and later groups wait until kernel Surface 2 (guardian and `systemActorOf`) is settled.** #267 and #734 have not started yet, and no issue tracks `systemActorOf`. Upstream `TestProbe` also spawns its probe through `systemActorOf`. The shape of typed `ActorSystem` depends on these entry points. Substituting a top-level actor for the guardian on the typed side would force a rewrite of system termination on guardian stop (`GuardianStartupBehavior`) and routing `system ! msg` to the guardian.
- **Most of T4 (Restart, Resume, Stop, backoff) can be written without waiting for #714.** It catches failures inside the child via `execution_host().catch` from port. Only `ChildFailed` cause delivery to the parent and typed-supervising-classic (T9) wait on #714.

Reference value (Jev `jev-latest`, advisory): "Can T0 start immediately?" scored 0.43. That score was taken before checking whether `ActorRef<T>` could be constructed outside kernel. Primary-source inspection then confirmed that kernel `ActorRef` constructors are `pub(crate)` (`actor_ref_value.rs:108-231`) and that upstream typed `ActorRef` is a trait with a separate test implementation (`DebugRef`). That primary evidence confirms T0 does not need to construct a kernel `ActorRef`.

### 5.2 Decisions required before starting (for operations review)

1. **Unit test host for the typed crate.** Because `fraktor-actor-typed-kernel` links against kernel, a lib unit test binary also needs execution host symbols. Kernel solved this with a separate workspace in `tools/kernel-source-tests` (#1021 T1'). The author's proposal is to keep only pure tests that need no host inside typed's lib, and place all system-using tests in `fraktor-testkit-typed/tests/`. If pure tests prove insufficient, add a separate workspace like kernel.
2. **How to handle Java DSL tests, docs examples, and JUnit or ScalaTest integration tests.** Out of 146 nodes, 51 are Java tests and 45 are docs examples (with overlap). The 11 nodes in group H are specific to JUnit, ScalaTest, Scala versions, or JVM classfiles (`StashBufferInstrumentationPointsSpec` inspects compiled classfiles for hook calls). Because Rust has one DSL, porting both Scala and Java tests checks the same behavior twice. Whether to port, adapt, or exclude them is a human decision and is not decided in this plan.
3. **How to represent typed Behavior failures.** Upstream uses exceptions. Classic kernel `Actor::receive` represents failures with panics caught by `FailureCatcher`. The author's proposal is to represent typed failures with panics as well, caught in `Behaviors::supervise` via `execution_host().catch` from port. Returning `Result` is an alternative, but it diverges from both upstream and kernel. Using panics limits supervision to hosts that catch panics (`std`). Because `NoopExecutionHost` under `no_std` cannot catch panics, we also need to decide whether to document supervision as `std`-only or provide a separate `no_std` mechanism.
4. **Issue for the new kernel entry point.** No issue tracks the `systemActorOf` entry point (Surfaces 2 and 20). Decide whether to fold it into #267 or open a separate issue.

### 5.3 Moving surfaces to wait on before starting

| Dependency | Blocked groups | Reason |
|:--|:--|:--|
| #267, #734 (create system with guardian) | T1 and all later groups | Determines how typed `ActorSystem` is constructed |
| `systemActorOf` entry point (no issue) | T1, T7, T8 | Upstream `TestProbe` spawns its probe via `systemActorOf` (`TestProbeImpl.scala:98`). Receptionist also runs as a system actor |
| #714 (pass cause to decider and `post_restart`) | Part of T4, T9 | Cause for `ChildFailed`. Changes `post_restart` signature |
| #1150, PR #1173 (`FailureKind::NonException`) | T4 | Typed adapter decider matches `FailureKind` exhaustively, so write it after the addition |
| #257 (scheduler port, dispatcher lifetime) | T3, T4 backoff, T8 | Timers and `ManualTime` |
| #256, #258, #1167 | T6 | Dispatcher and mailbox selection |
| #719, PR #1169, #727 (CoordinatedShutdown) | Part of `ActorSystemSpec` in T1 | Typed `terminate` runs CoordinatedShutdown |
| #209 (publish `DeadLetter`) | T7 | Tests asserting dead letters |

T0 waits on none of these.

## Appendix: 146 nodes by group

Kind column: `scala` and `java` indicate the test language, `docs` indicates upstream docs examples, and `javadsl` indicates Java DSL tests.

### T0 (9 nodes, approx. 110 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/scaladsl/BehaviorTestKitSpec` | 34 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/BehaviorTestKitTest` | 17 | java, javadsl |
| testkit-typed | `actor/testkit/typed/scaladsl/SyncTestingExampleSpec` | 8 | scala, docs |
| testkit-typed | `actor/testkit/typed/javadsl/SyncTestingExampleTest` | 8 | java, docs |
| typed | `actor/typed/BehaviorSpec` | 24 | scala |
| typed | `actor/typed/OrElseSpec` | 3 | scala |
| typed | `actor/typed/scaladsl/StashBufferSpec` | 13 | scala |
| typed | `actor/typed/javadsl/StashBufferTest` | 2 | java, javadsl |
| typed | `actor/typed/TerminatedSpec` | 1 | scala |

### T1 (45 nodes, approx. 225 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/scaladsl/ActorTestKitSpec` | 19 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/ActorTestKitTest` | 4 | java, javadsl |
| testkit-typed | `actor/testkit/typed/scaladsl/AsyncTestingExampleSpec` | 4 | scala, docs |
| testkit-typed | `actor/testkit/typed/javadsl/AsyncTestingExampleTest` | 5 | java, docs |
| testkit-typed | `actor/testkit/typed/scaladsl/ScalaTestWithActorTestKitSpec` | 1 | scala |
| testkit-typed | `actor/testkit/typed/scaladsl/TestProbeSpec` | 13 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/TestProbeTest` | 8 | java, javadsl |
| typed | `actor/typed/ActorContextSpec` | 22 | scala |
| typed | `actor/typed/ActorRefIgnoreSpec` | 6 | scala |
| typed | `actor/typed/ActorSystemSpec` | 1 | scala |
| typed | `actor/typed/internal/ActorSystemSpec` | 12 | scala |
| typed | `actor/typed/ActorSystemTest` | 3 | java |
| typed | `actor/typed/scaladsl/ActorThreadSpec` | 9 | scala |
| typed | `actor/typed/javadsl/BehaviorBuilderTest` | 5 | java, javadsl |
| typed | `actor/typed/DeferredSpec` | 9 | scala |
| typed | `typed/FSMDocSpec` | 1 | scala, docs |
| typed | `typed/FSMDocTest` | 0 | java, docs |
| typed | `actor/typed/javadsl/FunctionWildcardBoundsTest` | 6 | java, javadsl |
| typed | `typed/GracefulStopDocSpec` | 2 | scala, docs |
| typed | `typed/GracefulStopDocTest` | 0 | java, docs |
| typed | `actor/typed/scaladsl/GracefulStopSpec` | 2 | scala |
| typed | `actor/typed/scaladsl/adapter/GuardianStartupSpec` | 3 | scala |
| typed | `actor/typed/InterceptSpec` | 18 | scala |
| typed | `actor/typed/javadsl/InterceptTest` | 2 | java, javadsl |
| typed | `typed/IntroSpec` | 2 | scala, docs |
| typed | `typed/IntroTest` | 0 | java, docs |
| typed | `actor/typed/MonitorSpec` | 3 | scala |
| typed | `typed/OOIntroSpec` | 1 | scala, docs |
| typed | `typed/OOIntroTest` | 0 | java, docs |
| typed | `typed/OnMessageIntroTest` | 0 | java, docs |
| typed | `actor/typed/scaladsl/OnSignalSpec` | 1 | scala |
| typed | `actor/typed/internal/adapter/PropsAdapterSpec` | 1 | scala |
| typed | `actor/typed/PropsSpec` | 2 | scala |
| typed | `actor/typed/javadsl/ReceiveBuilderTest` | 4 | java, javadsl |
| typed | `actor/typed/scaladsl/ReceivePartialSpec` | 2 | scala |
| typed | `typed/SpawnProtocolDocSpec` | 1 | scala, docs |
| typed | `typed/SpawnProtocolDocTest` | 0 | java, docs |
| typed | `actor/typed/SpawnProtocolSpec` | 6 | scala |
| typed | `typed/StashDocSpec` | 1 | scala, docs |
| typed | `typed/StashDocTest` | 1 | java, docs |
| typed | `actor/typed/scaladsl/StashSpec` | 19 | scala |
| typed | `actor/typed/scaladsl/StopSpec` | 5 | scala |
| typed | `actor/typed/TransformMessagesSpec` | 7 | scala |
| typed | `actor/typed/WatchSpec` | 12 | scala |
| typed | `actor/typed/javadsl/WatchTest` | 2 | java, javadsl |

### T2 (14 nodes, approx. 61 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| typed | `actor/typed/scaladsl/ActorContextAskSpec` | 8 | scala |
| typed | `actor/typed/javadsl/ActorContextAskTest` | 4 | java, javadsl |
| typed | `actor/typed/scaladsl/ActorContextDelegateSpec` | 2 | scala |
| typed | `actor/typed/scaladsl/ActorContextPipeToSelfSpec` | 3 | scala |
| typed | `actor/typed/javadsl/ActorContextPipeToSelfTest` | 3 | java, javadsl |
| typed | `actor/typed/javadsl/AdaptationFailureSpec` | 0 | scala, javadsl |
| typed | `actor/typed/scaladsl/AdaptationFailureSpec` | 0 | scala |
| typed | `typed/AggregatorSpec` | 3 | scala, docs |
| typed | `typed/AggregatorTest` | 3 | java, docs |
| typed | `actor/typed/AskSpec` | 12 | scala |
| typed | `typed/InteractionPatternsAskWithStatusTest` | 2 | java, docs |
| typed | `typed/InteractionPatternsSpec` | 10 | scala, docs |
| typed | `typed/InteractionPatternsTest` | 5 | java, docs |
| typed | `actor/typed/scaladsl/MessageAdapterSpec` | 6 | scala |

### T3 (7 nodes, approx. 12 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/scaladsl/ManualTimeSpec` | 2 | scala |
| testkit-typed | `actor/testkit/typed/scaladsl/ManualTimerExampleSpec` | 3 | scala, docs |
| testkit-typed | `actor/testkit/typed/javadsl/ManualTimerExampleTest` | 1 | java, docs |
| typed | `actor/typed/CancelReceiveTimeoutSpec` | 1 | scala |
| typed | `actor/typed/SchedulerSpec` | 0 | scala |
| typed | `actor/typed/SchedulerTest` | 0 | java |
| typed | `actor/typed/TimerSpec` | 5 | scala |

### T4 (4 nodes, approx. 81 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| typed | `typed/BubblingSampleTest` | 1 | java, docs |
| typed | `typed/FaultToleranceDocSpec` | 1 | scala, docs |
| typed | `typed/supervision/SupervisionCompileOnlyTest` | 0 | java, docs |
| typed | `actor/typed/SupervisionSpec` | 79 | scala |

### T5 (9 nodes, approx. 57 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/javadsl/LogCapturingExampleTest` | 1 | java, docs |
| testkit-typed | `actor/testkit/typed/scaladsl/LoggingEventFilterSpec` | 12 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/LoggingTestKitTest` | 3 | java, javadsl |
| testkit-typed | `actor/testkit/typed/scaladsl/TestAppenderSpec` | 7 | scala |
| typed | `actor/typed/scaladsl/ActorLoggingSpec` | 19 | scala |
| typed | `actor/typed/javadsl/ActorLoggingTest` | 3 | java, javadsl |
| typed | `actor/typed/LocalActorRefProviderLogMessagesSpec` | 3 | scala |
| typed | `actor/typed/LogMessagesSpec` | 7 | scala |
| typed | `actor/typed/scaladsl/LoggerOpsSpec` | 2 | scala |

### T6 (9 nodes, approx. 19 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| typed | `actor/typed/scaladsl/DispatcherSelectorSpec` | 6 | scala |
| typed | `actor/typed/DispatcherSelectorTest` | 0 | java |
| typed | `typed/DispatchersDocSpec` | 1 | scala, docs |
| typed | `typed/DispatchersDocTest` | 0 | java, docs |
| typed | `typed/MailboxDocSpec` | 2 | scala, docs |
| typed | `typed/MailboxDocTest` | 2 | java, docs |
| typed | `actor/typed/MailboxSelectorSpec` | 4 | scala |
| typed | `actor/typed/scaladsl/MailboxSelectorSpec` | 4 | scala |
| typed | `actor/typed/MailboxSelectorTest` | 0 | java |

### T7 (19 nodes, approx. 72 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| typed | `actor/typed/eventstream/EventStreamDocSpec` | 2 | scala |
| typed | `actor/typed/eventstream/EventStreamDocTest` | 1 | java |
| typed | `actor/typed/eventstream/EventStreamSpec` | 7 | scala |
| typed | `actor/typed/eventstream/EventStreamSuperClassDocTest` | 1 | java |
| typed | `actor/typed/eventstream/EventStreamTest` | 0 | java |
| typed | `typed/extensions/ExtensionDocSpec` | 0 | scala, docs |
| typed | `typed/extensions/ExtensionDocTest` | 0 | java, docs |
| typed | `actor/typed/ExtensionsSpec` | 13 | scala |
| typed | `actor/typed/ExtensionsTest` | 3 | java |
| typed | `actor/typed/pubsub/LocalPubSubSpec` | 4 | scala |
| typed | `actor/typed/internal/receptionist/LocalReceptionistSpec` | 12 | scala |
| typed | `actor/typed/internal/routing/PoolRouterSpec` | 2 | scala |
| typed | `actor/typed/receptionist/ReceptionistApiSpec` | 0 | scala |
| typed | `actor/typed/receptionist/ReceptionistApiTest` | 0 | java |
| typed | `typed/RouterSpec` | 3 | scala, docs |
| typed | `typed/RouterTest` | 1 | java, docs |
| typed | `actor/typed/scaladsl/RoutersSpec` | 9 | scala |
| typed | `actor/typed/javadsl/RoutersTest` | 1 | java, javadsl |
| typed | `actor/typed/internal/routing/RoutingLogicSpec` | 13 | scala |

### T8 (8 nodes, approx. 57 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| typed | `actor/typed/delivery/ConsumerControllerSpec` | 19 | scala |
| typed | `actor/typed/delivery/DurableProducerControllerSpec` | 6 | scala |
| typed | `actor/typed/delivery/DurableProducerQueueSpec` | 3 | scala |
| typed | `actor/typed/delivery/DurableWorkPullingSpec` | 4 | scala |
| typed | `actor/typed/delivery/ProducerControllerSpec` | 9 | scala |
| typed | `actor/typed/delivery/ReliableDeliveryRandomSpec` | 4 | scala |
| typed | `actor/typed/delivery/ReliableDeliverySpec` | 7 | scala |
| typed | `actor/typed/delivery/WorkPullingSpec` | 5 | scala |

### T9 (11 nodes, approx. 49 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| typed | `actor/typed/ActorRefResolverSpec` | 1 | scala |
| typed | `actor/typed/internal/ActorRefSerializationSpec` | 2 | scala |
| typed | `actor/typed/scaladsl/adapter/AdapterSpec` | 18 | scala |
| typed | `actor/typed/javadsl/AdapterTest` | 12 | java, javadsl |
| typed | `actor/typed/coexistence/ClassicSupervisingTypedSpec` | 8 | scala |
| typed | `typed/coexistence/ClassicWatchingTypedSpec` | 2 | scala, docs |
| typed | `typed/coexistence/ClassicWatchingTypedTest` | 2 | java, docs |
| typed | `actor/typed/internal/receptionist/ServiceKeySerializationSpec` | 1 | scala |
| typed | `actor/typed/coexistence/TypedSupervisingClassicSpec` | 1 | scala |
| typed | `typed/coexistence/TypedWatchingClassicSpec` | 1 | scala, docs |
| typed | `typed/coexistence/TypedWatchingClassicTest` | 1 | java, docs |

### H (11 nodes, approx. 35 cases)

| module | Node | Approx. cases | Kind |
|:--|:--|--:|:--|
| testkit-typed | `actor/testkit/typed/javadsl/ActorTestKitApiTest` | 0 | java, javadsl |
| testkit-typed | `actor/testkit/typed/javadsl/ActorTestKitJUnitJupiterTest` | 4 | java, javadsl |
| testkit-typed | `actor/testkit/typed/javadsl/JUnitJupiterIntegrationExampleTest` | 3 | java, docs |
| testkit-typed | `actor/testkit/typed/scaladsl/JUnit5TestKitBuilderSpec` | 5 | scala |
| testkit-typed | `actor/testkit/typed/scaladsl/JUnitJupiterTestKitBuilderSpec` | 5 | scala |
| testkit-typed | `actor/testkit/typed/javadsl/JunitIntegrationExampleTest` | 1 | java, docs |
| testkit-typed | `actor/testkit/typed/javadsl/LogCapturingExtensionExampleTest` | 2 | java, docs |
| testkit-typed | `actor/testkit/typed/scaladsl/ScalaTestIntegrationExampleSpec` | 3 | scala, docs |
| typed | `actor/typed/ActorSystemScala213PlusSpec` | 1 | scala |
| typed | `typed/InteractionPatterns3Spec` | 10 | scala, docs |
| typed | `actor/typed/internal/StashBufferInstrumentationPointsSpec` | 1 | scala |

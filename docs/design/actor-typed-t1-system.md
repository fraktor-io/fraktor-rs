# Typed ActorSystem, ActorTestKit, and TestProbe (T1, #1394)

English | [日本語](./actor-typed-t1-system.ja.md)

Status: design for #1394. The parent issue is #1177, and the overall plan is `docs/design/actor-typed-plan.md` (hereafter "the plan"). The T0 shape is in `docs/design/issue-1200-actor-typed-t0a.md`, and precedents for case handling are in `docs/design/issue-1273-behavior-actor-context-specs.md` and `docs/design/issue-1295-stash-specs.md`.

Pinned revision: Pekko v2.0.0 `9fbd2283b1cf`.

## Purpose

Run typed `Behavior<T>` on the kernel `ActorSystem` and verify it with upstream `ActorTestKit` and `TestProbe`. This is the foundation for group T1 (45 nodes) in §4.1 of the plan, and it ports the cases in `StashSpec` and `ActorContextSpec` that wait only on T1.

All kernel prerequisites are in place. Kernel now provides `ActorSystem::with_guardian` to create a system with a guardian (#267, #734), `ActorSystem::system_actor_of` to spawn system actors, and `ActorContext::children` to list children (#715). The `systemActorOf` entry point that §5.3 of the plan listed as having no issue is also in kernel.

## Stages

| Stage | Contents | Ported cases |
|:--|:--|:--|
| S1 | Make kernel `ActorRef::uid` public. Add the adapter (interprets a behavior as a kernel `Actor`), a kernel-wrapping typed `ActorRef<T>`, and typed `ActorSystem<T>` to typed | None (adapter tests) |
| S2 | Add `ActorTestKit`, `TestProbe`, and `TestKitSettings` to `fraktor-testkit-typed` | None (test kit tests and negative controls) |
| S3 | 8 cases in `StashSpec` that wait only on T1 (Immutable and Mutable variants) | 8 |
| S4 | 10 cases in `ActorContextSpec` that wait only on T1. Not counted until `TransformMessages` decoration is available (same as #1311) | 10 (not counted) |

## Upstream shape and fraktor mapping

### Adapter (upstream `internal/adapter/ActorAdapter.scala`, `ActorContextAdapter.scala`, `ActorRefAdapter.scala`)

Lives in the `adapter` module of `fraktor-actor-typed-kernel` (§3.3 of the plan).

| Upstream | fraktor |
|:--|:--|
| `ActorAdapter[T]` (classic `Actor`) | `ActorAdapter<T>`. Implements kernel `Actor` |
| `ActorContextAdapter[T]` | `ActorContextAdapter<'a, T>`. Borrows kernel `ActorContext` to implement typed `ActorContext<T>`, created only for a single delivery |
| `ActorRefAdapter[T]` | `ClassicRef<T>`. `ActorRefImpl<T>` wrapping kernel `ActorRef` |
| `ActorRefAdapter.toClassic` | `ActorRefImpl::classic_ref` (defaults to `None`). Calling `watch` or `stop` on a ref that does not point to a kernel actor panics (upstream throws `UnsupportedOperationException`) |

**Lifecycle flow.** Matches upstream.

- `pre_start`: call `start` on the behavior and verify it with `validate_as_initial`. Stop self if it is not alive (`ActorAdapter.preStart`).
- Delivery: translate kernel `Terminated` into `Signal::Terminated`, and unwrap the carrier box (below) into a behavior message. If the returned behavior is unhandled, forward the message to kernel unhandled. If it is `stopped`, stop self **while keeping the previous behavior** (upstream `ComposedStoppingBehavior`). Otherwise run `canonicalize` (`ActorAdapter.next`).
- `post_stop`: if the current behavior is not deferred, interpret `PostStop` (`ActorAdapter.postStop`). Even when a behavior returned `stopped`, `PostStop` goes to the behavior active before stopping.
- Restart: `pre_restart` interprets `PreRestart` on the behavior without stopping children (matching `ActorAdapter.preRestart`, which overrides the classic default; kernel's default stops children and sends `PostStop`). The new instance starts the initial behavior in `post_restart` (`ActorAdapter.postRestart`). Because typed parents stop failed children, only actors under `/system`'s default strategy (`system_actor_of`) restart.
- Child failure: typed parents always stop failed children (`ActorAdapter.supervisorStrategy`). Set kernel `Actor::supervisor_strategy` to a stop strategy. Delivering the failure cause in `ChildFailed` waits on #714 (§2, row 5 of the plan).

**Message carrier box.** Kernel `Message` requires `Any + Send + Sync` and exposes its payload only through `downcast_ref`. Typed `T` requires only `Send` (matching `Behavior<T>` and `ActorRef<T>`). We send `T` inside a carrier box holding `spin::Mutex<Option<T>>`, and the receiving adapter takes the value out once.

Paths where kernel clones the carrier box and what each path sees:

| Path | What it sees |
|:--|:--|
| Message sent to a stopped actor (routed to dead letters) | Unconsumed box, payload present |
| Message marked unhandled by the adapter | Extracted value repacked into a fresh box, payload present |
| Remaining messages sent to dead letters by stash (`send_to_dead_letters`) | Fresh box, payload present |
| Event stream delivery (T7) | Subscribers read via `downcast_ref` without taking the value; only the target adapter takes it |

The `message` field of `UnhandledMessage` and `DeadLetter` holds this carrier box. Because a behavior receives messages by value, when the behavior itself returns unhandled, the adapter no longer holds the value. In that case, the `UnhandledMessage` emitted by the adapter carries an empty box (upstream emits a reference to the same message). Messages taken from stash are cloned by stash, so their boxes still hold the value. How to expose payloads is decided in T7 (#1396).

**Type-erased children.** Only `ChildBehavior::new::<U>` knows the child's type `U`. There we capture a function that builds kernel `Props` for `ActorAdapter<U>` and a function that wraps `Box<dyn Any + Send>` into a carrier box for `U`. Kernel context `spawn_child` uses both functions so that every child adapter receives a single carrier box type.

**Anonymous child names.** Upstream `spawnAnonymous` calls classic `actorOf(props)`, and classic assigns the name. The adapter likewise delegates to kernel anonymous spawn (passing the parent's stop strategy to `actor_of_with_strategy`). Kernel rejects user names starting with `$` (matching upstream `checkName`), so typed cannot generate an anonymous name and pass it to named spawn. Upstream names anonymous children `$a`, `$b`, and so on using a per-parent base64 counter, whereas kernel uses a system-wide decimal counter (`$4` and similar). That is kernel bug #1356, and typed inherits the same divergence. Tests checking anonymous names will be added in the PR that fixes #1356.

**`stop`.** Following upstream `ActorContextAdapter.stop`, stop the child if its path's parent is self (do nothing if already stopped). Panic with the upstream `IllegalArgumentException` message telling the caller to return `Behaviors.stopped` if stopping self, or stating that the target is not a child otherwise.

**Death pact.** Typed `Behavior::interpret_signal` panics with a string on an unhandled `Terminated`. Kernel records `FailureKind::DeathPact` via `context.unhandled(Terminated)`. Both cause the typed parent's stop strategy to stop the child, so S1 produces the same outcome. Aligning the cause type waits on #714.

### System (upstream `ActorSystem.scala`, `ActorSystemAdapter.scala`)

`ActorSystem<T>` lives in the `system` module of `fraktor-actor-typed-kernel`. It calls kernel `ActorSystem::with_guardian` with `Props` for the guardian's `ActorAdapter<T>`. The caller supplies the boundary (typed is `no_std`, and the bundle builds the boundary).

- `tell` sends to the guardian (upstream `ActorSystem[T]` is an `ActorRef[T]`).
- `system_actor_of(behavior, name)` delegates to kernel `system_actor_of`.
- Provides `terminate`, `when_terminated`, `name`, and `classic` (upstream `toClassic`).

Upstream `GuardianStartupBehavior` defers starting the guardian behavior until the system is ready. Kernel `with_guardian` starts the cell of the guardian before the extensions, as upstream does, so the typed layer has a `GuardianStartupBehavior` of its own. S1 left it out, because `with_guardian` then started the cell after the extensions; #2720 added it. `GuardianStopInterceptor`, which upstream wraps around the user behavior there, terminates the system when a message or a signal stops the guardian, so that the coordinated shutdown runs (#2722).

### Test kit (upstream `ActorTestKit.scala`, `internal/TestKitUtils.scala`, `internal/TestProbeImpl.scala`, `TestKitSettings.scala`)

Lives in the `actor_test_kit` and `test_probe` modules of `fraktor-testkit-typed` (§3.3 of the plan).

- **System assembly.** Like classic `FraktorSpec`, assemble the system with the bundle's `ChannelBoundary` and call `attach_wait_driver`.
- **Driving execution.** Upstream runs actors on dispatcher threads while the test thread waits on a queue. Fraktor's classic test kit drives the system one step at a time on the test thread while waiting (`TestKitBase::receive_one`). Typed follows the same loop, calling `run_one` to dispatch one item and waiting briefly on the boundary when idle.
- **`ActorTestKit`.** The guardian matches upstream `ActorTestKitGuardian.testKitGuardian`. `spawn` and `stop` send a command to the guardian and wait for the reply (upstream uses ask; because T2 ask is not present yet, the command carries a reply slot and drives the system until filled, giving the same external behavior). If spawn fails, return a stopped anonymous actor as upstream does. `stop` has the guardian call `watch_with` and `stop`, then reply when stopped. Timeouts fail with the upstream message.
- **`TestProbe`.** Spawns upstream `TestProbeImpl.testActor`'s behavior as a system actor (`system_actor_of`, named `<name>-<sequence>`). Messages go into one queue and `Terminated` into another. `expect_terminated` asks the probe actor to watch the target and then waits. Upstream casts `ActorRef[M]` to mix in `WatchActor` and `Stop`; here we use a probe command enum and a ref wrapper for `M`.
- **`TestKitSettings`.** Uses upstream `reference.conf` defaults (`single-expect-default` 3s, `expect-no-message-default` 100ms, `default-timeout` 5s, `system-shutdown-default` 10s, `throw-on-shutdown-timeout` true, `timefactor` 1.0).

## Dependency direction

`fraktor-testkit-typed` depends on the `fraktor-actor` bundle to assemble a system (§3.3 of the plan, and `issue-1200-actor-typed-t0a.md`: expand the dependency and both tables together when T1 needs them). Add the same line to `ALLOWED` in `scripts/check_crate_dependencies.py` and `allowed_crates` in `tools/actor-architecture`, and update the negative control to reject `testkit-typed` touching an adaptor directly. `fraktor-actor-typed-kernel` still depends only on kernel and port. Neither depends on classic `fraktor-testkit`.

Kernel `sync::Arc` aliases `alloc::sync::Arc` on targets with pointer-width atomics and `portable_atomic_util::Arc` otherwise (`crates/actor/kernel/src/kernel/sync.rs`). Typed passes `alloc::sync::Arc` into public kernel entry points such as `with_guardian`'s boundary. The CI `no_std` target `thumbv7em` has pointer-width atomics, so both types match. When adding `thumbv6m` without atomics (#243), typed will need to adopt the same alias as kernel.

## Blast radius (shared roots and similar paths)

| Path | Relation to this change |
|:--|:--|
| Kernel `ActorRef::uid` (`pub(crate)` to `pub`) | Adds one public method. Verify all crates depending on kernel with `check_pr.sh` |
| Adding `classic_ref` to typed `ActorRefImpl` (default `None`) | Implemented by `AnyActorRef` and `NothingRef` (typed), `InboxRef` and `AnyInboxRef` (testkit-typed). The two wrappers delegate inward |
| Adding two functions to `ChildBehavior` | `StubbedActorContext` spawn uses only `downcast` and stays unchanged |
| Typed `ActorContext` trait | Implemented by adapter and `StubbedActorContext`. Stages that change the trait (S4 `children`, `child`, `system`) update both. Stub `system` is #1363 |
| Classic `FraktorSpec` system assembly and `TestKitBase::receive_one` loop | Typed test kit mirrors the pattern. `fraktor-testkit` is not modified or shared (consult operations before sharing) |
| The two dependency tables | Only the `testkit-typed` row changes |

## Tests and MBT

- S1 and S2: place adapter and test kit tests in `crates/actor-typed-testkit/bundle/tests/actor_test_kit_test.rs` (auxiliary tests, not upstream specs). Verify test kit failure cases (wrong message, timeout, message arrived on `expect_no_message`, actor did not stop, different actor stopped) against upstream error messages. Verify that an `Arc` captured by a behavior yields `Weak::upgrade().is_none()` after system shutdown (per the `Arc` rule in `CLAUDE.md`).
- S3: `tests/stash_spec.rs`. Ledger `StashSpec` records 8 ported cases; the remaining 11 wait on #1397 (T4), #1395 (T5), and #1396 (T7) and stay red.
- MBT: the adapter lifecycle flow (which behavior receives `PostStop` after returning `stopped`) is stateful. The `.qnt` spec and Rust replay will be added after spec porting (owner decision, 2026-12-06).

## Verified findings

- Changing the adapter to store `stopped` itself instead of retaining the behavior that returned `stopped` fails `post_stop_goes_to_the_behavior_that_returned_stopped` (verified locally and reverted).
- Spawning two anonymous children through the typed adapter assigns system-wide decimal names instead of `$a` and `$b` (#1356).

## Open items

- Typed `ActorSystem` `printTree`, `settings`, and extensions (T7)
- How to expose carrier-box payloads inside `UnhandledMessage` and `DeadLetter` (#1396)
- `ChildFailed` cause (#714)

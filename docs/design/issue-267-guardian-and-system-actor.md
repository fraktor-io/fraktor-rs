# Design of user-provided guardian construction and `systemActorOf` (#267, #734, #1206)

English | [日本語](./issue-267-guardian-and-system-actor.ja.md)

Status: Design. The `systemActorOf` equivalent (#1206) is implemented in the same PR as this document. The constructor accepting a user guardian (#734) is implemented in a follow-up PR.

Pinned revisions: fraktor-rs `main` `89827d88e825`, Pekko v2.0.0 `9fbd2283b1cf`. Line numbers are relative to `crates/actor/kernel/src/kernel/` for fraktor and `actor/src/main/scala/org/apache/pekko/actor/` for Pekko.

## Purpose

The `actor-typed` plan (`docs/design/actor-typed-plan.md` §2 facets 2 and 20, §5.3) identified two kernel entry points that typed tests running on the system (T1 onward) wait on:

1. Creating a system with a user-supplied guardian (#267 question 3, #734 `ActorSystemSpec` case 19)
2. An entry point corresponding to `systemActorOf` (#1206, used by typed `TestProbe` and receptionist)

This document answers the three questions in #267 and defines the shape and behavior of both entry points.

## Decisions

- **`systemActorOf`.** Add `ActorSystem::system_actor_of(props, name)` and `WeakActorSystem::system_actor_of(props, name)`. They create a named child under `/system` and return rejections as `ActorCreationError` (§3).
- **Constructor accepting a guardian.** Add `ActorSystem::with_guardian(name, boundary, setup, guardian: Props)`. This corresponds to `guardianProps` on upstream `ActorSystemImpl`, which is `private[pekko]`. Because `typed` calls it from another crate, fraktor exposes it as `pub` (operational decision, 2026-12-05). Existing signatures remain unchanged (§4).
- **`/user` in a custom-guardian system.** Make `/user` a real cell built from the provided `Props` rather than the built-in pseudo-guardian. Keep the `/user` handle identifier unchanged (§4.2).
- **Rejecting external top-level creation.** Add `UnsupportedOperation(UnsupportedOperationException)` to `ActorCreationError`, mapping 1:1 to upstream `UnsupportedOperationException` (operational decision Option A, 2026-12-05). Update exhaustive matches (§4.4).
- **Defer #267 question 1 (passing an execution context) to #256** (§2).
- **#267 question 2 (reading guardians).** Add `ActorSystem::guardian()` and `system_guardian()` in the #734 PR to match upstream `ExtendedActorSystem.guardian` and `systemGuardian` (`ActorSystem.scala:764`, `:769`). Do not add an API to read the guardian's dispatcher because upstream has no public API for it; decide that in #256 (§2).

## 1. Upstream behavior

| Aspect | Upstream (Pekko v2.0.0) |
|:--|:--|
| Providing a guardian | `ActorSystemImpl(name, config, classLoader, defaultExecutionContext, guardianProps: Option[Props], setup)` (`ActorSystem.scala:827-834`). `@InternalApi private[pekko]`. Typed `ActorSystem.createInternal` calls it with `guardianProps = Some(PropsAdapter(GuardianStartupBehavior(...)))`. |
| Constructing `/user` | `LocalActorRefProvider.guardian` (`ActorRefProvider.scala:565-591`). Directly creates a `LocalActorRef` from the provided `Props` without consulting the deployer and without turning it into a router. Parent is the root guardian. If `Props` specifies `DispatcherSameAsParent`, uses the default dispatcher; otherwise uses the `Props` dispatcher. Uses the `Props` mailbox. |
| Built-in `/user` | Creates `Props(classOf[LocalActorRefProvider.Guardian], guardianStrategy)` on the internal dispatcher. |
| Startup order | `_start` (`ActorSystem.scala:1090-1110`): `provider.init` starts root, makes `/system` watch `/user`, and makes root watch `/system` (`ActorRefProvider.scala:620-627`). This creates `/user` and `/system`. Dead-letter listener, unsubscriber, and extensions follow in order. |
| Rejecting external creation | `actorOf(props)` and `actorOf(props, name)` (`ActorSystem.scala:944-967`). Throw `UnsupportedOperationException` when `guardianProps` is present. The message varies depending on whether the guardian is typed (`isTypedGuardian`, `:1366-1367`). |
| Guardian termination | `/system` watches `/user` and enters shutdown on `Terminated(/user)` (`ActorRefProvider.scala:346-377`). Root then stops and the system terminates. |
| Guardian failure | The parent root guardian's `rootGuardianStrategy` maps every failure to `Stop` (`ActorRefProvider.scala:525-529`). `/user` stops and the system terminates as above. `whenTerminated` does not fail because root itself did not fail. |
| `systemActorOf` | `systemGuardian.underlying.attachChild(props, name, systemService = true)` (`ActorSystem.scala:941-942`). Validates the name with `checkName`. |
| `systemService` | `LocalActorRefProvider.actorOf` (`ActorRefProvider.scala:665-700`) accepts the parameter but ignores it in the body. Deployment is resolved via `lookupDeploy`. |
| `/system` supervision | `systemGuardianStrategy = SupervisorStrategy.defaultStrategy` (`ActorRefProvider.scala:539`). |

## 2. Answers to the three questions in #267

### Question 1: Entry point for passing an execution context to the system

Upstream passes the `ExecutionContext` used by the default dispatcher through `ActorSystem(name, config, classLoader, defaultExecutionContext)` and `BootstrapSetup.defaultExecutionContext`. In fraktor, where the dispatcher runs is decided in #256 (#234 stage 5, the `std` thread-pool dispatcher). Currently the kernel only has a manual dispatcher and no external execution target.

Answer: **Pass it as a value inside `ActorSystemSetup`**. Upstream `BootstrapSetup` is an element of `ActorSystemSetup`, and fraktor also passes configuration through typed setup (`ActorSystem::with_setup`). Do not add a new constructor parameter. Define the value type, how the dispatcher uses it, and its implementation in #256.

### Question 2: Reading guardians and which dispatcher a guardian runs on

Upstream's public entry points are `ExtendedActorSystem.guardian` and `systemGuardian` (`ActorSystem.scala:764`, `:769`), both returning `InternalActorRef`. `ActorSystemDispatcherSpec` reads the guardian's dispatcher via `guardian.asInstanceOf[ActorRefWithCell].underlying.asInstanceOf[ActorCell].dispatcher.id`. That is an internal-type cast, not a public API.

Answer:

- Add `ActorSystem::guardian() -> ActorRef` and `ActorSystem::system_guardian() -> ActorRef` as 1:1 public counterparts to upstream. Although `resolve_actor_ref(&root.with_child("user"))` currently retrieves the same handle, typed system `tell` sends to the guardian (`ActorSystemAdapter.tell`), so named methods are appropriate. Add them in the #734 PR.
- Do not add an API to read the guardian's dispatcher. Upstream has no public API for it, and our rule forbids adding test-only APIs. Decide how to port that `ActorSystemDispatcherSpec` case after #256 introduces dispatcher identifiers. #267 closes once this design lands on `main`, including this deferral and routing Question 1 to #256 (operational decision, 2026-12-05).

### Question 3: Constructor accepting a user-supplied guardian

Answer: `ActorSystem::with_guardian(name: &str, boundary: Arc<dyn ShardBoundary>, setup: ActorSystemSetup, guardian: Props) -> Self`. Behavior is specified in §4.

## 3. Entry point corresponding to `systemActorOf` (#1206)

```rust
impl ActorSystem {
  pub fn system_actor_of<'name>(
    &mut self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, ActorCreationError>;
}

impl WeakActorSystem {
  pub fn system_actor_of<'name>(
    &self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, ActorCreationError>;
}
```

- Use `ActorNameArg` for the name argument, matching `actor_of_named`. `None` corresponds to upstream `null` and fails with `actor name must not be null`.
- Upstream throws exceptions on rejection. Fraktor returns `ActorCreationError`, matching named creation (`actor_of_named`).
- Place the methods in `actor_system/actor_system_guardians.rs`. Like `async_drive.rs`, put `impl ActorSystem` in a sibling module of `actor_system_value`, because `actor_system_value.rs` is near the `aislop` line limit and adding a child module would make it non-leaf and violate `module-wiring` for `pub use`. The implementation calls `try_spawn_system_actor` on the executor, which delegates to `try_spawn_child_from_weak` with the `/system` handle as parent. Supervision uses the default strategy (upstream `systemGuardianStrategy`). For non-router `Props`, apply deployment mailbox and dispatcher via `deployed_props`, the same as `/user` creation. For router `Props`, apply no deployment (`deployed_props` returns early). The existing gap where deployment routers such as `FromConfig` are not applied is shared with `/user` creation and will be fixed in #1168.
- `try_spawn_child_from_weak` previously checked child names in the tree (`has_child_name`) only under `/user`. Check names under `/system` in the tree as well, because system-created actors such as the dead-letter listener also live under `/system`.
- Actors can call this method from inside an actor by obtaining `WeakActorSystem` via `ActorContext::system()`. Typed `TestProbe` and receptionist use this path.

Place tests in `crates/actor/bundle/tests/system_actor_of_test.rs`. Verify that the path is `/system/<name>`, name validation (in-use, empty, invalid, `null`), independent name spaces between `/user` and `/system`, rejection on a terminated system, stopping after `/user` actors during shutdown, and invocation through the weak handle from inside an actor.

Do not reject creation while `/system` is in the shutdown phase waiting for hook replies. Upstream `SystemGuardian` calls `context.stop(self)` only after every hook replies (`ActorRefProvider.scala:373-377`). Until then the child table is not terminating, so `attachChild` accepts creation (`makeChild` in `dungeon/Children.scala` checks only `childrenRefs.isTerminating`). Fraktor likewise accepts creation until `/system` begins stopping (`system_guardian_down`).

MBT: `systemChild` in `system_termination.qnt` models shutdown ordering of `/system` children. Update its replay (`system_termination_mbt_test.rs`) to spawn `systemChild` via `system_actor_of` and confirm with the existing replay and negative control that children created through the new entry point stop in model order. Because the creation entry point itself holds no state, do not add a new `.qnt` file.

## 4. Constructor accepting a user guardian (#734)

### 4.1 Data representation

Store the `/user` handle in the executor's `SharedTables` as a write-once `spin::Once<ActorRef>`.

- In a default system, populate it at executor creation with the cell-less pseudo-guardian handle as before.
- In a custom-guardian system, leave it unset at executor creation. During system startup (`ActorSystem::start`), after installing `setup`, call `install_user_guardian(props)` to install the cell for the provided `Props` and store its mailbox-backed handle. Install it after `setup` because mailbox selection reads `DispatchSettings` from `setup`.
- Distinguish the two modes by whether the `/user` handle has a mailbox (`has_provided_user_guardian`). Do not add a separate flag.
- Guard pseudo-guardian branches using `builtin_user_guardian()` (returns the `/user` handle only in a default system) and `is_user_guardian` (true only in a default system).

`ManualExecutor::with_user_guardian` receives the `/user` key only in a default system. Insert the pseudo-guardian into the tree as `/user` only in a default system. For a custom guardian, `install_actor` places the cell under root.

### 4.2 Pseudo-guardian behaviors and handling with a custom guardian

`deliver` (`executor/executor_value.rs`) looks up the destination mailbox first and enters the guardian branch only when none is found. When `/user` has a cell, regular messages addressed to `/user` go to that cell and never reach `handle_guardian_message`.

| Pseudo-guardian behavior | Default system | Custom-guardian system |
|:--|:--|:--|
| `StopChild` (`ActorSystem::stop` on a top-level actor) | Executor stops the child. | Delivered to the cell as a normal message, matching upstream. Upstream `autoReceiveMessage` does not handle `StopChild` (`ActorCell.scala:587-601`), so if the cell does not handle it, it is unhandled and the child does not stop. |
| `Kill` | Terminates the system as a guardian failure. | Cell raises `ActorKilledException`. Root's strategy maps it to `Stop`, terminating the system. |
| `PoisonPill` | Stops the guardian and terminates the system. | Cell stops and terminates the system. |
| `Identify` | Executor replies. | Normal cell `Identify` handling. |
| Watch delivery (`UserGuardianWatchDelivery`) | Executor runs the guardian hook. | Unused. Handled by the cell's death watch. |
| Notifying watchers of the guardian | Executor notifies when the `/user` branch finishes. | Notifies when the cell finishes. Does not re-notify when the `/user` branch finishes. |
| `user_guardian_*` flags | Used. | Used for the end of the system only. The cell itself knows when it refuses a child: it creates children until it handles its stop (`dungeon/Children.scala:313-314`). |
| `stop_user_guardian` | Stops top-level actors and schedules termination if empty. | Asks the cell alone to stop (`dungeon/FaultHandling.scala:188`). The cell stops its children and then itself, and its end schedules termination. Once the cell has ended, nothing is left below `/user`, so termination is scheduled at once. |
| Guardian termination | Executor calls `guardian_stopped`. | Cell termination (`finish_terminate`) calls `guardian_stopped` and schedules termination. |
| Top-level child termination hook | Executor runs the guardian hook. | Not run. Handled by the cell's `ChildTerminated`. |
| `ManualExecutor` `/user` turn | Orders envelopes addressed to the guardian. | Unused because messages to `/user` enter its mailbox. |
| `guardian_strategy` (`GuardianSupervisorStrategy` from setup) | Supervises top-level children. | Unused. The cell's `supervisor_strategy` supervises its children. |
| External `actor_of`, `actor_of_named`, `try_actor_of` | Accepted. | Rejected with `UnsupportedOperation`. |
| `ActorContext::system().spawn_child(/user, ...)` | Accepted. | Accepted as a normal child whose parent is the cell. |

### 4.3 Creation and startup order

- Create the cell without consulting the deployer and without turning router `Props` into a router (matching upstream `new LocalActorRef`).
- If `Props` does not specify a dispatcher, use the default dispatcher. Because fraktor has no internal dispatcher yet, there is no observable difference from the default system; revisit after #256.
- Install the guardian cell during startup and enqueue its `Create` before the default loggers and the extensions (`start_user_guardian`), as upstream's `provider.init` does (`ActorRefProvider.scala:565-591`, `:620-627`). From then on its mailbox takes messages, and a start that fails stops the guardian like any other actor (#2720). On a dispatcher with threads, `pre_start` runs beside the construction. A guardian that stops at once can therefore make the start fail, as upstream. On a system that its callers drive, the mailbox is offered to them only when `with_guardian` has finished (`offer_user_guardian`), so `pre_start` runs when the user first drives the system. Either way `with_guardian` returns even if a guardian continuously sends messages to itself. Typed `GuardianStartupBehavior` holds back every message until `Start`, which is sent after system creation, and starts the user behavior only then.

### 4.4 Rejecting external creation

- Add `UnsupportedOperation(UnsupportedOperationException)` to `ActorCreationError`. Place the new `UnsupportedOperationException` type under kernel `actor`.
- Use upstream's classic error messages: `cannot create top-level actor [<name>] from the outside on ActorSystem with custom user guardian` for named calls, and `cannot create top-level actor from the outside on ActorSystem with custom user guardian` for unnamed calls.
- Upstream checks the guardian `Props` class name to detect a typed guardian and emit the typed message (`isTypedGuardian`). Because fraktor has no typed crate yet, **decide the typed message in the PR that builds the typed system**. One option is an entry point for the typed constructor to tell the kernel that the guardian is typed. For now, keep only the classic message.
- Order relative to name validation: upstream checks `guardianProps` before calling `attachChild`, rejecting before validating the name. Fraktor also rejects before name validation. Because upstream `actorOf(props, null)` rejects with `[null]` in the message, `actor_of_named(props, None)` rejects with the same message.
- List every file whose exhaustive `match` was updated in the #734 PR description (per operational guidance).

### 4.5 Termination behavior

- `terminate()`: stops the `/user` cell. The cell stops its children before stopping itself. When the cell finishes, `/user` is considered down and shutdown proceeds to the `/system` phase. Order matches the default system (`/user` branch, `/system` branch, root).
- Guardian self-stop (`context.stop(self)` or `PoisonPill`): upstream `/system` receives `Terminated(/user)` and enters shutdown. In fraktor, cell termination schedules system termination when the stopping cell is `/user`. `/system` gets that end as a message, too, and stops its actors in the turn in which it takes it. So an actor below `/system` first handles what it was sent before, as on one upstream dispatcher thread (#2722). When no work is left, there is nothing to wait for, and the end goes on at once. On a system that its callers drive, the message passes the shard boundary. A full boundary (that of Embassy has a limit) drops it, and the end then goes on without this turn.
- Guardian failure: the parent root strategy is `Stop`. Fraktor's root is a pseudo-guardian, so a failure on a cell whose parent is root is handled as `Stop`. `when_terminated` resolves with `Ok`.
- An end that begins at `/system` or `/`, by a stop, a `PoisonPill` or a `Kill` (#2686): upstream root watches `/system` and stops after it (`ActorRefProvider.scala:327`, `:625`), and an actor that stops asks each of its children to stop (`dungeon/FaultHandling.scala:188`). So the cell is asked to stop too. In fraktor, `system_guardian_ended` marks root as stopping, tells the watchers of `/system`, and calls `stop_user_guardian`. A cell that is handling a message finishes it first and may create children meanwhile. They stop with the cell.
- `when_terminated` resolves with an error only when root itself has failed. Pekko's `whenTerminated` never completes then, because nobody takes the notice of root's end after the failure (`ActorRefProvider.scala:462`, `:482-491`). #2688 removes this difference. Root has stopped once `/system` has ended, so it takes no `Kill` (which becomes a dead letter) and decides about no failure after that (`dungeon/FaultHandling.scala:200-203`).

### 4.6 MBT

The model is `crates/actor/bundle/specs/custom_guardian.qnt`. `system_termination.qnt` models the default system's shutdown stages (hooks, `/system` stage, failure ordering) in detail, and adding custom-guardian inputs there would duplicate the model.

- Inputs: external creation, message to guardian, a message that keeps the guardian busy, the children it creates meanwhile, its return from that message or its failure in it, guardian self-stop, `PoisonPill`, guardian failure, `terminate`, and a stop, a `PoisonPill` or a `Kill` for `/system` and for root.
- Invariants: external creation is always rejected; the guardian gets every child it asks for; system termination coincides with guardian termination and waits for nothing but a busy guardian; no child stops while the guardian goes on; `post_stop` order is child, guardian, `/system` actor when `/user` ends first, and `/system` actor, child, guardian when `/system` does; `when_terminated` is an error only when root has failed.
- Replay: `crates/actor/bundle/tests/custom_guardian_mbt_test.rs` walks through the model with `quint-connect` on a system created with `with_guardian` and compares every step against the model. It does so twice: on a system driven by hand, where the guardian is never busy, and on a thread pool that nobody drives.
- Negative controls: the broken steps are in the model (`brokenStep` and the `bug…Test` runs). Verify that the replay rejects each of them at the altered step.
- Left open: when root is stopped or killed, upstream asks `/system` and `/user` at once. So the model says nothing about the place of the `/system` actor in the `post_stop` order then.

Port case 19 to `crates/actor/bundle/tests/actor_system_spec.rs` (upstream `ActorSystemSpec.scala:394-411`). Place behavioral tests in `crates/actor/bundle/tests/custom_guardian_test.rs`.

## 5. PR split

| PR | Contents | Issues closed |
|:--|:--|:--|
| 1 | This design, `system_actor_of`, its tests, switching `system_termination` replay | #1206, #267 |
| 2 | `with_guardian`, `guardian()`, `system_guardian()`, `UnsupportedOperation`, case 19, `custom_guardian.qnt` with replay and negative controls | #734 |

By operational decision (2026-12-05), #267 closes once this design lands on `main`. The independent design review condition was removed per the owner's rule that no separate independent verification pass runs (see #267 comments).

# #1291: Make Guardian-Parented Spawns and `system_actor_of` Asynchronous per Upstream

English | [日本語](./issue-1291-guardian-attach.ja.md)

Issue #1205 (`docs/design/issue-1205-top-level-async-spawn.md`) aligned `ActorSystem::actor_of` with upstream `attachChild` (`async = true`). This issue fixes the remaining entry points that still had the same divergence.

## Upstream

- `systemActorOf` calls `systemGuardian.underlying.attachChild(props, name, systemService = true)` (`ActorSystem.scala:941-942`). Like `actorOf`, it uses `async = true`: the ref is returned immediately, and the cell is initialized via `point(catchFailures = true)` during the system guardian's turn to process `Supervise` (`dungeon/Children.scala:63-66`, `ActorCell.scala:730-733`, `RepointableActorRef.scala:112-131`).
- Queue creation failures turn into child initialization failures via `initWithFailure` (`dungeon/Dispatch.scala:117-125`). Because the system guardian uses `systemGuardianStrategy` (`SupervisorStrategy.defaultStrategy`, `ActorRefProvider.scala:539`), `ActorInitializationException` stops the child.
- Pool routees are created by `RoutedActorCell.start` outside `catchFailures`, so a rejection fails the parent guardian's `systemInvoke`, and the root guardian's `rootGuardianStrategy` stops the system (`ActorRefProvider.scala:525-529`).

## Entry points to fix

| Entry point | Before | After |
|---|---|---|
| `ActorSystem::system_actor_of`, `WeakActorSystem::system_actor_of` | Calls `point_child` immediately and logs `now supervising`. Queue creation failure returns `Err(Configuration)`. | Returns the ref immediately and starts the child during the system guardian's turn (`ManualTask::SystemGuardianSupervise`). Queue failure becomes an initialization failure, and pool routee rejection fails the system guardian. |
| `WeakActorSystem::try_spawn_child`, `spawn_child` with built-in `/user` parent | Same as above | Returns the ref immediately and starts the child during the user guardian's turn (`ManualTask::UserGuardianSupervise`). Failure behavior matches `actor_of`. |
| Same with `/system` parent | Same as above | Same as `system_actor_of`. |

Name, state, and configuration validation still return `Err` at the call site, matching upstream `makeChild` and `LocalActorRefProvider.actorOf`.

## Implementation

- `try_spawn_child_from_weak` uses `SpawnOrigin::Attach` when the parent is the built-in user guardian or system guardian. `Attach` reuses the behaviors added in #1205 stages 1 and 2: turning queue failures into initialization failures, deferring pool routee creation to the guardian's turn, and starting head naming indices after the initial routee count. Conditions in `spawn_named_child_under` that allow a missing parent record and skip configuration validation (already checked at the call site) apply to both `External` and `Attach` (`origin.is_deferred()`).
- The `/system` turn uses `ManualTask::SystemGuardianSupervise(child)`. `ManualExecutor::enqueue_system_supervise` inserts it ahead of normal messages addressed to the system guardian, matching upstream priority of system messages over normal messages. `/user` continues to use `enqueue_user_supervise`.
- Turn handling is unified in `supervise_attached(guardian, child)`. If the guardian is already stopped, it cleans up the child with `abort_unstarted_child`. Otherwise it calls `point_child` and logs `now supervising` under the guardian's name.
- Deferred pool setup (`PoolPlan`) stores the parent guardian, and routee rejection fails that guardian via `guardian_failed`.
- `ActorSystemSpec`'s "reliably create waves of actors" spawns 50,000 children under `/user` three times from inside an actor. Because each child enqueues a `UserGuardianSupervise`, scanning the queue in `enqueue_user_supervise` to locate envelopes for the guardian became quadratic and timed out. `ManualQueue` now tracks per-recipient envelope counts and appends to the back when no envelopes exist for the guardian. It also tracks the count of pending `/user` turn tasks so `has_runnable` is decided without scanning the queue. Avoiding repeated scans past leading `Supervise` tasks in `finish_user_turn`, `return_run`, and `enqueue` removed the second quadratic bottleneck (CI previously exceeded 20 seconds; after the fix it runs in about 3 seconds locally, matching pre-change performance).

## Out of scope

- When the parent is a user-supplied guardian (a `/user` with its own cell created via `ActorSystem::with_guardian` or similar), it continues to send `SystemMessage::Supervise` and reject queue creation failures at the call site. In upstream, calling `actorOf` on a system with custom `guardianProps` throws `UnsupportedOperationException` (`ActorSystem.scala:943-954`), and children under that guardian are created through the guardian's own `context.actorOf` (`makeChild(..., async = false)`, `dungeon/Children.scala:59-62`). Because `async = false` calls `point(catchFailures = false)` inline, queue failures are thrown back to the caller (`RepointableActorRef.scala:95-101, 112-121`). That behavior already matches upstream and is outside #1291.
- Spawns under the root guardian or non-guardian parents (`External`) are unchanged.
- `try_spawn_test_actor` is unchanged.
- Creating the mailbox queue on the caller thread before returning the ref (#1205 Option A) is fixed in #1292.

## Verification

- Regression tests (`actor_creation_configuration_test.rs`): `system_actor_whose_mailbox_throws_fails_its_initialization`, `weak_handle_child_of_a_guardian_whose_mailbox_throws_fails_its_initialization` (`/user` and `/system`), `system_actor_is_supervised_in_the_system_guardians_turn` (`now supervising` is absent when the ref is returned and appears once the system runs), `system_pool_whose_routee_mailbox_throws_fails_the_system_guardian`, and `terminating_before_the_system_guardians_turn_releases_the_unstarted_child`. The first four fail on the pre-fix implementation.
- MBT: Added `attachSystemWith`, `attachSystemPoolWith`, and four runs to `top_level_attach.qnt`. `top_level_attach_mbt_test.rs` replays `/system` actions through `system_actor_of`. As a negative control, `top_level_attach_rejects_a_refused_system_queue_failure` rejects the `refuse_system_queue` mutant representing pre-fix synchronous rejection. Reverting the three kernel files to `main` locally confirmed that the positive replay fails at `attachSystemWith(true)`.

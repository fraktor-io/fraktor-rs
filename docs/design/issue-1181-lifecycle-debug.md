# #1181 `debug.lifecycle` logs for supervision, startup, restart, and stop completion

English | [日本語](./issue-1181-lifecycle-debug.ja.md)

This document records the fix for [#1181](https://github.com/fraktor-io/fraktor-rs/issues/1181). Continuing from #669 (`stopping`) and #1180 (`now watched by` and `no longer watched by`), it restores the remaining logs controlled by `DebugSettings::with_lifecycle` (corresponding to `pekko.actor.debug.lifecycle`).

## Upstream and current behavior comparison

| Log | Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`) | fraktor-rs `main` (`dde045c25`) |
| --- | --- | --- |
| `now supervising <child>` | Emitted after `handleSupervise` when the parent processes the child's `Supervise` if `!isTerminating`. Source is the parent's path and actor class (`ActorCell.scala:712-719`). Child `init` sends `Create` to self and `Supervise` to parent | Not emitted |
| `started (<instance>)` | Emitted in `create` after `preStart` and `checkReceiveTimeout` (`ActorCell.scala:661-675`) | Not emitted |
| `restarting` | Emitted in `faultRecreate` before `preRestart` when not waiting for children (`dungeon/FaultHandling.scala:98-99`) | Not emitted |
| `restarted` | Emitted in `finishRecreate` after `postRestart` and `checkReceiveTimeout`, before restarting surviving children (`dungeon/FaultHandling.scala:288-290`) | Not emitted |
| `stopped` | Emitted in `finishTerminate` after notifying watchers and calling `unwatchWatchedActors`, before clearing fields (`dungeon/FaultHandling.scala:268-271`) | Not emitted |

## Fix

Publish all five logs through `SharedTables::publish_debug` (`executor_value.rs`), using the actor's path as the source and `ActorEntry::log_class` as the class. Because Rust has no equivalent to JVM `toString` (`ClassName@hash`), display the actor type name (`core::any::type_name`) for the `started` instance.

Emit `now supervising` when the parent processes the child's `Supervise`, matching upstream. fraktor has two child startup paths.

- `WeakActorSystem::try_spawn_child` and `system_actor_of` (`SpawnOrigin::External`) already send `Supervise` to the parent and point the child's mailbox on the parent's turn. `handle_supervise` emits the log there. When the parent is a cell-less guardian with no turn, emit the log immediately when pointing the child.
- `ActorContext::actor_of`, `ActorSystem::actor_of`, and `TestActorRef` (`Explicit` and `Inherited`) previously created the child with its mailbox already pointed and sent only `Create`. Now they also send `Supervise` to the parent after `Create`, matching upstream `init`. Because the child's mailbox is already pointed, `point_child` on the parent's turn is a no-op and only the log runs. If the parent is terminating, no log is emitted, matching upstream (`abort_unstarted_child` also leaves an already pointed mailbox untouched). If the parent is a guardian, emit the log immediately.

An earlier prototype buffered lines for children created during parent execution and flushed them at the end of the parent's `invoke` and `system_invoke`. That workaround simulated upstream's system message order (processing a child's `Supervise` after the parent's `Create`) with extra state solely for logging. Sending `Supervise` as upstream does lets the parent's system message queue determine the timing directly, so the pending list was removed.

## Verification

- `an_actor_must_log_supervision_events_if_requested` and `an_actor_must_log_life_cycle_events_if_requested` in `crates/fraktor-actor/tests/logging_receive_spec.rs` (upstream `LoggingReceiveSpec.scala:207-229, 255-318`). Both fail on pre-fix `main` with `fishForSpecificMessage` timeout. Because the full `now supervising` text in the LifeCycle case depends on the display difference in #1332, the ledger keeps it in `tests_not_counted` until #1332 closes and does not count it as ported or passing.
- `each_start_path_publishes_now_supervising_once_from_the_supervisor` in `crates/fraktor-actor/tests/lifecycle_stopping_debug_spec.rs` checks that all four startup paths (`ActorSystem::actor_of` via guardian, `ActorContext::actor_of`, `WeakActorSystem::try_spawn_child` via parent `Supervise`, and `system_actor_of` via `/system` guardian) emit `now supervising` once from the correct source.
- `parent_logs_started_before_now_supervising_a_child_from_pre_start` in the same file checks that a parent spawning a child in `pre_start` logs `started` before `now supervising`. Logging immediately upon spawn fails with `["now", "started"]`.
- `explicit_failure_stop_with_child_publishes_error_then_stopping_debug` in `crates/fraktor-actor/tests/fsm_test.rs` checks that an FSM with lifecycle logging enabled emits `started`, `now supervising`, and `stopped` in upstream order.

Because the added `Supervise` enters the parent's system message queue and interacts with parent stop, restart, and child stop ordering, MBT verifies it. `crates/fraktor-actor/specs/death_watch_debug.qnt` (the lifecycle debug specification from #1180) adds a `supervision` variable for the parent's `Supervise` turn and three actions: `startParentWithChild` for a parent's `Create` that spawns a child in `pre_start` followed by its `Supervise` turn, `spawnFromMessage` for a child spawned from a message, and `stopThenSpawn` for a parent that stops itself before spawning a child. `supervisionInvariant` states that `now supervising` is emitted only when lifecycle logging is enabled, only after the parent's `started`, and never from a terminating parent.

`crates/fraktor-actor/tests/death_watch_debug_mbt_test.rs` replays `supervisionOrderTest` and `supervisionDisabledTest` against the real system. Both negative controls are rejected by replay.

- `noSuperviseTest` (omitting `Supervise`): at `startParentWithChild`, the model expects only `started`, whereas the implementation also emits `now supervising`.
- `logWhileStoppingTest` (logging while the parent is stopping): at `stopThenSpawn`, the model expects `now supervising`, whereas the implementation does not emit it.

MBT #1181: bug-1181 (`supervisionOrderTest` in `death_watch_debug.qnt`)

## Remaining differences

- `started` displays the actor type name instead of JVM `toString`.
- The child reference formatted by the kernel is `Actor[<path>#<uid>]`, unlike upstream `TestActorRef`'s `TestActor[<path>]` (#1332).
- Upstream logs top-level children when the guardian processes `Supervise`, whereas fraktor's guardian has no cell and logs immediately upon child creation. Upstream also attaches the guardian's actor class (such as `LocalActorRefProvider.Guardian`), whereas fraktor's guardian has no actor class and omits it (both tracked in #1205).
- The upstream LifeCycle test counts `Kill` errors with `EventFilter[ActorKilledException](occurrences = 1).intercept`. Because this system lacks `EventSinkRegistry`, the test subscribes a function ref to the event stream and asserts exactly one `ActorKilledException` error.

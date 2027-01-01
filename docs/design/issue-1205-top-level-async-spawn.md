# #1205 Make top-level actor creation asynchronous as in upstream

English | [日本語](./issue-1205-top-level-async-spawn.ja.md)

Pinned revisions: main `26e8f7b94`, Pekko v2.0.0 (`git -C "$PEKKO_REPO" show v2.0.0:<path>`).

## 1. Upstream flow

`system.actorOf` creates a child with `async = true` through the user guardian's `attachChild` (`ActorSystem.scala:944-958`, `dungeon/Children.scala:63-66`).

1. `makeChild` reserves the name and calls `provider.actorOf(..., async = true)` (`Children.scala:279-330`).
2. `LocalActorRefProvider.actorOf` validates configuration on the caller thread (`ActorRefProvider.scala:690-762`): whether the dispatcher exists, whether `getMailboxType` resolves, and for routers, the dispatcher and mailbox types of both router and routees (without applying deployment for the routee's path). Any thrown exception is wrapped in `ConfigurationException` and returned to the caller of `system.actorOf`, and `makeChild` releases the name reservation.
3. Once validation passes, `RepointableActorRef.initialize(async = true)` installs an `UnstartedCell`, sends `Supervise(child, async = true)` to the guardian, and returns the ref (`RepointableActorRef.scala:95-104`). `UnstartedCell` buffers both normal and system messages.
4. On the guardian's turn to process `Supervise`, `handleSupervise` calls `point(catchFailures = true)` (`ActorCell.scala:730-733`, `RepointableActorRef.scala:112-131`).
   - `newCell` constructs the cell, and `init` creates the mailbox queue (`MailboxType.create`). Any failure thrown here is caught by `catchFailures` and turned into `initWithFailure(ex)`. An `UnboundedMailbox` cell receives `Create(Some(ActorInitializationException(self, "failure while creating ActorCell", ex)))` and is supervised by the guardian as a child initialization failure (the default decider stops it and logs once).
   - `cell.start()` is not wrapped in `catchFailures`. For a Pool, `RoutedActorCell.start` creates routees via the head's `context.actorOf` (`async = false`) (`routing/RoutedActorCell.scala:114-128`). Rejection of a routee path deployment or failure of a routee queue throws here and becomes a `systemInvoke` failure of the guardian (`ActorCell.scala:542-544`). The root guardian supervises the user guardian; `rootGuardianStrategy` (`ActorRefProvider.scala:525-529`) logs "guardian failed, shutting down system" and stops it, shutting down the system.
   - `replaceWith` drains buffered messages into the real cell.

`SupervisorSpec`'s "log pre-creation check failures" (L510-546) verifies that for top-level actors (cases 19 and 21), a ref is returned, `ActorInitializationException` is logged once, and the ref terminates. For child actors (cases 20 and 22), `ConfigurationException` with cause reaches the parent's supervision.

## 2. Current state in fraktor

> This section and the ones after it describe fraktor at the pinned revision. Since [#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446) the user guardian is an actor with a cell and a mailbox. It takes messages, `Supervise` and the failures of its children there, and `ManualTask::Envelope`, `UserGuardianSupervise` and `UserTurn` are gone.

`ActorSystem::actor_of`, `try_actor_of`, and `actor_of_named` call `Executor::try_spawn_user`, which spawns synchronously. It creates the queue (`try_spawn_at_reporting` and `try_spawn_router`), registers the actor via `install_actor`, and immediately enqueues `Create`. Both queue creation failure (#722, PR #1244) and Pool routee rejection (#1186, PR #1245) return `Err(ActorCreationError::Configuration)`.

The user guardian has no cell and no mailbox. Normal messages to the guardian enter the executor's task queue as `ManualTask::Envelope` and run through `deliver` to `handle_guardian_message`. Child failures enter the guardian's turn as `ManualTask::UserGuardianFailure`. `ManualTask::is_user_turn` determines guardian turns and prevents two `UserTurn` tasks from running at once.

Deferred startup already exists. `SpawnOrigin::External` (`WeakActorSystem::try_spawn_child`) builds the mailbox with `with_deferred_start(true)`, and the parent receiving `Supervise` calls `point_child` and `Mailbox::point_and_enqueue_create` to enqueue `Create` at the front. Messages arriving before startup are buffered by the mailbox. If the parent has stopped, `abort_unstarted_child` cleans up the child. When the parent is the guardian, however, there is no mailbox, so `point_child` runs inline (synchronously).

## 3. Failure causes and observable behavior

| Cause | Upstream location | Upstream behavior | Current fraktor | After fix |
|---|---|---|---|---|
| Invalid or duplicate name | `makeChild` (`checkName`, `reserveChild`) | Throws to caller | `Err` | Unchanged |
| System or guardian is stopping | `makeChild` (`isTerminating`) | Throws to caller | `Err` | Unchanged |
| Missing dispatcher, unresolvable or incompatible mailbox type, router/routee config (without routee deployment) | `LocalActorRefProvider.actorOf` | Throws `ConfigurationException` to caller | `verify_configuration` returns `Err` | Unchanged |
| Queue creation throws for an actor (including Pool head) | `newCell` -> `init` | Returns ref; child initialization failure (`ActorInitializationException` "failure while creating ActorCell" with thrown cause) | `Err` (#722) | Matches upstream in Stage 1 |
| Pool routee path deployment rejection or routee queue failure | `cell.start()` -> `RoutedActorCell.start` | Returns ref; guardian `systemInvoke` failure (system shuts down) | `Err` (#1186) | Matches upstream in Stage 2 |
| Guardian stops before processing `Supervise` | `Supervise` goes to dead letters | Child never starts | Does not happen (synchronous) | `abort_unstarted_child` in Stage 1 |

Cleanup. In upstream, if `cell.start()` throws, `replaceWith` is never reached. Partially created routees remain children of head and stop with the system when the guardian stops. In fraktor, `guardian_failed(user_guardian)` stops all children of the guardian. Stage 2 tests verify that partially created routees and the unstarted head stop cleanly with no leftovers.

## 4. Design

### 4.1 Split entry points

- `ActorSystem::actor_of`, `try_actor_of`, and `actor_of_named` call a new asynchronous entry point `Executor::try_attach_user`, corresponding to upstream `attachChild`.
- `spawn_named_child` (used from the guardian's own context, such as termination hooks) corresponds to the guardian's `context.actorOf` (`async = false`), so it stays on the synchronous `try_spawn_user`.

### 4.2 Return the ref and prepare the cell on the guardian's turn

`try_attach_user` synchronously checks the name, system state, and `verify_configuration` as before. It then creates the mailbox with `with_deferred_start(true)`, registers the actor with `install_actor` (reserving the name), and returns the ref without enqueuing `Create`. At the same time, it queues `ManualTask::UserGuardianSupervise(child)` for the guardian's turn.

Ordering. Upstream `Supervise` is a system message, so it runs ahead of normal messages queued for the guardian. `UserGuardianSupervise` is inserted before the first `Envelope` addressed to the guardian (or at the back if none exists), preserving FIFO order relative to `UserGuardianFailure`.

When the guardian processes `UserGuardianSupervise`:

- If the guardian is stopping or the system has terminated, call `abort_unstarted_child`.
- Otherwise, call `point_child` and `Mailbox::point_and_enqueue_create`. Stage 2 also prepares Pool routees here.

### 4.3 Turn queue failures into child initialization failures (Stage 1)

Upstream creates the queue on the guardian's turn. A fraktor mailbox receives its queue at construction time and cannot swap it later. We compared deferring queue creation to the guardian's turn (using a buffering queue swapped at point time) against creating the queue on the caller thread and reporting failure as an initialization failure on the guardian's turn.

- Option A (chosen). Create the queue on the caller thread. If `create_queue` panics, catch the payload and construct the mailbox with an unbounded queue (matching upstream `initWithFailure` using `UnboundedMailbox`). Store the creation failure payload on the cell. When `Create` runs, deliver it to supervision as an `ActorInitializationException` initialization failure with the thrown cause. The ref is returned, one log is emitted, the ref terminates, and buffered messages go to dead letters on stop.
- Option B. Wrap `MessageQueue` in an unstarted queue, create the real queue at point time, and transfer buffered messages. The factory runs on the guardian's turn as in upstream, but every `MessageQueue` method (`classify`, `wait_for_room`, `enqueue_first`, and others) must delegate both while buffering and after swapping, and overflow into a bounded queue must be defined.

Option A differs from upstream in two ways: the thread and timing of `create_queue` (caller thread before returning the ref) and the wrapper message text (the constructor failure wording `exception during creation, root cause message: [...]` instead of upstream `failure while creating ActorCell`, because `Failure` and `RestartCause` do not carry custom wrapper text). The observations in `SupervisorSpec` cases 19 and 21 (ref returned, one `ActorInitializationException` log, ref terminated) match. Both differences are recorded as temporary rows in the differences table and tracked for Option B in #1292 (operational decision).

The panic payload from `create_queue` is stored on the cell (`ActorCell::fail_creation`) and rethrown inside the catcher when `Create` runs, reaching supervision through the same initialization-failure path as a constructor panic.

### 4.3.1 Starting a router head

Until `/user` starts it, a top-level router holds every normal message in `RoutedEndpoint::starting` and puts none into the mailbox of its head, as the upstream `UnstartedCell` does (`RepointableActorRef.scala:267-290`). `point_child` starts the head first and then calls `RoutedEndpoint::finish_start` on the thread of `/user`, which opens direct routing and routes what was held, one message after the other (`RepointableActorRef.scala:129-131`, `:242-246`, `RoutedActorCell.scala:145-150`, #4034). When `/user` stops before it starts the router, the held messages go to dead letters. When the executor refuses the start, they stay with the unstarted head (section 4.4).

### 4.4 Turn Pool routee rejection into a guardian failure (Stage 2)

For top-level Pools, defer `prepare_pool_routees` (checking routee path deployments and preparing routee queues) until `UserGuardianSupervise` runs. A rejection becomes a guardian failure via `guardian_failed(user_guardian, ...)` (upstream `systemInvoke` failure, where root stops the guardian and shuts down the system). Because `prepare_pool_routees` fails before registering routees, no partial routees remain. The head stays unstarted, as the upstream `UnstartedCell` does (`RepointableActorRef.scala:112-135`). The guardian does not wait for an unstarted child when it stops (`dungeon/Children.scala:132-146`), and messages buffered on the head stay there and do not go to dead letters (#3039). The child entry point (`ActorContext::actor_of`, `async = false`) keeps returning creation rejection as in #1186.

### 4.5 Out of scope

Spawning under the guardian via `WeakActorSystem::try_spawn_child` and `system_actor_of` (upstream `systemActorOf` also uses `attachChild` with `async = true`) still points inline and returns `Err` on queue failure because the guardian has no mailbox. That matching divergence is split out into #1291.

## 5. Stages and verification

- Stage 1 (§4.1 to §4.3). Pool routees keep synchronous rejection.
  - Regression tests matching `SupervisorSpec` cases 19 and 21 (when a top-level actor or top-level Pool head queue throws, the ref is returned, `ActorInitializationException` is logged once, and the ref terminates). Invert expectations in the top-level queue tests in `actor_creation_configuration_test.rs`. Verify that messages sent between returning the ref and the guardian's turn arrive after `Create`, and that if the guardian stops first, the child never starts.
  - MBT: new `top_level_attach.qnt`. State tracks child phases (reserved, waiting to start, started, init failed, aborted), guardian phase, and the task queue. Invariants: no normal message processed before `Create`, no start before the guardian's turn, no start under a stopped guardian, and queue failures become initialization failures only. Include Rust replay and a negative-control mutant representing pre-fix synchronous startup, registered in `ledger/mbt-targets.json` and `mbt-replays.json`.
- Stage 2 (§4.4).
  - When a top-level pool routee fails deployment, the caller already has the actor reference. The guardian fails and shuts down the system, leaving no head or partial pool. See [`a_top_level_pool_whose_routee_is_refused_fails_the_user_guardian`](../../crates/actor/bundle/tests/deployment_wiring_test.rs).
  - MBT: extend the Stage 1 `.qnt` spec with routee preparation and guardian failure.
- Attach `Closes #1205` and the differences table update to the Stage 2 PR; use `Refs #1205` on Stage 1.

## 6. Relation to #1186 and #722

- #1186 (PR #1245) returned Pool routee rejection as a creation error even at top level to match the synchronous top-level spawn at the time. Stage 2 restores upstream guardian-failure semantics while keeping child creation unchanged.
- #722 PR-A (PR #1244) turned child queue failures into `ConfigurationException` with cause. PR-B (turning top-level queue failures into initialization failures) requires asynchronous spawn and corresponds directly to Stage 1, satisfying #722's top-level completion criteria.
- Because Option A is chosen, the difference "calling `create_queue` on the caller thread before returning the ref" remains as a temporary row in the differences table, tracked by #1292 (operational decision).
- `try_attach_user` rejects spawns once the guardian has started stopping (`user_guardian_stopping`). Upstream guardians set `isTerminating` when handling `Terminate`, causing `makeChild` to throw. Because fraktor's `stop_user_guardian` stops immediately, rejection happens at that point. Children attached before stopping begins buffer `Terminate`, start on the guardian's turn, and immediately stop, matching upstream system-message ordering.

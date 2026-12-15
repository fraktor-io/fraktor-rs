# #1186 Apply deployment sections to Pool routees and propagate rejections

English | [日本語](./issue-1186-pool-routee-deployment.ja.md)

## Purpose

Look up `pekko.actor.deployment` sections when creating Pool routees, and reject Pool creation instead of returning a Pool with missing routees when an overridden configuration is invalid. In #1167, routees did not receive section overrides because `start_pool_routees` discarded routee creation failures.

## Upstream entry point behavior and port mapping

Upstream Pekko v2.0.0 creates routees from `RoutedActorCell.start` via `pool.newRoutee` and the head's `context.actorOf` (`routing/RoutedActorCell.scala:114-128`, `routing/RouterConfig.scala:212`). `context.actorOf` looks up sections with `lookupDeploy = true` (`ActorRefProvider.scala:691-708`). Because `start` runs inside `RepointableActorRef.point`, rejection visibility depends on the entry point used to create the Pool.

| Upstream entry point | Upstream behavior | Port entry point | Port behavior |
|---|---|---|---|
| `context.actorOf` (`async = false`, `dungeon/Children.scala:59-62`) | `initialize` calls `point(false)` synchronously. The routee's `ConfigurationException` is wrapped in `LocalActorRefProvider.actorOf`'s `try` block (`ActorRefProvider.scala:745-762`) into a `ConfigurationException` listing router and routee dispatchers and mailboxes, then thrown to the caller | `ActorContext::actor_of`, `actor_of_with_strategy`, `WeakActorSystem::try_spawn_child`, `spawn_child` | Same. Rejects before registering the head and returns `ActorCreationError::Configuration` (`actor_of_with_strategy` and `spawn_child` panic) |
| `system.actorOf` (`async = true`, `ActorSystem.scala:944-958`) | Returns the ref immediately. When the guardian processes `Supervise`, `point(catchFailures = true)` runs, but `catchFailures` wraps only `newCell` and not `cell.start()` where routees are created (`RepointableActorRef.scala:112-131`). Rejection becomes a guardian `systemInvoke` failure | `ActorSystem::actor_of`, `try_actor_of`, `actor_of_named` | Same (aligned with upstream in #1205). Returns the ref immediately and prepares routees on the user guardian's turn. Rejection triggers `guardian_failed`, stopping the system. See `docs/design/issue-1205-top-level-async-spawn.md` |
| Runtime addition (`ResizablePoolCell`, `AdjustPoolSize`, around `RoutedActorCell.scala:210`) | `context.actorOf` throws inside the head's receive and is supervised as a head failure | `RouterHeadActor`'s `AdjustPoolSize` calling `ActorContext::spawn_pool_routee` | Same. Looks up the section and panics inside the head's receive on rejection (supervised as a failure) |

## Design

- After creating the head mailbox and before registering the head, `Executor::try_spawn_router` prepares initial routees one by one in `prepare_pool_routees`. For each routee, it computes the path (`<head>/$N`), validates the section-overridden `Props` with `verify_configuration`, and creates the routee mailbox. This matches upstream order: head mailbox first, then per-routee validation and mailbox creation.
- If routee validation fails or the routee mailbox queue factory throws (`ConfigurationException` at `ActorRefProvider.scala:720-725`, carrying the thrown value as cause), wrap the routee's `ConfigurationException` in upstream's outer message (`configuration problem while creating [<head>] with router dispatcher [...] and mailbox [...] and routee dispatcher [...] and mailbox [...]`) and return it. Register neither the head nor any routee. This removes the #722 behavior where a routee queue factory failure unwound the raw error while leaving the head registered.
- `PoolRoutees` holds the prepared routees (path, `Props`, and created mailbox). `start_pool_routees` (called inline for synchronous spawns and from `point_child` for external spawns) registers each routee with its prepared mailbox. Because validation and mailbox creation have already succeeded, the only remaining failure is system termination (`is_terminated()`).
- `spawn_pool_routee` (`AdjustPoolSize`) looks up the section, validates it, and panics with `ConfigurationException` on rejection, including when the queue factory throws (a head failure).

## Tests

`crates/fraktor-actor/tests/deployment_wiring_test.rs`:

- A bounded mailbox in a `/pool/*` section applies to routees.
- When a `/pool/*` section names an unregistered dispatcher, `system.actor_of_named` rejects with `Configuration`, includes `with router dispatcher [` in the message, and leaves the name `pool` unused.
- A Pool created through a parent's `context.actor_of` is rejected in the same way.
- A section mailbox also applies to routees added via `AdjustPoolSize`.

`crates/fraktor-actor/tests/actor_creation_configuration_test.rs`:

- When a routee mailbox queue factory throws, both `system.try_actor_of` and a parent's `context.actor_of` reject with the router-level `ConfigurationException`. Its cause is the routee's `ConfigurationException`, whose cause is the thrown value. The name `pool` remains unused.

MBT: `refusedRouteeLeavesNoPoolTest` in `crates/fraktor-actor/specs/router_mailbox_selection.qnt`. Inputs include `routeeDeployment` (a routee section pointing to an unregistered dispatcher) and `routeeQueueThrows` (a routee section pointing to a mailbox whose queue factory throws). Negative controls `withRefusedRouteeDropped`, `withGrowthRefusalIgnored`, and `withRefusedRouteeQueueUnwound` (the pre-fix behavior where a queue factory failure left the head registered) are rejected by the Rust replay `router_mailbox_selection_mbt_test`.

# #1167 Use deployment mailbox and dispatcher during actor creation

English | [日本語](./issue-1167-deployment-wiring.ja.md)

## Purpose

Override `Props` during actor creation using `mailbox` and `dispatcher` from `pekko.actor.deployment` sections. Upstream Pekko v2.0.0 does this in `LocalActorRefProvider.actorOf`. fraktor held a `Deployer` value but did not consult it during actor creation (wiring left out of scope in #195 design §2.3). Out of 33 upstream cases in `ActorMailboxSpec` (#196), 20 verify the queue selected by this override.

## Passing deployment sections

- Make `Deployer` a `Setup` entry. Callers build it with `Deployer::from_sections` and pass it via `ActorSystemSetup::with_setup`. Upstream reads HOCON `pekko.actor.deployment` when constructing `Deployer` (`ActorRefProvider.scala:407`, `Deployer.scala:244-250`). The port accepts typed sections, matching #195.
- Clone the `Deployer` into `Executor` at `ActorSystem` startup. As with `DispatchSettings` and `Dispatchers`, changes made after startup do not take effect.

## Lookup

Upstream looks up entries with `deployer.lookup(path)`, which calls `lookup(path.elements.drop(1))` (`Deployer.scala:252`). It drops the leading element (`user` or `system`) and indexes the remaining elements. The port encapsulates this rule in `Deployer::deployed_props(path, props)`.

## Override table

The table below maps `ActorRefProvider.scala:691-708` to the port. `Deploy.NoDispatcherGiven` and `Deploy.NoMailboxGiven` are represented as empty strings in the port's `Deploy` (`deploy_value.rs`).

| Upstream line | Section dispatcher | Section mailbox | Upstream result | Port |
|---|---|---|---|---|
| 694 | None | None | `props` | Same |
| 695 | `..` | None | `props.withDispatcher(parentDispatcher)` | `props.with_dispatcher("..")`. Rejected as an unregistered dispatcher due to the #256 gap (parent dispatcher inheritance is not implemented yet) |
| 696 | Name | None | `props.withDispatcher(dsp)` | Same |
| 697 | None | Name | `props.withMailbox(mbx)` | Same |
| 698 | `..` | Name | `props.withDispatcher(parentDispatcher).withMailbox(mbx)` | Passes `..` as-is, same as line 695 |
| 699 | Name | Name | `props.withDispatcher(dsp).withMailbox(mbx)` | Same |
| 701-707 | No section | | `props` (parent dispatcher if `..`) | `props`. `..` behaves like line 695 |

Applying the same section repeatedly produces the same result because each field is simply replaced by the section value. The port relies on this idempotence so that separate applications during entry validation and inner creation yield identical results.

After overriding, validate configuration in the same order as upstream (`ActorRefProvider.scala:711-726`). In the port, this is `Executor::verify_configuration`.

## Router branch

Upstream `actorOf` uses the table above only when `props.deploy.routerConfig` is `NoRouter` (`ActorRefProvider.scala:675-726`). The router branch (`ActorRefProvider.scala:728-762`) only overlays the section's `routerConfig` via `withFallback` and does not override with the section's dispatcher or mailbox. The port likewise skips overriding when `Props` has a router (`router()` or `group_router()`). Wiring section `router` into creation (`FromConfig`) is out of scope here and handled in #1168.

For Pool routees, upstream `Pool.newRoutee` spawns them via the head's `context.actorOf` (`RouterConfig.scala:212`), which passes through the same table with `lookupDeploy = true`. If the overridden configuration is invalid, `context.actorOf` throws `ConfigurationException` and Pool creation fails. In the port, `start_pool_routees` discarded routee creation failures and returned a Pool with fewer routees as a success. This issue therefore skipped applying sections to routees and spawned them with the `Props` validated by the head. Propagating failures back to Pool creation and applying sections to routees were implemented in #1186 (`docs/design/issue-1186-pool-routee-deployment.md`).

## Creation entry points

Upstream routes both `system.actorOf` and `context.actorOf` through the same path with `lookupDeploy = true` (`dungeon/Children.scala:321-328`). The port's entry points and lookup paths are listed below.

| Entry point | Path | Change |
|---|---|---|
| `try_spawn_user` | `/user/<name>` | Override before validation |
| `spawn_named_child_under` | `<parent>/<name>` | Override before validation |
| `try_spawn_child_from_weak` (named) | `<parent>/<name>` | Override before entry validation |
| `try_spawn_child_with_origin` (unnamed) | `<parent>/<generated name>` | Generate the name first, override using that path, then validate. Move validation here from callers that previously used a placeholder `$generated`, which mismatched suffix sections like `/parent/*d` |
| `start_pool_routees` (Pool routees) | | Updated in #1186 to look up and validate sections by routee path before registering the head |
| `spawn_pool_routee` (routees added by `AdjustPoolSize`) | | Updated in #1186 to look up and validate sections, turning rejection into a head failure. The head uses this entry point instead of `actor_of_with_strategy` |
| `try_spawn_test_actor` | | Do not override. Upstream `TestActorRef` creates a `LocalActorRef` directly without consulting `deployer` (`TestActorRef.scala:33-34`) |

## Tests

Verify through the public `ActorSystem` API in `crates/fraktor-actor/tests/deployment_wiring_test.rs`.

- A bounded mailbox configured in a section sends overflow messages to `DeadLetter`. The same `Props` without the section does not overflow.
- A section mailbox takes precedence over `Props::with_mailbox` (upstream line 697).
- A section dispatcher enforces dispatcher requirements and rejects incompatible `Props` with `ConfigurationException` (upstream line 696 followed by lines 711-726).
- Child creation overrides both named children and unnamed children matching a `*` section.
- Router `Props` do not receive section overrides.
- Handling of sections matching routee paths is verified by the #1186 tests.
- A `..` section is rejected as an unregistered dispatcher.

MBT is out of scope because this is configuration resolution and does not involve state ordering or concurrency.

# #1168 Create routers from deployment `router` (`FromConfig`)

English | [日本語](./issue-1168-from-config.ja.md)

## Purpose

Determine the router on router `Props` from the `router` setting in `pekko.actor.deployment`. Upstream Pekko v2.0.0 overlays the section's `routerConfig` with `withFallback` in the router branch of `LocalActorRefProvider.actorOf` (`ActorRefProvider.scala:728-731`). `FromConfig` `Props` receive the section's `router`, `nr-of-instances`, and `routees.paths` through this overlay. Issue #1167 applied section `dispatcher` and `mailbox` to non-router spawns, leaving the router branch unused (`docs/design/issue-1167-deployment-wiring.md`, "Router branch").

## Type corresponding to `FromConfig`

Add `kernel::actor::FromConfig`. Like `RouterConfig` (#194), it trims upstream `class FromConfig(resizer, supervisorStrategy, routerDispatcher)` (`routing/RouterConfig.scala:305-345`) down to the values read during validation.

```rust
pub struct FromConfig {
  pub router_dispatcher: Option<String>,
}
```

- `Props::with_from_config(FromConfig)` corresponds to upstream `Props.withRouter(FromConfig)` (`FromConfig.props(routeeProps)`). Like `with_router` and `with_group_router`, it replaces the router on `Props`.
- It also carries `resizer` and `supervisorStrategy` (`with_resizer` and `with_supervisor_strategy`, #1217). Because upstream `FromConfig` is a Pool, a section Pool copies unset values from `FromConfig` using the `overrideUnsetConfig` rules.

`Props` has four router variants: none, Pool, Group, and `FromConfig`. Spawn branches (`try_spawn_user`, `spawn_child_at`, and others) decide whether `Props` is a router using a single predicate, `Props::has_router`. Without treating `FromConfig` as a router, the routee factory would be spawned as an ordinary actor.

## `withFallback` rules

Upstream merges routers with `(router :: deploy.map(_.routerConfig) ::: lookup.map(_.routerConfig)).reduce((a, b) => b.withFallback(a))`. The middle `deploy` comes from an `actorOf` argument that has no counterpart in the port (`Props.withDeploy` does not exist either). The port's rule is therefore `section_router.withFallback(props_router)`, implemented in `Deploy::routed_props` and applied to router `Props` by `Deployer::deployed_props`.

| Section | Upstream | Port |
|---|---|---|
| No section | Keep `Props` router | Same |
| `router = from-code` | `NoRouter.withFallback(other) = other` (`RouterConfig.scala:373`). Keep `Props` router | Same |
| Pool type | Section Pool wins. `overrideUnsetConfig` (`RouterConfig.scala:116-133`) copies only unset `supervisorStrategy` and `resizer` from the `Props` Pool | Use section Pool (kind, `nr-of-instances`, `resizer`, `pool-dispatcher`) and copy unset `supervisorStrategy` and `resizer` from the `Props` Pool or `FromConfig` (#1217). `router_dispatcher` is `None` (default dispatcher) |
| Group type | Section Group wins. `Group.withFallback` defaults to `this` (`RouterConfig.scala:94`). Even Pool `Props` becomes a Group | Use section Group (kind, `routees.paths`). `router_dispatcher` is `None` |

- Upstream constructs section Pools and Groups via their `Config` constructors (such as `RoundRobinPool.this(config)`), none of which read `routerDispatcher` (defaulting to `Dispatchers.DefaultDispatcherId`). `overrideUnsetConfig` does not copy `routerDispatcher` either. Any head dispatcher on `Props` (including `FromConfig`) is therefore discarded when the section specifies a Pool or Group. The port discards it as well.
- When `nr-of-instances` is 0 or less, upstream `RoutedActorCell.start` creates no routees. The port clamps it to 0 while `DeployedRouter::Pool` retains the configured negative value.
- In the router branch, section `dispatcher` and `mailbox` do not override `Props`, as established in #1167.
- Non-router `Props` ignore the section's `router` because upstream takes the non-router branch whenever `props.deploy.routerConfig` is `NoRouter`.

Applying the same section repeatedly produces the same result: a Pool or Group section replaces the router with the section value, and `from-code` does nothing. As in #1167, the port relies on this idempotence so that separate applications during entry validation and inner creation yield identical results.

## Values dropped during overlay

The following values had no storage in the port's types and were dropped during overlay. For each value that is still dropped (not marked as restored below), add an entry under `docs/pekko-differences/` and track it in an issue.

- (Restored in #1217) Section `resizer` and `pool-dispatcher`, `FromConfig.withResizer` and `withSupervisorStrategy`, and `supervisorStrategy` and `resizer` copied by `overrideUnsetConfig`. `RouterConfig` and `FromConfig` hold these fields and `Deploy::routed_props` merges them. Routees are supervised by the Pool's `supervisorStrategy` (defaulting to `Pool.defaultSupervisorStrategy`), and sections with `pool-dispatcher` run routees on `pekko.actor.deployment.<path>.pool-dispatcher` (`Pool.enrichWithPoolDispatcher`). Dynamic Pool resizing by the resizer is tracked in #1357.
- When the section specifies `ConsistentHashing` and `Props` specifies a different Pool or Group kind, upstream `ConsistentHashingPool.withFallback` and `ConsistentHashingGroup.withFallback` (`ConsistentHashing.scala:357-361, 427-431`) throw `IllegalArgumentException`. Because `ActorCreationError` lacks this variant, the port uses the section's `ConsistentHashing`. `hashMapping` is not yet in the port's types (#1218).

When a section selects `Balancing`, `ConsistentHashing`, or `TailChopping`, the port creates a head without a routing logic endpoint (`routing_logic_for_pool` and `routing_logic_for_group` return `None`), matching code-defined `Props`. Because upstream accepts and routes all kinds without rejecting creation, the port does not reject them with a custom error and tracks routing logic implementation in #1254.

## Failure of unresolved `FromConfig`

When no section exists or `router = from-code`, `FromConfig` remains. Upstream fails in the following order.

1. Verify that the routee dispatcher and head dispatcher (`FromConfig`'s `routerDispatcher`) exist (`ActorRefProvider.scala:733-737`).
2. Inside `try`, resolve the head and routee mailbox types (`ActorRefProvider.scala:745-751`). The `RoutedActorRef` constructor rejects `BalancingDispatcher`, and then `FromConfig.verifyConfig` throws `ConfigurationException("Configuration missing for router [$path] in 'pekko.actor.deployment' section.")` (`RoutedActorRef.scala:49-53`, `RouterConfig.scala:322-323`).
3. `catch` wraps the exception with the outer message `configuration problem while creating [$path] with router dispatcher [..] and mailbox [..] and routee dispatcher [..] and mailbox [..]` (`ActorRefProvider.scala:754-759`).

In the port, `Executor::verify_configuration` runs the same validation as a Pool using `FromConfig`'s `router_dispatcher` as the head dispatcher, and finally returns the outer `ConfigurationException` from step 3 caused by step 2. Dispatcher and mailbox errors take precedence, matching upstream.

`try_spawn_test_actor` and `spawn_pool_routee` bypass `deployed_props` but still pass through `verify_configuration`, so `FromConfig` `Props` are rejected there. `start_pool_routees` and `spawn_pool_routee` receive routee `Props` with the router stripped.

## Tests

Verify upstream cases that use `FromConfig` or section routers through the public `ActorSystem` API and `GetRoutees`. Upstream `routerConfig(ref)` inspects `RoutedActorCell` internals, which the port does not expose, so tests check routee count, kind, paths from `GetRoutees`, and delivery behavior instead without adding test-only hooks.

`crates/fraktor-actor/tests/configured_local_routing_spec.rs` (upstream `ConfiguredLocalRoutingSpec`, 9 cases):

| Upstream case | Port |
|---|---|
| be picked up from Props | Ported. On a path without a section, 12 `RoundRobin` routees each receive one message in order |
| be overridable in config | Ported (#1217). Routees of a configured `RandomPool(4)` run on the dispatcher registered under the section's `pool-dispatcher` ID |
| use routees.paths from config | Ported. Pool `Props` overridden by a `random-group` section uses the two `ActorSelection` entries from `routees.paths` as routees |
| be overridable in explicit deployment | Not ported. `Props.withDeploy` does not exist |
| be overridable in config even with explicit deployment | Not ported. `Props.withDeploy` does not exist |
| fail with an exception if not correct | Ported. Rejects `FromConfig` without a section with `ConfigurationException` |
| not get confused when trying to wildcard-configure children | Not ported. Upstream checks routee names `$a`, `$b`, and `$c`, whereas the port generates `$<number>` |
| support custom router | Not ported. Custom user routers loaded by FQCN do not exist |
| load settings from config for local child router of system actor | Not ported. Public `systemActorOf` does not exist (added in #1212) |

Four cases related to section routers from `crates/fraktor-actor/tests/routing_spec.rs` (upstream `RoutingSpec`, 12 cases):

| Upstream case | Port |
|---|---|
| use configured nr-of-instances when FromConfig | Ported. `FromConfig` creates 3 configured routees and supports watching termination |
| use configured nr-of-instances when router is specified | Ported. `RoundRobinPool(2)` becomes 3 routees from the section |
| throw suitable exception when not configured | Ported. The message includes the path name |
| allow external configuration | Ported. Another system holding only the section can create `FromConfig` |

The remaining 8 cases (resizer, supervisorStrategy, routee removal, synchronous `context.actorOf` startup, and non-router sends) are out of scope for this issue.

## MBT

Out of scope. This change is configuration resolution and does not affect spawn ordering or state transitions. Head and routee mailbox selection in `router_mailbox_selection.qnt` continues to operate on the resolved `Props`.

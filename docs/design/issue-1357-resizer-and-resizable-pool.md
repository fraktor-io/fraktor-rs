# Design Note: #1357 `Resizer`, `DefaultResizer` Evaluation, and Resizable Pool

English | [日本語](./issue-1357-resizer-and-resizable-pool.ja.md)

- Target: [#1357](https://github.com/fraktor-io/fraktor-rs/issues/1357) (remaining 11 cases in `ResizerSpec` and 2 resizer cases in `RoutingSpec`; prerequisite #1217)
- Initial version: Neon (design and test draft). Rewritten to match the implementation by claude / claude-opus-5-5.
- Upstream (Pekko v2.0.0): `routing/Resizer.scala`, `routing/RoutedActorCell.scala:114-128`, `routing/RouterConfig.scala:249`, `actor-tests/.../routing/ResizerSpec.scala`, `actor-tests/.../routing/RoutingSpec.scala:90-145`

## 1. Types

| Upstream | fraktor | Location |
|:---|:---|:---|
| `trait Resizer` (`isTimeForResize`, `resize`, `clamp`) | `pub trait Resizer: Any + Send + Sync`. Default `clamp` is `max(1, n)`. | `kernel/routing/resizer.rs` |
| `DefaultResizer` (`capacity`, `pressure`, `filter`, `rampup`, `backoff`, `clamp`) | Same method names and `impl Resizer`. Formulas and rounding (`math.ceil(..).toInt`, `math.floor(..).toInt`) match upstream. Because `no_std` lacks `ceil`, a helper mirrors JVM conversion (`NaN` to 0, out-of-range clamped to bounds). | `kernel/actor/deploy/default_resizer.rs` |
| `Pool.resizer: Option[Resizer]`, `withResizer` | `RouterConfig::with_resizer(impl Resizer)`, `resizer() -> Option<&dyn Resizer>` (same on `FromConfig`). Equality matches upstream case class semantics: `DefaultResizer` compares by value, other resizers compare by identity. | `kernel/actor/router_config.rs`, `from_config.rs` |
| `case r: DefaultResizer` | `<dyn Resizer>::downcast_ref::<DefaultResizer>()` | `kernel/routing/resizer.rs` |
| `ResizablePoolCell`'s `resizeInProgress`, `resizeCounter` | `ResizablePool` (owned by `RoutedEndpoint`) | `kernel/routing/resizable_pool.rs` |
| `ResizablePoolActor.Resize` | `pub(crate) struct Resize` (management message) | `kernel/routing/resize.rs` |
| `ResizerInitializationException` | `DeployError::ResizerInitialization` | `kernel/actor/deploy/deploy_error.rs` |

## 2. Behavior

1. **Initial resize (`preSuperStart`)**: `ResizablePool::new` queries `is_time_for_resize` with counter 0 and sets the counter to 1. After placing the pool's initial routees and before opening routing (at the end of `start_pool_routees`), it adds or removes routees from the back according to the resize result. Because upstream `start()` finishes the initial resize before accepting sends, fraktor reserves counter 0 at construction time so messages sent before start do not consume counter 0.
2. **Sender path (`sendMessage`)**: Only non-management sends consume one counter value. When `is_time_for_resize` is true and `resize_in_progress` transitions from `false` to `true`, it sends `Resize` to the head before routing the message. While the head has not started and is buffering sends, the counter is consumed when the head routes those buffered messages (matching upstream where an unstarted cell's queue replays through `ResizablePoolCell.sendMessage` on replacement).
3. **`Resize`**: Calls `resize` only while `resize_in_progress` is true, adds or removes routees from the back (`removeRoutees(abandon, stopChild = true)`), and clears the flag on exit (including on panic).
4. **`AdjustPoolSize`**: When a resizer is present, adjusts by the difference to `clamp(current + change)`. Without a resizer, keeps the existing floor of 1.
5. **Stay alive when empty**: When `RemoveRoutee` or `Terminated` removes the last routee, a pool head with a resizer does not stop (`stopRouterWhenAllRouteesRemoved = resizer.isEmpty`).

## 3. Tests

| Upstream | fraktor | Porting notes |
|:---|:---|:---|
| `ResizerSpec` L76 load MetricsBasedResizer | `resizer_spec.rs` | `#[ignore]` (#1693: `DefaultOptimalSizeExploringResizer` not yet implemented). |
| L85 throws exception when both | Same | `Deployer` rejects a section with both enabled using `DeployError::ResizerInitialization`. |
| L106, L118, L126 capacity, rampUp, backoff | Same | Exact upstream values. |
| L138, L154 define programmatically, in configuration | Same | Receives 3 latches while routee count stays at 2. |
| L168 grow as needed under pressure | Same | Upstream makes routees busy with sleep; in the manually driven system, queued messages waiting until the next `run_until_idle` represent busy routees. Because the FIFO executor runs the head (which received `Resize` first) before routees, the upstream `loop` is replaced by sending a batch and driving once, verifying growth up to the upper bound of 5. |
| L215 backoff | Same | After growing with the same pattern, sending one message per drive shrinks the pool. |
| L252, L268 clamp AdjustPoolSize | Same | Exact upstream values. |
| `RoutingSpec` L90, L128 | `routing_spec.rs` | Anonymous `Resizer` is implemented inline in the test; `expectNoMessage` checks that the probe does not receive `Terminated`. |

## 4. Quint and MBT

`crates/fraktor-actor/specs/resizable_pool.qnt` tracks the counter, in-progress flag, pending `Resize`, routee count, and head liveness. The resizer triggers every 2 messages and grows one routee at a time from lower bound 2 to upper bound 4. Five positive runs and five broken-mode runs (management messages consuming the counter, failing to reset the flag, omitting clamp, stopping when empty, skipping initial resize) pass `quint test`. `resizable_pool_mbt_test.rs` replays the positive runs against a real pool and rejects all five mutant fixtures due to mismatches in routee count or head liveness.

## 5. Excluded items

- `DefaultOptimalSizeExploringResizer` and `MetricsBasedResizerSpec` (#1693). Until implemented, a config section enabling only `optimal-size-exploring-resizer` is rejected with `DeployError::UnsupportedOptimalSizeExploringResizer` (temporary entry in `docs/pekko-differences/`).
- Upstream `stopIfChild` delaying `PoisonPill` by 100 ms remains at existing behavior (out of scope for this issue).

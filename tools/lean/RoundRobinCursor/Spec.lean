import HeavyQueueGuard
/-
The round robin cursor of the typed pool router, translated from the Quint model
`crates/fraktor-actor-typed/specs/typed_pool_router.qnt` (#2626), which is checked by Quint Verify
and replayed against the Rust code by
`crates/fraktor-testkit-typed/tests/typed_pool_router_mbt_test.rs`. The model names Pekko v2.0.0
`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/RoutingLogic.scala:52-85`.

What is translated:

| `typed_pool_router.qnt`                | here             |
|----------------------------------------|------------------|
| `selectIdx(cursor, count)`             | `selectIdx`      |
| `nextIdx' = idx + 1` of `route`        | `selectNext`     |
| `firstDiffIndex(current, updated)`     | `firstDiffIndex` |
| `updatedIdx(cursor, current, updated)` | `updatedIdx`     |
| `cursorBounded`                        | `CursorBounded`  |

The model folds `firstDiffIndex` over the indices below `PoolSize`; on lists no longer than
`PoolSize` that is the length of their common prefix, which is what `firstDiffIndex` here counts.
-/

namespace RoundRobinCursor.Spec

/-- `selectIdx(cursor, count)`: the cursor wraps to the first routee once it is past the last. -/
def selectIdx (cursor count : Nat) : Nat :=
  if cursor ≥ count then 0 else cursor

/-- `nextIdx' = idx + 1` of `route`: the cursor moves past the selected routee. -/
def selectNext (cursor count : Nat) : Nat :=
  selectIdx cursor count + 1

/-- `firstDiffIndex(current, updated)`: the length of the common prefix of the two lists. -/
def firstDiffIndex {α : Type _} [DecidableEq α] : List α → List α → Nat
  | a :: current, b :: updated => if a = b then firstDiffIndex current updated + 1 else 0
  | _, _ => 0

/-- `updatedIdx(cursor, current, updated)` with `firstDiff = firstDiffIndex(current, updated)`:
the cursor steps back once when the first changed index lies before it. -/
def updatedIdx (cursor firstDiff : Nat) : Nat :=
  if cursor > firstDiff then cursor - 1 else cursor

/-- `cursorBounded` (`nextIdx <= PoolSize`): the cursor stays at most at `bound`. The model's bound
is the number of routees the pool started with; after several routees stopped at once the cursor
may lie past the end of the remaining ones, and `selectIdx` wraps it. -/
def CursorBounded (cursor bound : Nat) : Prop :=
  cursor ≤ bound

end RoundRobinCursor.Spec

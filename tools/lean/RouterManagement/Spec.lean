import HeavyQueueGuard
/-
The size change of a pool without a resizer for `AdjustPoolSize`, translated from the Quint model
`crates/fraktor-actor/specs/router_management.qnt` (#145), which is checked by Quint Verify
and replayed against the Rust code by `crates/fraktor-actor/tests/router_management_mbt_test.rs`.
The model names Pekko v2.0.0 `routing/RoutedActorCell.scala:203-216`.

What is translated:

| `router_management.qnt`             | here              |
|-------------------------------------|-------------------|
| `effectiveChange(current, change)`  | `effectiveChange` |
| `keepsOneRoutee`                    | `KeepsOneRoutee`  |
-/

namespace RouterManagement.Spec

/-- `effectiveChange(current, change) = max(1, current + change) - current`. -/
def effectiveChange (current change : Int) : Int :=
  max 1 (current + change) - current

/-- `keepsOneRoutee` after an `adjust` of a pool without copies of a routee: the pool of `current`
routees changed by `change'` holds at least one routee. -/
def KeepsOneRoutee (current change' : Int) : Prop :=
  1 ≤ current + change'

end RouterManagement.Spec

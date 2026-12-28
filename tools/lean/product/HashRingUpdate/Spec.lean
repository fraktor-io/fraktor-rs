/-
What a change of the routees asks of the ring of the typed consistent hashing logic (#3167).

The action `routeKey` of `crates/actor-typed/kernel/specs/interface/typed_pool_router_contract.qnt` keeps
the owner of a key while it is a routee. The ring behind it is below that model, so the change of
the ring is stated here from Pekko v2.0.0
`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/RoutingLogic.scala:111-116`:

| `routeesUpdated`                                    | here        |
|-----------------------------------------------------|-------------|
| `pathToRefs.keySet.diff(updatedPathToRefs.keySet)`  | `leaving`   |
| `updatedPathToRefs.keySet.diff(pathToRefs.keySet)`  | `arriving`  |
| both folds leave `consistentHash` as it is          | `Unchanged` |
-/

namespace HashRingUpdate.Spec

/-- The paths of the first list that the second one lacks: `keySet.diff(keySet)`. -/
def diff {α : Type _} [DecidableEq α] (paths others : List α) : List α :=
  paths.filter (fun path => decide (path ∉ others))

/-- The paths that `:-` takes off the ring. -/
def leaving {α : Type _} [DecidableEq α] (current updated : List α) : List α :=
  diff current updated

/-- The paths that `:+` puts on the ring. -/
def arriving {α : Type _} [DecidableEq α] (current updated : List α) : List α :=
  diff updated current

/-- No path leaves the ring and none is put on it. -/
def Unchanged {α : Type _} [DecidableEq α] (current updated : List α) : Prop :=
  leaving current updated = [] ∧ arriving current updated = []

/-- The keys of a sorted map: each one is below all that follow it. -/
def Ascending {α : Type _} (lt : α → α → Prop) (paths : List α) : Prop :=
  paths.Pairwise lt

end HashRingUpdate.Spec

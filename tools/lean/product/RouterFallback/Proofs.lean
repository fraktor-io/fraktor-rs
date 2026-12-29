import RestartHistory.Funs
import RouterFallback.Spec

/-! Proofs about `RouterFallback::decide`, `RouterFallback::decide_placed` and `RouterFamily::is_pool`
(`crates/actor/domain/src/routing/`, #1358), against the Spec translated from
`crates/actor/kernel/specs/interface/deploy_fallback_contract.qnt`:

| `deploy_fallback_contract.qnt`                          | theorem                                         |
|---------------------------------------------------------|-------------------------------------------------|
| `verdict`                                               | `decide_refines`                                |
| `isPool`                                                | `is_pool_refines`                               |
| `givenRouterLayers` (NoRouter keeps the props' router)  | `no_router_takes_the_fallback`                  |
| `givenRouterLayers` (a pool fills only from a pool)     | `a_pool_fills_only_from_a_pool`                 |
| `givenRouterLayers` (a balancing pool takes no resizer) | `a_balancing_pool_takes_no_resizer`             |
| `givenRouterLayers` (only hashing takes the mapping)    | `only_hashing_takes_the_hash_mapping`           |
| `givenRouterLayers` (FromConfig, groups, custom)        | `from_config_groups_and_custom_keep_themselves` |
| `mismatchedHashingThrows`, `refusalHasACause`           | `refusal_is_hashing_over_another_kind`          |
| mutant `mutantBalancingTakesResizer`                    | `refutes_mutant_balancing_takes_resizer`        |

`decide_placed` is proved against `Spec.withFallback`, which is read from `RemoteRouterConfig.scala:47, 87-93` (#455):
`decide_placed_refines` covers every pair of kinds with every pair of placements, and the theorems after it state what
that means for the routers of Pekko.
-/

namespace RouterFallback.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain RouterFallback.Spec

abbrev RustFamily := routing.router_family.RouterFamily
abbrev RustFallback := routing.router_fallback.RouterFallback

/-- Abstraction from Rust `RouterFamily` to `Spec.Kind`. -/
def absKind : RustFamily → Kind
  | .NoRouter => .none
  | .Pool => .pool
  | .BalancingPool => .balancingPool
  | .ConsistentHashingPool => .chPool
  | .FromConfig => .fromConfig
  | .Group => .group
  | .ConsistentHashingGroup => .chGroup
  | .Custom => .custom

/-- The Rust `RouterFallback` each `Spec.Verdict` names: `FillUnset resizer hash_mapping`
tells `fillUnset`, `fillStrategy` and `fillUnsetAndHash` apart. -/
def concrete : Verdict → RustFallback
  | .takeFallback => .TakeFallback
  | .keepPreferred => .KeepPreferred
  | .fillUnset => .FillUnset true false
  | .fillStrategy => .FillUnset false false
  | .fillUnsetAndHash => .FillUnset true true
  | .takeHash => .TakeHashMapping
  | .refuse => .Refuse

/- Informal: exhaustive case split on the kind shows `RouterFamily::is_pool` is `Spec.isPool`. -/
theorem is_pool_refines (k : RustFamily) :
    routing.router_family.RouterFamily.is_pool k = ok (isPool (absKind k)) := by
  cases k <;> simp [routing.router_family.RouterFamily.is_pool, isPool, absKind]

/- Informal: exhaustive case split on both kinds shows `RouterFallback::decide` is total and
returns the Rust value of `Spec.verdict`. -/
theorem decide_refines (preferred fallback : RustFamily) :
    routing.router_fallback.RouterFallback.decide preferred fallback
      = ok (concrete (verdict (absKind preferred) (absKind fallback))) := by
  cases preferred <;> cases fallback <;>
    simp [routing.router_fallback.RouterFallback.decide, routing.router_fallback.RouterFallback.over_pool,
      routing.router_family.RouterFamily.is_pool, verdict, isPool, absKind, concrete]

theorem no_router_takes_the_fallback (fallback : RustFamily) :
    routing.router_fallback.RouterFallback.decide .NoRouter fallback = ok .TakeFallback := by
  cases fallback <;> rfl

theorem a_pool_fills_only_from_a_pool (fallback : RustFamily) :
    routing.router_fallback.RouterFallback.decide .Pool fallback
      = ok (if isPool (absKind fallback) then .FillUnset true false else .KeepPreferred) := by
  cases fallback <;> simp [routing.router_fallback.RouterFallback.decide, routing.router_fallback.RouterFallback.over_pool,
      routing.router_family.RouterFamily.is_pool, isPool, absKind]

theorem a_balancing_pool_takes_no_resizer (fallback : RustFamily) (hashMapping : Bool) :
    routing.router_fallback.RouterFallback.decide .BalancingPool fallback ≠ ok (.FillUnset true hashMapping) := by
  cases fallback <;> simp [decide_refines, absKind, verdict, isPool, concrete]

theorem only_hashing_takes_the_hash_mapping (preferred fallback : RustFamily) (resizer : Bool)
    (h : routing.router_fallback.RouterFallback.decide preferred fallback = ok (.FillUnset resizer true)) :
    preferred = .ConsistentHashingPool ∧ fallback = .ConsistentHashingPool := by
  cases preferred <;> cases fallback <;> simp_all [decide_refines, absKind, verdict, isPool, concrete]

theorem from_config_groups_and_custom_keep_themselves (preferred fallback : RustFamily)
    (h : preferred = .FromConfig ∨ preferred = .Group ∨ preferred = .Custom) :
    routing.router_fallback.RouterFallback.decide preferred fallback = ok .KeepPreferred := by
  rcases h with rfl | rfl | rfl <;> cases fallback <;> rfl

theorem refusal_is_hashing_over_another_kind (preferred fallback : RustFamily)
    (h : routing.router_fallback.RouterFallback.decide preferred fallback = ok .Refuse) :
    (preferred = .ConsistentHashingPool ∨ preferred = .ConsistentHashingGroup) ∧
      fallback ≠ .NoRouter ∧ fallback ≠ .FromConfig ∧ fallback ≠ preferred := by
  cases preferred <;> cases fallback <;> simp_all [decide_refines, absKind, verdict, isPool, concrete]

theorem refutes_mutant_balancing_takes_resizer :
    mutantBalancingTakesResizer .balancingPool .pool ≠ verdict .balancingPool .pool := by
  decide

/-- The Pekko router that a Rust kind and its placement stand for. -/
def absRouter (kind : RustFamily) (isPlaced : Bool) : Router :=
  if isPlaced then .remote (absKind kind) else .plain (absKind kind)

/- Informal: exhaustive case split on both kinds and both placements shows `RouterFallback::decide_placed` is total
and returns the Rust value of `Spec.withFallback`. -/
theorem decide_placed_refines (preferred fallback : RustFamily) (preferredPlaced fallbackPlaced : Bool) :
    routing.router_fallback.RouterFallback.decide_placed preferred preferredPlaced fallback fallbackPlaced
      = ok (concrete (withFallback (absRouter preferred preferredPlaced) (absRouter fallback fallbackPlaced))) := by
  cases preferredPlaced <;> cases fallbackPlaced <;>
    simp [routing.router_fallback.RouterFallback.decide_placed, decide_refines, absRouter, withFallback, absKind]

/- Informal: a consistent-hashing router refuses a remote pool, whatever its local pool is. -/
theorem hashing_refuses_every_remote_pool (preferred fallback : RustFamily)
    (h : preferred = .ConsistentHashingPool ∨ preferred = .ConsistentHashingGroup) :
    routing.router_fallback.RouterFallback.decide_placed preferred false fallback true = ok .Refuse := by
  rcases h with rfl | rfl <;> simp [decide_placed_refines, absRouter, withFallback, absKind, verdict, concrete]

/- Informal: the hash mapping of a pool is taken over only between consistent-hashing pools, and out of a remote pool
only by another remote pool. -/
theorem hash_mapping_leaves_a_remote_pool_only_for_a_remote_pool (preferred fallback : RustFamily)
    (preferredPlaced fallbackPlaced resizer : Bool)
    (h : routing.router_fallback.RouterFallback.decide_placed preferred preferredPlaced fallback fallbackPlaced
      = ok (.FillUnset resizer true)) :
    preferred = .ConsistentHashingPool ∧ fallback = .ConsistentHashingPool ∧
      (fallbackPlaced = true → preferredPlaced = true) := by
  cases preferred <;> cases fallback <;> cases preferredPlaced <;> cases fallbackPlaced <;>
    simp_all [decide_placed_refines, absRouter, withFallback, absKind, verdict, isPool, concrete]

/- Informal: the placement of the preferred pool changes nothing over a router that is no remote pool. -/
theorem a_local_fallback_does_not_see_the_placement (preferred fallback : RustFamily) (preferredPlaced : Bool) :
    routing.router_fallback.RouterFallback.decide_placed preferred preferredPlaced fallback false
      = routing.router_fallback.RouterFallback.decide preferred fallback := by
  cases preferredPlaced <;> simp [decide_placed_refines, decide_refines, absRouter, withFallback]

theorem refutes_mutant_looks_through_remote :
    mutantLooksThroughRemote (.plain .chPool) (.remote .chPool) ≠ withFallback (.plain .chPool) (.remote .chPool) := by
  decide

theorem refutes_mutant_remote_sees_a_pool :
    mutantRemoteSeesAPool (.remote .chPool) (.remote .chPool) ≠ withFallback (.remote .chPool) (.remote .chPool) := by
  decide

end RouterFallback.Proofs

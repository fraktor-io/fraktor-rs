import HeavyQueueGuard
import RestartHistory.Funs
import RouterFallback.Spec

/-! Proofs about `RouterFallback::decide` and `RouterFamily::is_pool`
(`crates/fraktor-actor-kernel-domain/src/routing/`, #1358), against the Spec translated from
`crates/fraktor-actor/specs/deploy_fallback.qnt`:

| `deploy_fallback.qnt`                                   | theorem                                         |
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
-/

namespace RouterFallback.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain RouterFallback.Spec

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

end RouterFallback.Proofs

import HeavyQueueGuard
/-
Proofs about `GroupRouteeSource` (`crates/fraktor-actor-typed-domain/src/routing/group_routee_source.rs`,
#134) against `GroupRouteeSource.Spec`, translated from
`crates/fraktor-actor-typed/specs/typed_group_router.qnt`.
-/
import GroupRouteeSource.Generated
import GroupRouteeSource.Spec

namespace GroupRouteeSource.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain

abbrev RustSource := routing.group_routee_source.GroupRouteeSource

def toSpec : RustSource → Spec.Source
  | .LocalReachable => .LocalReachable
  | .AllReachable => .AllReachable
  | .AllInstances => .AllInstances

/-- The Rust `GroupRouteeSource::select` refines `Spec.selectSource` for all boolean inputs. -/
theorem select_refines
    (preferLocal hasLocal hasAny allowFallback : Bool) :
    routing.group_routee_source.GroupRouteeSource.select
      preferLocal hasLocal hasAny allowFallback ⦃ r =>
        toSpec r = Spec.selectSource preferLocal hasLocal hasAny allowFallback ⦄ := by
  cases preferLocal <;> cases hasLocal <;> cases hasAny <;> cases allowFallback <;>
    simp [routing.group_routee_source.GroupRouteeSource.select, Spec.selectSource, toSpec]

/-- When `prefer_local_routees` is true and at least one local reachable routee exists,
only local reachable routees are selected. -/
theorem prefers_local_when_present
    (allowFallback : Bool) :
    routing.group_routee_source.GroupRouteeSource.select true true true allowFallback ⦃ r =>
      r = .LocalReachable ⦄ := by
  cases allowFallback <;>
    simp [routing.group_routee_source.GroupRouteeSource.select]

/-- Whenever any reachable routee exists, unreachable instances are never selected. -/
theorem never_picks_unreachable_when_reachable_present
    (preferLocal hasLocal allowFallback : Bool) :
    routing.group_routee_source.GroupRouteeSource.select
      preferLocal hasLocal true allowFallback ⦃ r =>
        r ≠ .AllInstances ⦄ := by
  cases preferLocal <;> cases hasLocal <;> cases allowFallback <;>
    simp [routing.group_routee_source.GroupRouteeSource.select]

/-- Unreachable fallback (`AllInstances`) is selected if and only if no reachable routees exist
and unreachable fallback is allowed (active group router). -/
theorem falls_back_to_all_instances_only_when_empty_and_allowed
    (preferLocal hasLocal hasAny allowFallback : Bool) :
    routing.group_routee_source.GroupRouteeSource.select
      preferLocal hasLocal hasAny allowFallback ⦃ r =>
        (r = .AllInstances) ↔ (hasAny = false ∧ allowFallback = true) ⦄ := by
  cases preferLocal <;> cases hasLocal <;> cases hasAny <;> cases allowFallback <;>
    simp [routing.group_routee_source.GroupRouteeSource.select]

end GroupRouteeSource.Proofs

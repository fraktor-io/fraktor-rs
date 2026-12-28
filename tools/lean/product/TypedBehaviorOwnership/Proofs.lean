import TypedBehaviorOwnership.Generated
import TypedBehaviorOwnership.Spec

/-! Full-domain proofs for `ActorOwnershipVerdict::decide`
(`crates/actor-typed/domain/src/behavior/actor_ownership_verdict.rs`, Issue #3169),
against `TypedBehaviorOwnership.Spec`, `crates/actor-typed/kernel/specs/interface/typed_stateful_behavior_contract.qnt`,
and Apache Pekko v2.0.0 (`AbstractBehavior.scala:82-88,92,98`, `ActorThreadSpec.scala:244-278`,
`SupervisionSpec.scala:1557-1580`):

The Quint action `shareAttempt` must preserve the original actor's state
(`onlyOwnerCanRun`, `sharingPreservesOwnerTest`). The first delivery records the
actor's identity. For later deliveries, split on path equality and incarnation
equality. Only a match on both identifies the same actor. Neither outcome for
a bound instance can change its owner.
-/

namespace TypedBehaviorOwnership.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain
open behavior.actor_ownership_verdict

abbrev RustVerdict := behavior.actor_ownership_verdict.ActorOwnershipVerdict

def toSpec : RustVerdict → Spec.Verdict
  | .BindOwner => .BindOwner
  | .AllowSameOwner => .AllowSameOwner
  | .RejectForeignOwner => .RejectForeignOwner

/-- Extracted `ActorOwnershipVerdict::decide` refines `Spec.decideOwnership` over the full
`Option I32 × Bool × I32` domain (including zero, negative values and both signed limits). -/
theorem decide_refines_spec (bound : Option I32) (samePath : Bool) (incoming : I32) :
    ActorOwnershipVerdict.decide bound samePath incoming ⦃ v =>
      toSpec v = Spec.decideOwnership (bound.map (·.val)) samePath incoming.val ⦄ := by
  unfold ActorOwnershipVerdict.decide Spec.decideOwnership
  cases bound with
  | none =>
    simp [WP.spec_ok, toSpec]
  | some owner =>
    cases samePath <;> split <;> simp [WP.spec_ok, toSpec] <;> agrind

/-- An unbound mutable behavior always binds to the first delivering actor regardless of path
flag or incarnation identifier (`AbstractBehavior.scala:82-88`). -/
theorem unbound_always_binds_owner (samePath : Bool) (incoming : I32) :
    ActorOwnershipVerdict.decide none samePath incoming ⦃ v => v = .BindOwner ⦄ := by
  unfold ActorOwnershipVerdict.decide
  simp [WP.spec_ok]

/-- A bound mutable behavior accepts any delivery whose path and incarnation both match the
bound owner (`AbstractBehavior.scala:82-88,92,98`). -/
theorem same_owner_accepted (owner : I32) :
    ActorOwnershipVerdict.decide (some owner) true owner ⦃ v => v = .AllowSameOwner ⦄ := by
  unfold ActorOwnershipVerdict.decide
  simp [WP.spec_ok]

/-- When already bound, `AllowSameOwner` is returned if and only if both `samePath = true` and
`owner = incoming`. -/
theorem same_owner_allowed_iff_path_and_incarnation_match
    (owner incoming : I32) (samePath : Bool) :
    ActorOwnershipVerdict.decide (some owner) samePath incoming ⦃ v =>
      v = .AllowSameOwner ↔ (samePath = true ∧ owner = incoming) ⦄ := by
  unfold ActorOwnershipVerdict.decide
  cases samePath <;> split <;> simp [WP.spec_ok] <;> agrind

/-- A foreign actor path is always rejected once bound, even if incarnation identifiers collide
(`ActorThreadSpec.scala:244-278`, Quint `shareAttempt` / `onlyOwnerCanRun`). -/
theorem foreign_path_always_rejected (owner incoming : I32) :
    ActorOwnershipVerdict.decide (some owner) false incoming ⦃ v =>
      v = .RejectForeignOwner ⦄ := by
  by_cases h : owner = incoming <;> simp [ActorOwnershipVerdict.decide, h, WP.spec_ok]

/-- A foreign incarnation is always rejected once bound, even at the same actor path
(`SupervisionSpec.scala:1557-1580`, Quint `onlyOwnerCanRun`). -/
theorem foreign_incarnation_always_rejected
    (owner incoming : I32) (samePath : Bool) (hDiff : owner ≠ incoming) :
    ActorOwnershipVerdict.decide (some owner) samePath incoming ⦃ v =>
      v = .RejectForeignOwner ⦄ := by
  unfold ActorOwnershipVerdict.decide
  cases samePath <;> simp [WP.spec_ok, hDiff]

/-- The three outcomes partition all inputs. The extracted decision always terminates successfully. -/
theorem verdict_total_and_exclusive (bound : Option I32) (samePath : Bool) (incoming : I32) :
    ActorOwnershipVerdict.decide bound samePath incoming ⦃ v =>
      (v = .BindOwner ↔ bound = none) ∧
      (v = .AllowSameOwner ↔ (samePath = true ∧ bound = some incoming)) ∧
      (v = .RejectForeignOwner ↔ (bound ≠ none ∧ (samePath = false ∨ bound ≠ some incoming))) ⦄ := by
  unfold ActorOwnershipVerdict.decide
  cases bound with
  | none =>
    simp [WP.spec_ok]
  | some owner =>
    cases samePath <;> split <;> simp [WP.spec_ok] <;> agrind

/-- Once bound to `owner`, applying the verdict never clears or
replaces the bound owner (`sharingPreservesOwnerTest`). -/
theorem bound_owner_is_immutable (owner incoming : I32) (samePath : Bool) :
    ActorOwnershipVerdict.decide (some owner) samePath incoming ⦃ v =>
      Spec.nextBoundOwner (some owner.val) incoming.val (toSpec v) = some owner.val ⦄ := by
  by_cases h : owner = incoming <;> cases samePath <;>
    simp [ActorOwnershipVerdict.decide, h, WP.spec_ok, toSpec, Spec.nextBoundOwner]

end TypedBehaviorOwnership.Proofs

import RestartHistory.Funs

/-! Proofs about `SelectionAnchor`
(`crates/actor/kernel-domain/src/actor/selection_anchor.rs`, #166)
against the Spec translated from `crates/actor/kernel/specs/interface/selection_anchor_contract.qnt`:

| `selection_anchor.qnt` | theorem |
|---|---|
| `selectRelativeEmpty` / `selectRelativeRoot` / `selectRelativeChild` | `for_relative_refines` |
| `selectAbsoluteLocal` / `selectAbsoluteForeignEmpty` / `selectAbsoluteForeignPath` | `for_address_match_refines` |
| `selectUnparseable` | `for_unparseable_refines` |
| `bugSelectForeignAtRoot` (mutant refutation) | `refutes_mutant_foreign_at_root` |
| `invariant` (foreign/unparseable never anchor at root) | `foreign_never_root_guardian`, `unparseable_never_root_guardian` |
-/

namespace SelectionAnchor.Spec

/-- Anchor outcomes from `crates/actor/kernel/specs/interface/selection_anchor_contract.qnt`. -/
inductive Anchor | rootGuardian | lookupRoot | deadLetters
  deriving DecidableEq, Repr

/-- Relative path anchor rule (`selectRelativeEmpty`, `selectRelativeRoot`, `selectRelativeChild`). -/
def relativeAnchor (hasElements headIsEmpty : Bool) : Anchor :=
  if !hasElements then .deadLetters
  else if headIsEmpty then .rootGuardian
  else .lookupRoot

/-- Absolute address anchor rule (`selectAbsoluteLocal`, `selectAbsoluteForeignEmpty`, `selectAbsoluteForeignPath`). -/
def addressAnchor (isLocalAddress : Bool) : Anchor :=
  if isLocalAddress then .rootGuardian else .deadLetters

/-- Unparseable selection anchor rule (`selectUnparseable`). -/
def unparseableAnchor : Anchor :=
  .deadLetters

end SelectionAnchor.Spec

namespace SelectionAnchor.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain SelectionAnchor.Spec

abbrev RustAnchor := actor.selection_anchor.SelectionAnchor

/-- Abstraction map from Aeneas-extracted `SelectionAnchor` to `Spec.Anchor`. -/
def absAnchor : RustAnchor → Anchor
  | .RootGuardian => .rootGuardian
  | .LookupRoot => .lookupRoot
  | .DeadLetters => .deadLetters

/- Informal: `for_relative` branches on `has_elements` and `head_is_empty` in the
same way as `Spec.relativeAnchor`; splitting both Booleans closes every case. -/
theorem for_relative_refines (hasElements headIsEmpty : Bool) :
    ∃ a,
      actor.selection_anchor.SelectionAnchor.for_relative hasElements headIsEmpty = ok a ∧
      absAnchor a = relativeAnchor hasElements headIsEmpty := by
  cases hasElements <;> cases headIsEmpty <;>
    simp [actor.selection_anchor.SelectionAnchor.for_relative, relativeAnchor, absAnchor]

/- Informal: `for_address_match` returns `RootGuardian` when `is_local_address = true`
and `DeadLetters` when `false`, matching `Spec.addressAnchor` (`rootGuardianAt`). -/
theorem for_address_match_refines (isLocalAddress : Bool) :
    ∃ a,
      actor.selection_anchor.SelectionAnchor.for_address_match isLocalAddress = ok a ∧
      absAnchor a = addressAnchor isLocalAddress := by
  cases isLocalAddress <;>
    simp [actor.selection_anchor.SelectionAnchor.for_address_match, addressAnchor, absAnchor]

/- Informal: `for_unparseable` always returns `DeadLetters`, matching `Spec.unparseableAnchor`. -/
theorem for_unparseable_refines :
    ∃ a,
      actor.selection_anchor.SelectionAnchor.for_unparseable = ok a ∧
      absAnchor a = unparseableAnchor := by
  simp [actor.selection_anchor.SelectionAnchor.for_unparseable, unparseableAnchor, absAnchor]

/- Informal: a foreign address (`isLocalAddress = false`) is always anchored at `DeadLetters`,
never at `RootGuardian`. -/
theorem foreign_never_root_guardian :
    actor.selection_anchor.SelectionAnchor.for_address_match false = ok .DeadLetters ∧
    actor.selection_anchor.SelectionAnchor.for_address_match false ≠ ok .RootGuardian := by
  simp [actor.selection_anchor.SelectionAnchor.for_address_match]

/- Informal: an unparseable string is always anchored at `DeadLetters`, never at `RootGuardian`. -/
theorem unparseable_never_root_guardian :
    actor.selection_anchor.SelectionAnchor.for_unparseable = ok .DeadLetters ∧
    actor.selection_anchor.SelectionAnchor.for_unparseable ≠ ok .RootGuardian := by
  simp [actor.selection_anchor.SelectionAnchor.for_unparseable]

/- Informal: refutes the pre-#166 mutant (`bugSelectForeignAtRoot`) that always
anchored absolute paths at `RootGuardian` regardless of address match. -/
theorem refutes_mutant_foreign_at_root :
    ¬ (∀ isLocal : Bool,
      absAnchor .RootGuardian = addressAnchor isLocal) := by
  intro h
  have hFalse := h false
  simp [absAnchor, addressAnchor] at hFalse

end SelectionAnchor.Proofs

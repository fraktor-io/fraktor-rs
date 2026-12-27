/-
Full-domain proofs for `SelectedRouteeVerdict::classify` and
`SelectedRouteeVerdict::is_no_routee`
(`crates/actor/kernel-domain/src/routing/selected_routee_verdict.rs`),
against the independent Apache Pekko v2.0.0 specification in
`SelectedRouteeVerdict.Spec` (`Router.scala:55-62,71-99,128-143`,
`Broadcast.scala:37-39`).
-/
import SelectedRouteeVerdict.Generated
import SelectedRouteeVerdict.Spec

namespace SelectedRouteeVerdict.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open routing.selected_routee_shape
open routing.selected_routee_verdict

abbrev RustShape := routing.selected_routee_shape.SelectedRouteeShape
abbrev RustVerdict := routing.selected_routee_verdict.SelectedRouteeVerdict

/-- Abstraction from extracted Rust `SelectedRouteeShape` to `Spec.Shape`. -/
def toSpecShape : RustShape → Spec.Shape
  | .Absent => .absent
  | .Borrowed isNoRoutee => .borrowed isNoRoutee
  | .Owned isNoRoutee => .owned isNoRoutee
  | .Several len => .several len.val

/-- Abstraction from extracted Rust `SelectedRouteeVerdict` to `Spec.Verdict`. -/
def toSpecVerdict : RustVerdict → Spec.Verdict
  | .DeadLetters => .deadLetters
  | .DropEmptyGroup => .dropEmptyGroup
  | .Deliver => .deliver

/-- `SelectedRouteeVerdict::classify` refines `Spec.classifyDestination` over the
full `SelectedRouteeShape` domain, including `Several 0#usize` and `Several Usize.max`. -/
theorem classify_refines_spec (shape : RustShape) :
    SelectedRouteeVerdict.classify shape ⦃ v =>
      toSpecVerdict v = Spec.classifyDestination (toSpecShape shape) ⦄ := by
  unfold SelectedRouteeVerdict.classify
  cases shape with
  | Absent =>
    simp [WP.spec_ok, toSpecVerdict, toSpecShape, Spec.classifyDestination, Spec.effects]
  | Borrowed isNoRoutee =>
    cases isNoRoutee <;>
      simp [WP.spec_ok, toSpecVerdict, toSpecShape, Spec.classifyDestination, Spec.effects]
  | Owned isNoRoutee =>
    cases isNoRoutee <;>
      simp [WP.spec_ok, toSpecVerdict, toSpecShape, Spec.classifyDestination, Spec.effects]
  | Several len =>
    by_cases hZero : len = 0#usize
    · subst len
      simp [WP.spec_ok, toSpecVerdict, toSpecShape, Spec.classifyDestination, Spec.effects]
    · cases hVal : len.val with
      | zero =>
        exact (hZero (UScalar.eq_of_val_eq (by simpa using hVal))).elim
      | succ n =>
        simp [WP.spec_ok, toSpecVerdict, toSpecShape, hZero, hVal, Spec.classifyDestination, Spec.effects]

/-- `SelectedRouteeVerdict::is_no_routee` refines `Spec.routesToDeadLetters`
over all verdict variants. -/
theorem is_no_routee_refines_spec (verdict : RustVerdict) :
    SelectedRouteeVerdict.is_no_routee verdict ⦃ b =>
      b = Spec.routesToDeadLetters (toSpecVerdict verdict) ⦄ := by
  cases verdict <;>
    simp [SelectedRouteeVerdict.is_no_routee, WP.spec_ok, toSpecVerdict, Spec.routesToDeadLetters]

/-- An absent selection (`SelectedRoutee::None`) routes to dead letters (`Router.scala:128-143`). -/
theorem absent_routes_to_dead_letters :
    SelectedRouteeVerdict.classify .Absent ⦃ v =>
      v = .DeadLetters ∧ SelectedRouteeVerdict.is_no_routee v = ok true ⦄ := by
  simp [SelectedRouteeVerdict.classify, SelectedRouteeVerdict.is_no_routee, WP.spec_ok]

/-- A borrowed `NoRoutee` (`SelectedRoutee::One(Routee::NoRoutee)`) routes to dead letters
(`Router.scala:55-62,71-99,128-143`). -/
theorem borrowed_no_routee_routes_to_dead_letters :
    SelectedRouteeVerdict.classify (.Borrowed true) ⦃ v =>
      v = .DeadLetters ∧ SelectedRouteeVerdict.is_no_routee v = ok true ⦄ := by
  simp [SelectedRouteeVerdict.classify, SelectedRouteeVerdict.is_no_routee, WP.spec_ok]

/-- An owned `NoRoutee` (`SelectedRoutee::Owned(Routee::NoRoutee)`) routes to dead letters
(`Router.scala:55-62,71-99,128-143`). -/
theorem owned_no_routee_routes_to_dead_letters :
    SelectedRouteeVerdict.classify (.Owned true) ⦃ v =>
      v = .DeadLetters ∧ SelectedRouteeVerdict.is_no_routee v = ok true ⦄ := by
  simp [SelectedRouteeVerdict.classify, SelectedRouteeVerdict.is_no_routee, WP.spec_ok]

/-- An empty `Several` slice (`len == 0`) is silently dropped and is NOT forwarded to dead letters,
even though it has zero recipients (`Router.scala:128-143`, `Broadcast.scala:37-39`). -/
theorem empty_several_drops_without_dead_letters :
    SelectedRouteeVerdict.classify (.Several 0#usize) ⦃ v =>
      v = .DropEmptyGroup ∧ SelectedRouteeVerdict.is_no_routee v = ok false ⦄ := by
  simp [SelectedRouteeVerdict.classify, SelectedRouteeVerdict.is_no_routee, WP.spec_ok]

/-- Every non-empty `Several` group (`0 < len.val`, up to `Usize.max`) delivers without dead letters. -/
theorem non_empty_several_delivers (len : Std.Usize) (hPos : 0 < len.val) :
    SelectedRouteeVerdict.classify (.Several len) ⦃ v =>
      v = .Deliver ∧ SelectedRouteeVerdict.is_no_routee v = ok false ⦄ := by
  have hNe : len ≠ 0#usize := by
    intro h
    subst h
    simp at hPos
  simp [SelectedRouteeVerdict.classify, SelectedRouteeVerdict.is_no_routee, hNe, WP.spec_ok]

/-- A borrowed concrete routee (`SelectedRoutee::One(non-NoRoutee)`) delivers. -/
theorem borrowed_concrete_delivers :
    SelectedRouteeVerdict.classify (.Borrowed false) ⦃ v =>
      v = .Deliver ∧ SelectedRouteeVerdict.is_no_routee v = ok false ⦄ := by
  simp [SelectedRouteeVerdict.classify, SelectedRouteeVerdict.is_no_routee, WP.spec_ok]

/-- An owned concrete routee (`SelectedRoutee::Owned(non-NoRoutee)`) delivers. -/
theorem owned_concrete_delivers :
    SelectedRouteeVerdict.classify (.Owned false) ⦃ v =>
      v = .Deliver ∧ SelectedRouteeVerdict.is_no_routee v = ok false ⦄ := by
  simp [SelectedRouteeVerdict.classify, SelectedRouteeVerdict.is_no_routee, WP.spec_ok]

/-- Exact characterization of dead-letter routing over the entire input domain:
`is_no_routee` holds iff the selection is `Absent`, `Borrowed true`, or `Owned true`. -/
theorem dead_letters_iff_absent_or_no_routee (shape : RustShape) :
    SelectedRouteeVerdict.classify shape ⦃ v =>
      (v = .DeadLetters ↔ (shape = .Absent ∨ shape = .Borrowed true ∨ shape = .Owned true)) ∧
      (SelectedRouteeVerdict.is_no_routee v = ok true ↔ v = .DeadLetters) ⦄ := by
  unfold SelectedRouteeVerdict.classify
  cases shape with
  | Absent =>
    simp [SelectedRouteeVerdict.is_no_routee, WP.spec_ok]
  | Borrowed isNoRoutee =>
    cases isNoRoutee <;> simp [SelectedRouteeVerdict.is_no_routee, WP.spec_ok]
  | Owned isNoRoutee =>
    cases isNoRoutee <;> simp [SelectedRouteeVerdict.is_no_routee, WP.spec_ok]
  | Several len =>
    by_cases hZero : len = 0#usize <;> simp [hZero, SelectedRouteeVerdict.is_no_routee, WP.spec_ok]

/-- Exhaustiveness, totality, and mutual exclusion of all three verdicts across the full
`SelectedRouteeShape` domain (including `len == 0` and `len == Usize.max`). -/
theorem verdict_total_and_exclusive (shape : RustShape) :
    SelectedRouteeVerdict.classify shape ⦃ v =>
      (v = .DeadLetters ↔ (shape = .Absent ∨ shape = .Borrowed true ∨ shape = .Owned true)) ∧
      (v = .DropEmptyGroup ↔ shape = .Several 0#usize) ∧
      (v = .Deliver ↔
        (shape = .Borrowed false ∨ shape = .Owned false ∨
          ∃ len : Std.Usize, shape = .Several len ∧ 0 < len.val)) ⦄ := by
  unfold SelectedRouteeVerdict.classify
  cases shape with
  | Absent =>
    simp [WP.spec_ok]
  | Borrowed isNoRoutee =>
    cases isNoRoutee <;> simp [WP.spec_ok]
  | Owned isNoRoutee =>
    cases isNoRoutee <;> simp [WP.spec_ok]
  | Several len =>
    by_cases hZero : len = 0#usize
    · subst len
      simp [WP.spec_ok]
    · have hPos : 0 < len.val := Nat.pos_of_ne_zero fun h => hZero (UScalar.eq_of_val_eq (by simpa using h))
      simp [WP.spec_ok, hZero, hPos]

/-- Negative control: forwarding an empty `Several` group to dead letters diverges from Pekko. -/
theorem refutes_mutant_empty_group_to_dead_letters :
    SelectedRouteeVerdict.classify (.Several 0#usize) ⦃ v =>
      toSpecVerdict v ≠ Spec.mutantEmptyGroupToDeadLetters (.several 0) ⦄ := by
  simp [SelectedRouteeVerdict.classify, WP.spec_ok, toSpecVerdict, Spec.mutantEmptyGroupToDeadLetters]

/-- Negative control: delivering an owned `NoRoutee` diverges from Pekko. -/
theorem refutes_mutant_owned_no_routee_delivers :
    SelectedRouteeVerdict.classify (.Owned true) ⦃ v =>
      toSpecVerdict v ≠ Spec.mutantOwnedNoRouteeDelivers (.owned true) ⦄ := by
  simp [SelectedRouteeVerdict.classify, WP.spec_ok, toSpecVerdict, Spec.mutantOwnedNoRouteeDelivers]

end SelectedRouteeVerdict.Proofs

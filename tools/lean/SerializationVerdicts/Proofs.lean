import HeavyQueueGuard
import RestartHistory.Funs
import SerializationVerdicts.Spec

/-!
Refines `idVerdict` and `registerSerializer` in
`crates/fraktor-actor/specs/serialization_extension_creation.qnt`.
The conflict theorem preserves the owner checked by `firstOwnerKept`.
-/

namespace SerializationVerdicts.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain SerializationVerdicts.Spec

abbrev RustVerdict := serialization.serializer_id_verdict.SerializerIdVerdict
abbrev rustDecide := serialization.serializer_id_verdict.SerializerIdVerdict.decide

def absVerdict : RustVerdict → Verdict
  | .Insert => .insert
  | .AlreadySame => .alreadySame
  | .Conflict => .conflict

/-- The kernel supplies only the outcome of comparing the instance at the same ID. -/
def comparison (current : Option Nat) (candidate : Nat) : Option Bool :=
  current.map (fun owner => decide (owner = candidate))

/- A free slot and the two outcomes of comparing owners exhaust the inputs. -/
theorem id_verdict_refines (current : Option Nat) (candidate : Nat) :
    ∃ verdict, rustDecide (comparison current candidate) = ok verdict ∧
      absVerdict verdict = idVerdict current candidate := by
  cases current with
  | none => exact ⟨.Insert, rfl, rfl⟩
  | some owner =>
    by_cases same : owner = candidate
    · refine ⟨.AlreadySame, ?_, ?_⟩
      · simp [comparison, same, rustDecide,
          serialization.serializer_id_verdict.SerializerIdVerdict.decide]
      · simp [absVerdict, idVerdict, same]
    · refine ⟨.Conflict, ?_, ?_⟩
      · simp [comparison, same, rustDecide,
          serialization.serializer_id_verdict.SerializerIdVerdict.decide]
      · simp [absVerdict, idVerdict, same]

/-- Assigning a free identifier inserts the candidate. -/
theorem free_id_inserts (candidate : Nat) :
    rustDecide none = ok .Insert ∧ nextOwner .insert none candidate = some candidate := by
  exact ⟨rfl, rfl⟩

/-- Conflict is reported and an already occupied slot keeps its first owner. -/
theorem conflicting_id_keeps_first_owner (owner candidate : Nat) (different : owner ≠ candidate) :
    rustDecide (comparison (some owner) candidate) = ok .Conflict ∧
      nextOwner .conflict (some owner) candidate = some owner := by
  refine ⟨?_, rfl⟩
  simp [comparison, different, rustDecide, serialization.serializer_id_verdict.SerializerIdVerdict.decide]

end SerializationVerdicts.Proofs

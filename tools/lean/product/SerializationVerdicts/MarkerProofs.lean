import RestartHistory.Funs
import SerializationVerdicts.MarkerSpec

/-!
`MarkerVerdict::decide` against `MarkerSpec`, for every registry, name, type, and inheritance.

No `.qnt` describes the registry, and Pekko has none, so the rules are those of a table of names and
of a relation without cycles. `searched` says what the search of the kernel
(`SerializableTypes::is_assignable_from`) answers; `inherits` is the relation that it follows.
-/

namespace SerializationVerdicts.MarkerProofs

open Aeneas Aeneas.Std Result fraktor_actor_domain SerializationVerdicts.MarkerSpec

abbrev RustVerdict := serialization.marker_verdict.MarkerVerdict

variable {Name TypeId Class : Type} [DecidableEq Name]

/-- A name can be given away once, so the two names differ and neither is something else. -/
theorem names_allow_iff (before : Names Name TypeId) (label marker : Name) (type : TypeId) :
    NamesAllow before label marker type ↔
      label ≠ marker ∧ (∀ owner, before label = some owner → owner = some type) ∧
        (∀ owner, before marker = some owner → owner = none) := by
  constructor
  · rintro ⟨after, keeps, named, isAbstract⟩
    refine ⟨?_, ?_, ?_⟩
    · rintro rfl
      simp [named] at isAbstract
    · intro owner registered
      have same := keeps label owner registered
      simpa [named] using same.symm
    · intro owner registered
      have same := keeps marker owner registered
      simpa [isAbstract] using same.symm
  · rintro ⟨different, own, free⟩
    refine ⟨fun other => if other = label then some (some type)
      else if other = marker then some none else before other, ?_, ?_, ?_⟩
    · intro other owner registered
      by_cases isName : other = label
      · subst isName
        simp [own owner registered]
      · by_cases isMarker : other = marker
        · subst isMarker
          simp [isName, free owner registered]
        · simp [isName, isMarker, registered]
    · simp
    · simp [different.symm]

/-- A path that takes the new edge has reached `marked` from `marker` before it does. -/
theorem closes_cycle_iff (inherits : Class → Class → Prop) (marked marker : Class) :
    ClosesCycle inherits marked marker ↔ Relation.ReflTransGen inherits marker marked := by
  constructor
  · intro path
    have reached : ∀ other, Relation.ReflTransGen (Declared inherits marked marker) marker other →
        Relation.ReflTransGen inherits marker marked ∨ Relation.ReflTransGen inherits marker other := by
      intro other path
      induction path with
      | refl => exact .inr .refl
      | tail _ edge known =>
        rcases known with done | sofar
        · exact .inl done
        · rcases edge with old | ⟨rfl, rfl⟩
          · exact .inr (sofar.tail old)
          · exact .inl sofar
    exact (reached marked path).elim id id
  · have kept : ∀ other, Relation.ReflTransGen inherits marker other →
        Relation.ReflTransGen (Declared inherits marked marker) marker other := by
      intro other path
      induction path with
      | refl => exact .refl
      | tail _ edge known => exact known.tail (.inl edge)
    exact kept marked

variable [DecidableEq TypeId]

/-- The verdict on what the kernel reads in the registry. -/
def verdictOn (before : Names Name TypeId) (label marker : Name) (type : TypeId)
    (markerInherits : Bool) : Result RustVerdict :=
  serialization.marker_verdict.MarkerVerdict.decide (decide (label = marker))
    ((before label).map (fun owner => decide (owner = some type)))
    ((before marker).map (fun owner => owner.isNone)) markerInherits

def conflictOf : RustVerdict → Option Conflict
  | .Register => none
  | .MarkerName => some .markerName
  | .TakenName => some .takenName
  | .ConcreteMarker => some .concreteMarker
  | .Cycle => some .cycle

/-- The reported conflict is there, and none before it in the order is. -/
theorem first_conflict_is_reported (before : Names Name TypeId) (inherits : Class → Class → Prop)
    (label marker : Name) (type : TypeId) (marked markerClass : Class) (markerInherits : Bool)
    (searched : markerInherits = true ↔ Relation.ReflTransGen inherits markerClass marked) :
    ∃ verdict, verdictOn before label marker type markerInherits = ok verdict ∧
      ∀ conflict, conflictOf verdict = some conflict ↔
        Holds before inherits label marker type marked markerClass conflict ∧
          ∀ earlier : Conflict, earlier.rank < conflict.rank →
            ¬Holds before inherits label marker type marked markerClass earlier := by
  have cycle := (closes_cycle_iff inherits marked markerClass).trans searched.symm
  have all (property : Conflict → Prop) : (∀ conflict, property conflict) ↔
      property .markerName ∧ property .takenName ∧ property .concreteMarker ∧ property .cycle :=
    ⟨fun every => ⟨every _, every _, every _, every _⟩,
      fun ⟨first, second, third, fourth⟩ conflict => by cases conflict <;> assumption⟩
  unfold verdictOn serialization.marker_verdict.MarkerVerdict.decide
  by_cases same : label = marker
  · refine ⟨.MarkerName, by simp [same], ?_⟩
    simp [all, conflictOf, Holds, Conflict.rank, same]
  · rcases named : before label with _ | owner <;> rcases marks : before marker with _ | _ | other <;>
      cases markerInherits <;> try by_cases own : owner = some type
    all_goals simp_all [conflictOf, Holds, Conflict.rank]

/-- The type is registered exactly when a registry allows both names and no cycle closes. -/
theorem registers_iff_allowed (before : Names Name TypeId) (inherits : Class → Class → Prop)
    (label marker : Name) (type : TypeId) (marked markerClass : Class) (markerInherits : Bool)
    (searched : markerInherits = true ↔ Relation.ReflTransGen inherits markerClass marked) :
    ∃ verdict, verdictOn before label marker type markerInherits = ok verdict ∧
      (verdict = .Register ↔
        NamesAllow before label marker type ∧ ¬ClosesCycle inherits marked markerClass) := by
  rw [names_allow_iff, closes_cycle_iff, ← searched]
  unfold verdictOn serialization.marker_verdict.MarkerVerdict.decide
  by_cases same : label = marker
  · exact ⟨.MarkerName, by simp [same], by simp [same]⟩
  · rcases named : before label with _ | owner <;> rcases marks : before marker with _ | _ | other <;>
      cases markerInherits <;> try by_cases own : owner = some type
    all_goals simp_all

end SerializationVerdicts.MarkerProofs

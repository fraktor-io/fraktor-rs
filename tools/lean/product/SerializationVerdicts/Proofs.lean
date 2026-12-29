import RestartHistory.Funs
import SerializationVerdicts.Spec

/-!
Refines `idVerdict` and `registerSerializer` in
`crates/actor/kernel/specs/interface/serialization_extension_creation_contract.qnt`.
The conflict theorem preserves the owner checked by `firstOwnerKept`.

Refines `chosen`, `severalEvents`, `warnsOfJava` and `notByPekko` in
`crates/actor/kernel/specs/interface/serialization_bindings_contract.qnt`.

Refines `isExempt` and `staysLocal` in
`crates/actor/kernel/specs/interface/serialize_messages_verification_contract.qnt`.
-/

namespace SerializationVerdicts.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain SerializationVerdicts.Spec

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

abbrev RustCandidates := serialization.binding_candidates.BindingCandidates
abbrev RustChoice := serialization.binding_choice.BindingChoice
abbrev RustWarnings := serialization.serializer_warnings.SerializerWarnings

section Lookup

variable {Class Serializer : Type} [DecidableEq Serializer]

/-- What the kernel tells of the rows; `count` is the length of its `Vec`. -/
def candidates (above : Class → Class → Bool) (rows : List (Class × Serializer))
    (count : Std.Usize) : Result RustCandidates :=
  serialization.binding_candidates.BindingCandidates.of count (allAboveFirst above rows) (allSameSerializer rows)

/-- What the kernel does with a choice: the first of the rows, or of those without a Java serializer. -/
def taken (rows notJava : List (Class × Serializer)) : RustChoice → Option (Lookup Serializer)
  | .NoBinding => some .noBinding
  | .OnlyJava => some .onlyJava
  | .First => rows.head?.map (fun row => .found row.2 false)
  | .FirstNotJava => notJava.head?.map (fun row => .found row.2 false)
  | .FirstNotJavaOfSeveral => notJava.head?.map (fun row => .found row.2 true)

/-- The three answers are those of an empty list, of `unique`, and of the rest. -/
theorem candidates_are_unique_or_ambiguous (above : Class → Class → Bool)
    (rows : List (Class × Serializer)) (count : Std.Usize) (measured : count.val = rows.length) :
    candidates above rows count =
      ok (if rows = [] then .Nothing else if unique above rows then .Unique else .Ambiguous) := by
  have zero : (count = 0#usize) ↔ rows = [] := by
    rw [← List.length_eq_zero_iff, ← measured]
    constructor <;> intro h <;> scalar_tac
  have one : (count = 1#usize) ↔ rows.length = 1 := by
    rw [← measured]
    constructor <;> intro h <;> scalar_tac
  unfold candidates serialization.binding_candidates.BindingCandidates.of unique
  by_cases empty : rows = []
  · simp [zero, empty]
  · by_cases single : rows.length = 1
    · simp [zero, one, empty, single]
    · cases allAboveFirst above rows <;> cases allSameSerializer rows <;> simp [zero, one, empty, single]

/-- For every list of rows the kernel takes the serializer of `serializerFor`, and warns when it does. -/
theorem choice_refines_lookup (above : Class → Class → Bool) (java : Serializer → Bool)
    (rows : List (Class × Serializer)) (count others : Std.Usize) (measured : count.val = rows.length)
    (measuredOthers : others.val = (rows.filter (fun row => !java row.2)).length) :
    ∃ all notJava choice,
      candidates above rows count = ok all ∧
      candidates above (rows.filter (fun row => !java row.2)) others = ok notJava ∧
      serialization.binding_choice.BindingChoice.decide all notJava = ok choice ∧
      taken rows (rows.filter (fun row => !java row.2)) choice = some (lookup above java rows) := by
  let judged (list : List (Class × Serializer)) : RustCandidates :=
    if list = [] then .Nothing else if unique above list then .Unique else .Ambiguous
  suffices step : ∃ choice,
      serialization.binding_choice.BindingChoice.decide (judged rows)
        (judged (rows.filter (fun row => !java row.2))) = ok choice ∧
      taken rows (rows.filter (fun row => !java row.2)) choice = some (lookup above java rows) by
    obtain ⟨choice, decided, same⟩ := step
    exact ⟨judged rows, judged (rows.filter (fun row => !java row.2)), choice,
      candidates_are_unique_or_ambiguous above rows count measured,
      candidates_are_unique_or_ambiguous above _ others measuredOthers, decided, same⟩
  cases rows with
  | nil => exact ⟨.NoBinding, rfl, rfl⟩
  | cons first rest =>
    by_cases whole : unique above (first :: rest) = true
    · refine ⟨.First, ?_, ?_⟩
      · simp [judged, whole, serialization.binding_choice.BindingChoice.decide]
      · simp [taken, lookup, whole]
    · cases left : (first :: rest).filter (fun row => !java row.2) with
      | nil =>
        refine ⟨.OnlyJava, ?_, ?_⟩
        · simp [judged, whole, serialization.binding_choice.BindingChoice.decide]
        · simp only [taken, lookup, whole, left]; rfl
      | cons other others =>
        by_cases part : unique above (other :: others) = true
        · refine ⟨.FirstNotJava, ?_, ?_⟩
          · simp [judged, whole, part, serialization.binding_choice.BindingChoice.decide]
          · simp only [taken, lookup, whole, left, part]; rfl
        · refine ⟨.FirstNotJavaOfSeveral, ?_, ?_⟩
          · simp [judged, whole, part, serialization.binding_choice.BindingChoice.decide]
          · simp only [taken, lookup, whole, left, part]; rfl

/-- `:326-332`: a Java serializer is found only where the first row stands for all of them. -/
theorem java_steps_back (above : Class → Class → Bool) (java : Serializer → Bool)
    (rows : List (Class × Serializer)) (serializer : Serializer) (several : Bool)
    (found : lookup above java rows = .found serializer several) (isJava : java serializer = true) :
    unique above rows = true := by
  cases rows with
  | nil => simp [lookup] at found
  | cons first rest =>
    by_contra ambiguous
    cases left : (first :: rest).filter (fun row => !java row.2) with
    | nil => simp only [lookup, ambiguous, left] at found; simp at found
    | cons other others =>
      have kept : other ∈ (first :: rest).filter (fun row => !java row.2) := by simp [left]
      have notJava := (List.mem_filter.mp kept).2
      simp only [lookup, ambiguous, left] at found
      simp at found
      simp [found.1, isJava] at notJava

end Lookup

/-- For all settings, serializers and classes. -/
theorem java_warning_refines (usage noVerification java exemptName marked : Bool) :
    ∃ warnings due, serialization.serializer_warnings.SerializerWarnings.new usage noVerification = ok warnings ∧
      serialization.serializer_warnings.SerializerWarnings.is_java_due warnings java exemptName marked = ok due ∧
      (due = true ↔ JavaIsDue usage noVerification java exemptName marked) := by
  refine ⟨⟨usage, noVerification⟩, ?_⟩
  cases usage <;> cases noVerification <;> cases java <;> cases exemptName <;> cases marked <;>
    simp [serialization.serializer_warnings.SerializerWarnings.new,
      serialization.serializer_warnings.SerializerWarnings.is_java_due, JavaIsDue]

/-- For all classes and serializers. -/
theorem foreign_warning_refines (pekkoClass pekkoSerializer : Bool) :
    ∃ due, serialization.serializer_warnings.SerializerWarnings.is_foreign_due pekkoClass pekkoSerializer = ok due ∧
      (due = true ↔ ForeignIsDue pekkoClass pekkoSerializer) := by
  cases pekkoClass <;> cases pekkoSerializer <;>
    simp [serialization.serializer_warnings.SerializerWarnings.is_foreign_due, ForeignIsDue]

/-- For all settings, prefixes, classes and serializers: the kernel writes a message exactly when
neither of its two questions lets it pass. `javaClass` is a class of Pekko or of `java.lang`. -/
theorem verification_refines (usage noVerification marked javaClass disabledJava : Bool)
    (startsName : List Bool) :
    ∃ warnings due first second,
      serialization.serializer_warnings.SerializerWarnings.new usage noVerification = ok warnings ∧
      serialization.serializer_warnings.SerializerWarnings.is_java_due warnings disabledJava javaClass marked =
        ok due ∧
      serialization.verification_verdict.VerificationVerdict.of_message marked (startsName.any id) = ok first ∧
      serialization.verification_verdict.VerificationVerdict.of_serializer disabledJava due = ok second ∧
      ((first = .RoundTrip ∧ second = .RoundTrip) ↔
        IsWrittenAndReadBack marked startsName disabledJava
          (JavaIsDue usage noVerification disabledJava javaClass marked)) := by
  obtain ⟨warnings, due, made, asked, meaning⟩ :=
    java_warning_refines usage noVerification disabledJava javaClass marked
  have prefixes : startsName.any id = false ↔ ∀ starts ∈ startsName, starts = false := by simp
  refine ⟨warnings, due, ?_⟩
  simp only [IsWrittenAndReadBack, ← meaning, ← prefixes, made, asked]
  cases marked <;> cases startsName.any id <;> cases disabledJava <;> cases due <;>
    simp [serialization.verification_verdict.VerificationVerdict.of_message,
      serialization.verification_verdict.VerificationVerdict.of_serializer]

end SerializationVerdicts.Proofs

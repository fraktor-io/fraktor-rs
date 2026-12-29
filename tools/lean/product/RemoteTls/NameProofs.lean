/-
Proofs about the common name of a subject (`attribute_place.rs` and `common_name_choice.rs` of
`crates/remote/domain/src/tls/`) against `RemoteTls.Spec`. Every theorem covers all inputs.

| source | theorem |
|---|---|
| RFC 2253, 2.3 | `attribute_place_refines` |
| `X509Readers.scala:33-36` | `common_name_at_iff`, `common_name_missing_iff` |
-/
import RemoteTls.Funs
import RemoteTls.Proofs
import RemoteTls.Spec

open Aeneas Aeneas.Std Result
open fraktor_remote_domain

namespace RemoteTls.NameProofs

open RemoteTls.Proofs (ExactBytes nats exact_bytes_is_iff)

abbrev AttributePlace := tls.attribute_place.AttributePlace
abbrev CommonNameChoice := tls.common_name_choice.CommonNameChoice

/-- The place that the extracted code gives a type, as an order. -/
def orderOf : AttributePlace → Ordering
  | .BeforeCommonName => .lt
  | .CommonName => .eq
  | .AfterCommonName => .gt

/- Informal: every identifier is judged as its name in RFC 2253 sorts against `CN`. -/
theorem attribute_place_refines (identifier : ExactBytes) :
    tls.attribute_place.AttributePlace.of identifier ⦃ r => orderOf r = Spec.order (nats identifier.bytes) ⦄ := by
  unfold tls.attribute_place.AttributePlace.of
  simp only [lift]
  generalize hbytes : nats identifier.bytes = bytes
  iterate 8
    step with exact_bytes_is_iff as ⟨ same, hsame ⟩
    rw [hbytes] at hsame
    split
    · rename_i h
      simp only [WP.spec_ok]
      rw [hsame.mp h]
      decide
    rename_i h
    have hnot := fun e => h (hsame.mpr e)
    clear hsame h same
  simp only [WP.spec_ok, orderOf]
  rename_i hcn hl hst hstreet ho hou huid
  unfold Spec.order Spec.typeNames
  have miss : ∀ (key : List Nat) (rest : List (List Nat × String)) (text : String), bytes ≠ key →
      List.lookup bytes ((key, text) :: rest) = List.lookup bytes rest := by
    intro key rest text h
    simp [List.lookup, beq_eq_false_iff_ne.mpr h]
  have bridge : ∀ {key literal : List Nat}, (¬ bytes = literal) → literal = key → bytes ≠ key :=
    fun h e same => h (same.trans e.symm)
  rw [miss _ _ _ (bridge hcn (by decide)), miss _ _ _ (bridge hl (by decide)), miss _ _ _ (bridge hst (by decide)),
    miss _ _ _ (bridge ho (by decide)), miss _ _ _ (bridge hou (by decide))]
  by_cases hc : bytes = [0x55, 4, 6]
  · rw [hc]
    decide
  · rw [miss _ _ _ hc, miss _ _ _ (bridge hstreet (by decide)), miss _ _ _ (bridge hnot (by decide)),
      miss _ _ _ (bridge huid (by decide))]
    rfl

/-- What the loop knows after it has looked at the places from `index` on. -/
def Known (orders : List Ordering) (choice : CommonNameChoice) (index : Nat) : Prop :=
  (∀ k, index ≤ k → orders[k]? ≠ some .lt) ∧
    match choice with
    | .At place => index ≤ place.val ∧ orders[place.val]? = some .eq ∧
        ∀ k, index ≤ k → k < place.val → orders[k]? ≠ some .eq
    | .Missing => ∀ k, index ≤ k → orders[k]? ≠ some .eq

/-- The answer for all places. -/
def Answers (orders : List Ordering) (choice : CommonNameChoice) : Prop :=
  (∀ place, choice = .At place → Spec.IsCommonName orders place.val) ∧
    (choice = .Missing → ∀ place, ¬ Spec.IsCommonName orders place)

/- Informal: once all places are known, the choice is the answer. -/
theorem answers_of_known (orders : List Ordering) (choice : CommonNameChoice) (h : Known orders choice 0) :
    Answers orders choice := by
  obtain ⟨hlt, hchoice⟩ := h
  have hmem : Ordering.lt ∉ orders := by
    intro hin
    obtain ⟨k, hk⟩ := List.mem_iff_getElem?.mp hin
    exact hlt k (Nat.zero_le _) hk
  cases choice with
  | At place =>
    refine ⟨fun other hother => ?_, fun h => by cases h⟩
    cases hother
    exact ⟨hchoice.2.1, fun k hk => hchoice.2.2 k (Nat.zero_le _) hk, hmem⟩
  | Missing =>
    refine ⟨fun other hother => (by cases hother), fun _ place hplace => ?_⟩
    exact hchoice place (Nat.zero_le _) hplace.1

/- Informal: induction on the places left; a type before `CN` ends the search, and a `CN` replaces a later one. -/
theorem common_name_loop_spec (places : Slice AttributePlace) :
    ∀ (n : Nat) (index : Usize) (choice : CommonNameChoice), index.val = n → n ≤ places.length →
      Known (places.val.map orderOf) choice n →
      tls.common_name_choice.CommonNameChoice.of_loop places choice index ⦃ r =>
        Answers (places.val.map orderOf) r ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index choice hn _ hknown
    rw [tls.common_name_choice.CommonNameChoice.of_loop]
    have hnot : ¬ (index > 0#usize) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    exact answers_of_known _ _ hknown
  | succ m ih =>
    intro index choice hn hbound hknown
    rw [tls.common_name_choice.CommonNameChoice.of_loop]
    have hlt : index > 0#usize := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ index1, hindex1 ⟩
    have hindex : index1.val = m := by scalar_tac
    have hinside : index1.val < places.val.length := by
      rw [hindex]
      exact hbound
    have hle : m ≤ places.length := Nat.le_of_succ_le hbound
    step as ⟨ place, hplace ⟩
    have hat : (places.val.map orderOf)[m]? = some (orderOf place) := by
      rw [List.getElem?_map, ← hindex, List.getElem?_eq_getElem hinside, hplace]
      rfl
    clear hplace hlt hindex1
    have cases_le : ∀ k, m ≤ k → k = m ∨ m + 1 ≤ k := fun k hk => (Nat.eq_or_lt_of_le hk).imp Eq.symm id
    cases place with
    | BeforeCommonName =>
      simp only [WP.spec_ok]
      refine ⟨fun other hother => (by cases hother), fun _ other hother => ?_⟩
      exact hother.2.2 (List.mem_of_getElem? hat)
    | CommonName =>
      apply ih index1 _ hindex hle
      refine ⟨fun k hk => ?_, Nat.le_of_eq hindex.symm, by rw [hindex, hat]; rfl, fun k hk hless => ?_⟩
      rcases cases_le k hk with h | h
      · rw [h, hat]
        simp [orderOf]
      · exact hknown.1 k h
      · exact absurd hless (Nat.not_lt.mpr (hindex.symm ▸ hk))
    | AfterCommonName =>
      apply ih index1 _ hindex hle
      have hhead : ∀ k, m ≤ k → (∀ j, m + 1 ≤ j → (places.val.map orderOf)[j]? ≠ some .eq) →
          (places.val.map orderOf)[k]? ≠ some .eq := by
        intro k hk hrest
        rcases cases_le k hk with h | h
        · rw [h, hat]
          simp [orderOf]
        · exact hrest k h
      refine ⟨fun k hk => ?_, ?_⟩
      · rcases cases_le k hk with h | h
        · rw [h, hat]
          simp [orderOf]
        · exact hknown.1 k h
      · have hchoice := hknown.2
        cases choice with
        | Missing => exact fun k hk => hhead k hk hchoice
        | At other =>
          refine ⟨Nat.le_of_succ_le hchoice.1, hchoice.2.1, fun k hk hless => ?_⟩
          rcases cases_le k hk with h | h
          · rw [h, hat]
            simp [orderOf]
          · exact hchoice.2.2 k h hless

/- Informal: all places are looked at, from the last one to the first. -/
theorem common_name_spec (places : Slice AttributePlace) :
    tls.common_name_choice.CommonNameChoice.of places ⦃ r => Answers (places.val.map orderOf) r ⦄ := by
  unfold tls.common_name_choice.CommonNameChoice.of
  have hnone : ∀ k, places.length ≤ k → (places.val.map orderOf)[k]? = none := fun k hk =>
    List.getElem?_eq_none (by simpa using hk)
  apply common_name_loop_spec places _ (Slice.len places) .Missing rfl (by scalar_tac)
  exact ⟨fun k hk => by rw [hnone k hk]; simp, fun k hk => by rw [hnone k hk]; simp⟩

/- Informal: the first `CN` leaves no room for another one, so the place that is found is the only one. -/
theorem common_name_at_iff (places : Slice AttributePlace) :
    tls.common_name_choice.CommonNameChoice.of places ⦃ r =>
      ∀ place : Usize, r = .At place ↔ Spec.IsCommonName (places.val.map orderOf) place.val ⦄ := by
  apply WP.spec_mono (common_name_spec places)
  intro r hr place
  refine ⟨hr.1 place, fun hplace => ?_⟩
  cases r with
  | Missing => exact absurd hplace (hr.2 rfl _)
  | At other =>
    have hother := hr.1 other rfl
    rcases Nat.lt_trichotomy place.val other.val with h | h | h
    · exact absurd hplace.1 (hother.2.1 _ h)
    · rw [UScalar.eq_of_val_eq h]
    · exact absurd hother.1 (hplace.2.1 _ h)

/- Informal: nothing is found exactly when no attribute is the common name. -/
theorem common_name_missing_iff (places : Slice AttributePlace) :
    tls.common_name_choice.CommonNameChoice.of places ⦃ r =>
      r = .Missing ↔ ∀ place, ¬ Spec.IsCommonName (places.val.map orderOf) place ⦄ := by
  apply WP.spec_mono (common_name_spec places)
  intro r hr
  refine ⟨hr.2, fun hall => ?_⟩
  cases r with
  | Missing => rfl
  | At other => exact absurd (hr.1 other rfl) (hall _)

end RemoteTls.NameProofs

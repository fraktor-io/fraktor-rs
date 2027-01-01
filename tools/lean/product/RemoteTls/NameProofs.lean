/-
Proofs about the common name of a subject (`attribute_place.rs` and `common_name_choice.rs` of
`crates/remote/domain/src/tls/`) against `RemoteTls.Spec`. Every theorem covers all inputs.

| source | theorem |
|---|---|
| RFC 2253, 2.3 | `attribute_place_refines` |
| `X509Readers.scala:33-36` | `common_name_at_iff`, `common_name_missing_iff` |
| the order of `String.compareTo` | `sorts_before_iff` |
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

/-- The code units as numbers. -/
def units (key : Slice U16) : List Nat := key.val.map (·.val)

/- Informal: induction on the code units left of the right key. A left key that ends first is less, and the first
code units that differ decide. -/
theorem sorts_before_loop_spec (left right : Slice U16) :
    ∀ (n : Nat) (index : Usize), right.length - index.val = n →
      tls.common_name_choice.CommonNameChoice.sorts_before_loop left right index ⦃ r =>
        r = true ↔ (units left).drop index.val < (units right).drop index.val ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn
    rw [tls.common_name_choice.CommonNameChoice.sorts_before_loop]
    have hnot : ¬ (index < Slice.len right) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
    have hnil : (units right).drop index.val = [] :=
      List.drop_eq_nil_of_le (by simp only [units, List.length_map]; scalar_tac)
    rw [hnil]
    exact List.not_lt_nil _
  | succ m ih =>
    intro index hn
    rw [tls.common_name_choice.CommonNameChoice.sorts_before_loop]
    have hlt : index < Slice.len right := by scalar_tac
    have hright : index.val < (units right).length := by
      simp only [units, List.length_map]
      scalar_tac
    simp only [hlt, ↓reduceIte]
    rw [List.drop_eq_getElem_cons hright]
    by_cases hend : index ≥ Slice.len left
    · simp only [hend, ↓reduceIte, WP.spec_ok, true_iff]
      rw [List.drop_eq_nil_of_le (by simp only [units, List.length_map]; scalar_tac)]
      exact List.nil_lt_cons _ _
    · have hleft : index.val < (units left).length := by
        simp only [units, List.length_map]
        scalar_tac
      simp only [hend, ↓reduceIte]
      rw [List.drop_eq_getElem_cons hleft]
      step as ⟨ x, hx ⟩
      step as ⟨ y, hy ⟩
      have hxat : (units left)[index.val] = x.val := by simp [units, hx]
      have hyat : (units right)[index.val] = y.val := by simp [units, hy]
      rw [hxat, hyat, List.cons_lt_cons_iff]
      by_cases hsame : x = y
      · simp only [hsame, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte]
        step as ⟨ index1, hindex1 ⟩
        apply WP.spec_mono (ih index1 (by scalar_tac))
        intro r hr
        rw [hr, hindex1]
        simp
      · have hne : (x != y) = true := by simp [hsame]
        have hval : x.val ≠ y.val := fun e => hsame (UScalar.eq_of_val_eq e)
        simp only [hne, ↓reduceIte, WP.spec_ok, decide_eq_true_eq, hval, false_and, or_false]
        exact UScalar.lt_equiv x y

/- Informal: the whole keys are compared, whatever their lengths. -/
theorem sorts_before_iff (left right : Slice U16) :
    tls.common_name_choice.CommonNameChoice.sorts_before left right ⦃ r =>
      r = true ↔ units left < units right ⦄ := by
  simpa using sorts_before_loop_spec left right _ 0#usize rfl

/-- What the loop knows after it has looked at the attributes from `index` on. -/
def Known (attributes : List (Ordering × List Nat)) (choice : CommonNameChoice) (index : Nat) : Prop :=
  (∀ k, index ≤ k → ∀ value, attributes[k]? ≠ some (.lt, value)) ∧
    match choice with
    | .At place => ∃ key, attributes[place.val]? = some (.eq, key) ∧ index ≤ place.val ∧
        ∀ k, index ≤ k → ∀ value, attributes[k]? = some (.eq, value) → key ≤ value ∧ (k < place.val → key < value)
    | .Missing => ∀ k, index ≤ k → ∀ value, attributes[k]? ≠ some (.eq, value)

/-- The answer for all attributes. -/
def Answers (attributes : List (Ordering × List Nat)) (choice : CommonNameChoice) : Prop :=
  (∀ place, choice = .At place → Spec.IsCommonName attributes place.val) ∧
    (choice = .Missing → ∀ place, ¬ Spec.IsCommonName attributes place)

/- Informal: once all attributes are known, the choice is the answer. -/
theorem answers_of_known (attributes : List (Ordering × List Nat)) (choice : CommonNameChoice)
    (h : Known attributes choice 0) : Answers attributes choice := by
  obtain ⟨hlt, hchoice⟩ := h
  have hmem : ∀ entry ∈ attributes, entry.1 ≠ .lt := by
    rintro ⟨order, value⟩ hin rfl
    obtain ⟨k, hk⟩ := List.mem_iff_getElem?.mp hin
    exact hlt k (Nat.zero_le _) value hk
  cases choice with
  | At place =>
    refine ⟨fun other hother => ?_, fun h => by cases h⟩
    cases hother
    obtain ⟨key, hkey, _, hleast⟩ := hchoice
    exact ⟨hmem, key, hkey, fun k value hk => hleast k (Nat.zero_le _) value hk⟩
  | Missing =>
    refine ⟨fun other hother => (by cases hother), fun _ place hplace => ?_⟩
    obtain ⟨_, key, hkey, _⟩ := hplace
    exact hchoice place (Nat.zero_le _) key hkey

section Steps

variable {attributes : List (Ordering × List Nat)} {m : Nat} {key : List Nat}

private theorem at_or_after {k : Nat} (h : m ≤ k) : k = m ∨ m + 1 ≤ k := (Nat.eq_or_lt_of_le h).imp Eq.symm id

/- Informal: an attribute whose type sorts after `CN` changes nothing. -/
theorem known_after (hat : attributes[m]? = some (.gt, key)) {choice : CommonNameChoice}
    (h : Known attributes choice (m + 1)) : Known attributes choice m := by
  refine ⟨fun k hk value => ?_, ?_⟩
  · rcases at_or_after hk with rfl | hk
    · simp [hat]
    · exact h.1 k hk value
  · have hchoice := h.2
    cases choice with
    | Missing =>
      intro k hk value
      rcases at_or_after hk with rfl | hk
      · simp [hat]
      · exact hchoice k hk value
    | At place =>
      obtain ⟨best, hbest, hle, hleast⟩ := hchoice
      refine ⟨best, hbest, Nat.le_of_succ_le hle, fun k hk value hvalue => ?_⟩
      rcases at_or_after hk with rfl | hk
      · simp [hat] at hvalue
      · exact hleast k hk value hvalue

/- Informal: a choice that is less than the common name in front of it stays. -/
theorem known_stays (hat : attributes[m]? = some (.eq, key)) {place : Usize} {best : List Nat}
    (hbest : attributes[place.val]? = some (.eq, best)) (hless : best < key)
    (h : Known attributes (.At place) (m + 1)) : Known attributes (.At place) m := by
  obtain ⟨hlt, known, hknown, hle, hleast⟩ := h
  cases Option.some.inj (hknown.symm.trans hbest)
  refine ⟨fun k hk value => ?_, best, hbest, Nat.le_of_succ_le hle, fun k hk value hvalue => ?_⟩
  · rcases at_or_after hk with rfl | hk
    · simp [hat]
    · exact hlt k hk value
  · rcases at_or_after hk with rfl | hk
    · cases Option.some.inj (hat.symm.trans hvalue)
      exact ⟨le_of_lt hless, fun _ => hless⟩
    · exact hleast k hk value hvalue

/- Informal: a common name that no later one is less than becomes the choice. -/
theorem known_moves (hat : attributes[m]? = some (.eq, key)) {index : Usize} (hindex : index.val = m)
    {choice : CommonNameChoice} (h : Known attributes choice (m + 1))
    (hleast : ∀ k, m + 1 ≤ k → ∀ value, attributes[k]? = some (.eq, value) → key ≤ value) :
    Known attributes (.At index) m := by
  subst hindex
  refine ⟨fun k hk value => ?_, key, hat, Nat.le_refl _, fun k hk value hvalue => ?_⟩
  · rcases at_or_after hk with rfl | hk
    · simp [hat]
    · exact h.1 k hk value
  · refine ⟨?_, fun hless => absurd hless (Nat.not_lt.mpr hk)⟩
    rcases at_or_after hk with rfl | hk
    · cases Option.some.inj (hat.symm.trans hvalue)
      exact le_refl _
    · exact hleast k hk value hvalue

end Steps

section Keys

variable {K : Type} {texts : core.convert.AsRef K (Slice U16)} {view : K → Slice U16}

/-- The attributes as the specification sees them. -/
def attributesOf (view : K → Slice U16) (attributes : Slice (AttributePlace × K)) : List (Ordering × List Nat) :=
  attributes.val.map fun entry => (orderOf entry.1, units (view entry.2))

/- Informal: induction on the attributes left. A type before `CN` ends the search, and a `CN` replaces the choice
unless the choice is less. -/
theorem common_name_loop_spec (hview : ∀ n, texts.as_ref n = ok (view n)) (attributes : Slice (AttributePlace × K)) :
    ∀ (n : Nat) (index : Usize) (choice : CommonNameChoice), index.val = n → n ≤ attributes.length →
      Known (attributesOf view attributes) choice n →
      tls.common_name_choice.CommonNameChoice.of_loop texts attributes choice index ⦃ r =>
        Answers (attributesOf view attributes) r ⦄ := by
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
    have hle : m ≤ attributes.length := Nat.le_of_succ_le hbound
    have hinside : index1.val < attributes.val.length := by
      rw [hindex]
      exact hbound
    step as ⟨ entry, hentry ⟩
    obtain ⟨place, text⟩ := entry
    have hat : (attributesOf view attributes)[m]? = some (orderOf place, units (view text)) := by
      rw [attributesOf, List.getElem?_map, ← hindex, List.getElem?_eq_getElem hinside, ← hentry]
      rfl
    cases place with
    | BeforeCommonName =>
      apply (WP.spec_ok _).mpr
      refine ⟨fun other hother => (by cases hother), fun _ other hother => ?_⟩
      exact hother.1 _ (List.mem_of_getElem? hat) rfl
    | AfterCommonName => exact ih index1 _ hindex hle (known_after hat hknown)
    | CommonName =>
      cases choice with
      | Missing =>
        simp only [uncurry_apply_pair, bind_ok, Bool.false_eq_true, ↓reduceIte]
        exact ih index1 _ hindex hle
          (known_moves hat hindex hknown fun k hk value hvalue => absurd hvalue (hknown.2 k hk value))
      | At best =>
        simp only [uncurry_apply_pair]
        obtain ⟨least, hleast, _, hall⟩ := hknown.2
        have hinside : best.val < attributes.val.length := by
          have := (List.getElem?_eq_some_iff.mp hleast).1
          simpa [attributesOf] using this
        step as ⟨ other, hother ⟩
        obtain ⟨otherPlace, otherText⟩ := other
        have hkey : least = units (view otherText) := by
          rw [attributesOf, List.getElem?_map, List.getElem?_eq_getElem hinside, ← hother] at hleast
          exact (congrArg Prod.snd (Option.some.inj hleast)).symm
        simp only [uncurry_apply_pair, hview, bind_ok]
        step with sorts_before_iff as ⟨ stays, hstays ⟩
        rw [← hkey] at hstays
        split
        · rename_i h
          exact ih index1 _ hindex hle (known_stays hat hleast (hstays.mp h) hknown)
        · rename_i h
          have hnot : units (view text) ≤ least := not_lt.mp fun e => h (hstays.mpr e)
          exact ih index1 _ hindex hle
            (known_moves hat hindex hknown fun k hk value hvalue => le_trans hnot (hall k hk value hvalue).1)

/- Informal: all attributes are looked at, from the last one to the first. -/
theorem common_name_spec (hview : ∀ n, texts.as_ref n = ok (view n)) (attributes : Slice (AttributePlace × K)) :
    tls.common_name_choice.CommonNameChoice.of texts attributes ⦃ r =>
      Answers (attributesOf view attributes) r ⦄ := by
  unfold tls.common_name_choice.CommonNameChoice.of
  have hnone : ∀ k, attributes.length ≤ k → (attributesOf view attributes)[k]? = none := fun k hk =>
    List.getElem?_eq_none (by simpa [attributesOf] using hk)
  apply common_name_loop_spec hview attributes _ (Slice.len attributes) .Missing rfl (by scalar_tac)
  exact ⟨fun k hk value => by rw [hnone k hk]; simp, fun k hk value => by rw [hnone k hk]; simp⟩

/- Informal: of two places that both are the answer, the key of the later one is less, and it is not. -/
theorem common_name_at_iff (hview : ∀ n, texts.as_ref n = ok (view n)) (attributes : Slice (AttributePlace × K)) :
    tls.common_name_choice.CommonNameChoice.of texts attributes ⦃ r =>
      ∀ place : Usize, r = .At place ↔ Spec.IsCommonName (attributesOf view attributes) place.val ⦄ := by
  apply WP.spec_mono (common_name_spec hview attributes)
  intro r hr place
  have unique : ∀ {left right : Nat}, Spec.IsCommonName (attributesOf view attributes) left →
      Spec.IsCommonName (attributesOf view attributes) right → ¬ left < right := by
    rintro left right ⟨_, first, hfirst, hleast⟩ ⟨_, second, hsecond, hbefore⟩ hless
    exact absurd ((hbefore left first hfirst).2 hless) (not_lt.mpr (hleast right second hsecond).1)
  refine ⟨hr.1 place, fun hplace => ?_⟩
  cases r with
  | Missing => exact absurd hplace (hr.2 rfl _)
  | At other =>
    have hother := hr.1 other rfl
    rw [UScalar.eq_of_val_eq (Nat.le_antisymm (Nat.not_lt.mp (unique hplace hother))
      (Nat.not_lt.mp (unique hother hplace)))]

/- Informal: nothing is found exactly when no attribute is the common name. -/
theorem common_name_missing_iff (hview : ∀ n, texts.as_ref n = ok (view n))
    (attributes : Slice (AttributePlace × K)) :
    tls.common_name_choice.CommonNameChoice.of texts attributes ⦃ r =>
      r = .Missing ↔ ∀ place, ¬ Spec.IsCommonName (attributesOf view attributes) place ⦄ := by
  apply WP.spec_mono (common_name_spec hview attributes)
  intro r hr
  refine ⟨hr.2, fun hall => ?_⟩
  cases r with
  | Missing => rfl
  | At other => exact absurd (hr.1 other rfl) (hall _)

end Keys

end RemoteTls.NameProofs

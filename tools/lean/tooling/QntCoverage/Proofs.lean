-- SPDX-License-Identifier: Apache-2.0
import QntCoverage.Funs
import QntCoverage.Spec

/-!
`names_mutant` packs the current word into one number. The proof goes in three steps:
1. each extracted helper equals a function on naturals;
2. the packed number of a word equals the number of a marker only for that marker (`packed_marker`);
3. the loop visits the words of `List.splitBy` in order (`loop_words`).
-/
open Aeneas Aeneas.Std Result check_domain.qnt_coverage
namespace QntCoverage.Proofs
open QntCoverage.Spec

/-! ### Words as numbers -/

def push (code c : Nat) : Nat := if 72057594037927936 ≤ code then code else code * 256 + lower c

def pack (word : List Nat) : Nat := word.foldl push 1

def marked (code : Nat) : Bool :=
  decide (code = 23229799 ∨ code = 401826207854196 ∨ code = 389718611813742)

theorem lower_lt (c : Nat) (h : c < 256) : lower c < 256 := by
  unfold lower upper
  split <;> simp_all; agrind

theorem pack_snoc (w : List Nat) (c : Nat) : pack (w ++ [c]) = push (pack w) c := by
  simp [pack]

theorem push_ge (code c : Nat) (h : 1 ≤ code) : 256 ≤ push code c := by
  unfold push
  split <;> agrind

theorem pack_pos (w : List Nat) : 1 ≤ pack w := by
  induction w using List.reverseRecOn with
  | nil => simp [pack]
  | append_singleton w c ih =>
    rw [pack_snoc]
    exact Nat.le_trans (by decide) (push_ge _ c ih)

theorem pack_one (w : List Nat) : pack w = 1 ↔ w = [] := by
  constructor
  · intro h
    induction w using List.reverseRecOn with
    | nil => rfl
    | append_singleton w c _ =>
      have := push_ge (pack w) c (pack_pos w)
      rw [pack_snoc] at h
      agrind
  · rintro rfl
    rfl

/-- The last letter of a packed word can be read back. -/
theorem pack_peel (w : List Nat) (small : ∀ c ∈ w, c < 256) (k d : Nat) (hk : 1 ≤ k) (hd : d < 256)
    (short : k * 256 + d < 72057594037927936) :
    pack w = k * 256 + d ↔ ∃ v c, w = v ++ [c] ∧ pack v = k ∧ lower c = d := by
  constructor
  · intro h
    induction w using List.reverseRecOn with
    | nil => simp [pack] at h; agrind
    | append_singleton v c _ =>
      have hc : lower c < 256 := lower_lt c (small c (by simp))
      rw [pack_snoc] at h
      unfold push at h
      split at h
      · agrind
      · exact ⟨v, c, rfl, by agrind, by agrind⟩
  · rintro ⟨v, c, rfl, rfl, rfl⟩
    rw [pack_snoc]
    unfold push
    have : ¬ 72057594037927936 ≤ pack v := by agrind
    simp [this]

/-- A list of letters, last one first, that a packed word spells below the leading 1. -/
def code : List Nat → Nat
  | [] => 1
  | d :: ds => code ds * 256 + d

theorem code_pos (ds : List Nat) : 1 ≤ code ds := by
  induction ds with
  | nil => simp [code]
  | cons d ds ih => simp only [code]; agrind

theorem pack_code (ds : List Nat) (letters : ∀ d ∈ ds, d < 256) (short : code ds < 72057594037927936)
    (w : List Nat) (small : ∀ c ∈ w, c < 256) :
    pack w = code ds ↔ w.map lower = ds.reverse := by
  induction ds generalizing w with
  | nil => simp [code, pack_one]
  | cons d ds ih =>
    have hd : d < 256 := letters d (by simp)
    simp only [code] at short ⊢
    have shorter : code ds < 72057594037927936 := by agrind
    rw [pack_peel w small (code ds) d (code_pos ds) hd short]
    constructor
    · rintro ⟨v, c, rfl, hv, hc⟩
      have := (ih (fun x hx => letters x (by simp [hx])) shorter v (fun x hx => small x (by simp [hx]))).mp hv
      simp [this, hc]
    · intro h
      rcases List.eq_nil_or_concat w with rfl | ⟨v, c, rfl⟩
      · simp at h
      · simp only [List.concat_eq_append, List.map_append, List.map_cons, List.map_nil,
          List.reverse_cons] at h
        obtain ⟨hv, hc⟩ := List.append_inj' h rfl
        refine ⟨v, c, by simp, ?_, by simpa using hc⟩
        exact (ih (fun x hx => letters x (by simp [hx])) shorter v (fun x hx => small x (by simp [hx]))).mpr hv

theorem packed_marker (w : List Nat) (small : ∀ c ∈ w, c < 256) :
    marked (pack w) = true ↔ w.map lower ∈ markers := by
  have bug := pack_code [103, 117, 98] (by decide) (by decide) w small
  have mutant := pack_code [116, 110, 97, 116, 117, 109] (by decide) (by decide) w small
  have broken := pack_code [110, 101, 107, 111, 114, 98] (by decide) (by decide) w small
  have hb : code [103, 117, 98] = 23229799 := by decide
  have hm : code [116, 110, 97, 116, 117, 109] = 401826207854196 := by decide
  have hk : code [110, 101, 107, 111, 114, 98] = 389718611813742 := by decide
  rw [hb] at bug
  rw [hm] at mutant
  rw [hk] at broken
  have hs : markers = [[98, 117, 103], [109, 117, 116, 97, 110, 116], [98, 114, 111, 107, 101, 110]] := by
    decide
  simp only [marked, decide_eq_true_eq, bug, mutant, broken, hs]
  simp

/-! ### The scan over the words -/

/-- The loop on a list: `word` packs the letters since the last boundary. -/
def scan (word before : Nat) : List Nat → Bool
  | [] => marked word
  | b :: rest =>
    if sameWord before b then scan (push word b) b rest
    else marked word || scan (push 1 b) b rest

theorem scan_words (rest : List Nat) (a : Nat) (g : List Nat) (gs : List (List Nat))
    (hrest : ∀ c ∈ rest, c < 256) (ha : a < 256) (hg : ∀ c ∈ g, c < 256) :
    ((∃ w ∈ List.splitBy.loop sameWord rest a g gs, w.map lower ∈ markers) ↔
      (∃ w ∈ gs, w.map lower ∈ markers) ∨ scan (pack ((a :: g).reverse)) a rest = true) := by
  have hword : ∀ c ∈ (a :: g).reverse, c < 256 := by
    intro c hc
    rcases List.mem_cons.mp (List.mem_reverse.mp hc) with rfl | h
    · exact ha
    · exact hg c h
  induction rest generalizing a g gs with
  | nil =>
    simp only [List.splitBy.loop, scan, packed_marker _ hword, List.mem_reverse, List.mem_cons,
      exists_eq_or_imp]
    exact Or.comm
  | cons b rest ih =>
    have hb : b < 256 := hrest b (by simp)
    have hrest' : ∀ c ∈ rest, c < 256 := fun c hc => hrest c (by simp [hc])
    have hag : ∀ c ∈ a :: g, c < 256 := fun c hc => hword c (List.mem_reverse.mpr hc)
    simp only [List.splitBy.loop, scan]
    cases joined : sameWord a b with
    | true =>
      have hword' : ∀ c ∈ (b :: a :: g).reverse, c < 256 := by
        intro c hc
        rcases List.mem_cons.mp (List.mem_reverse.mp hc) with rfl | h
        · exact hb
        · exact hag c h
      simp only [↓reduceIte]
      refine (ih b (a :: g) gs hrest' hb hag hword').trans ?_
      rw [List.reverse_cons (a := b), pack_snoc]
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      refine (ih b [] ((a :: g).reverse :: gs) hrest' hb (by simp) (by simpa using hb)).trans ?_
      have one : pack [b].reverse = push 1 b := by simp [pack]
      rw [one, Bool.or_eq_true, packed_marker _ hword]
      simp only [List.mem_cons, exists_eq_or_imp]
      constructor
      · rintro ((h | h) | h)
        · exact Or.inr (Or.inl h)
        · exact Or.inl h
        · exact Or.inr (Or.inr h)
      · rintro (h | h | h)
        · exact Or.inl (Or.inr h)
        · exact Or.inl (Or.inl h)
        · exact Or.inr h

theorem scan_name (text : List Nat) (small : ∀ c ∈ text, c < 256) :
    scan 1 0 text = true ↔ namesMutant text := by
  unfold namesMutant
  cases text with
  | nil => simp [scan, marked, List.splitBy]
  | cons b rest =>
    have apart : sameWord 0 b = false := by simp [sameWord, alphanumeric, upper, lowerOrDigit]
    have one : pack [b].reverse = push 1 b := by simp [pack]
    have h := scan_words rest b [] [] (fun c hc => small c (by simp [hc])) (small b (by simp)) (by simp)
    rw [one] at h
    simp only [scan, apart, Bool.false_eq_true, ↓reduceIte, List.splitBy]
    rw [h]
    simp [marked]

/-! ### The extracted functions -/

theorem is_upper_eq (b : U8) : is_upper b = ok (upper b.val) := by
  unfold is_upper upper
  split <;> simp <;> scalar_tac

theorem is_lower_or_digit_eq (b : U8) : is_lower_or_digit b = ok (lowerOrDigit b.val) := by
  unfold is_lower_or_digit lowerOrDigit
  split_ifs <;> refine congrArg ok ?_ <;> rw [Bool.eq_iff_iff] <;>
    simp only [decide_eq_true_eq, eq_self, true_iff, false_iff, Bool.false_eq_true] <;> scalar_tac

theorem upper_excludes (c : Nat) (h : upper c = true) : lowerOrDigit c = false := by
  simp only [upper, lowerOrDigit, decide_eq_true_eq, decide_eq_false_iff_not] at *
  agrind

theorem joins_eq (a b : U8) : joins a b = ok (sameWord a.val b.val) := by
  unfold joins sameWord alphanumeric
  simp only [is_upper_eq, is_lower_or_digit_eq]
  have ha := upper_excludes a.val
  have hb := upper_excludes b.val
  cases hua : upper a.val <;> cases hub : upper b.val <;> cases hla : lowerOrDigit a.val <;>
    cases hlb : lowerOrDigit b.val <;> simp_all

theorem is_marker_eq (word : U64) : is_marker word = ok (marked word.val) := by
  unfold is_marker marked
  simp only [BUG, MUTANT, BROKEN]
  split_ifs <;> simp <;> scalar_tac

theorem letter_spec (b : U8) :
    (if upper b.val = true then b + 32#u8 else ok b) ⦃ l => l.val = lower b.val ⦄ := by
  unfold lower
  by_cases h : upper b.val = true
  · have : b.val ≤ 90 := by simp [upper] at h; exact h.2
    simp only [h, ↓reduceIte]
    step as ⟨l, hl⟩
    exact hl
  · simp [h]

theorem with_letter_spec (word : U64) (b : U8) :
    with_letter word b ⦃ r => r.val = push word.val b.val ⦄ := by
  unfold with_letter push
  simp only [LONG_WORD, is_upper_eq]
  by_cases long : 72057594037927936 ≤ word.val
  · have : word ≥ 72057594037927936#u64 := by scalar_tac
    simp [this, long]
  · have : ¬ word ≥ 72057594037927936#u64 := by scalar_tac
    simp only [this, long, ↓reduceIte]
    step with letter_spec as ⟨letter, hletter⟩
    step as ⟨shifted, hshifted⟩
    step as ⟨wide, hwide⟩
    step as ⟨code', hcode⟩
    simp_all

/-- The bytes of a slice as naturals. -/
def values (text : Slice U8) : List Nat := text.val.map (·.val)

theorem loop_scans (text : Slice U8) :
    ∀ (n : Nat) (at' : Usize) (word : U64) (before : U8), text.length - at'.val = n →
      names_mutant_loop text word before at' ⦃ r =>
        r = scan word.val before.val ((values text).drop at'.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro at' word before hn
    rw [names_mutant_loop]
    have hend : ¬ at' < Slice.len text := by scalar_tac
    have hdrop : (values text).drop at'.val = [] := by
      apply List.drop_eq_nil_of_le
      simp only [values, List.length_map]
      scalar_tac
    simp only [hend, ↓reduceIte, is_marker_eq, WP.spec_ok, hdrop, scan]
  | succ k ih =>
    intro at' word before hn
    rw [names_mutant_loop]
    have hlt : at' < Slice.len text := by scalar_tac
    have hin : at'.val < text.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨byte, hbyte⟩
    have hdrop : (values text).drop at'.val = byte.val :: (values text).drop (at'.val + 1) := by
      rw [List.drop_eq_getElem_cons (by simpa [values] using hin)]
      simp [values, hbyte]
    rw [hdrop]
    simp only [joins_eq, is_marker_eq, scan]
    cases sameWord before.val byte.val with
    | true =>
      simp
      step with with_letter_spec as ⟨word1, hword1⟩
      step as ⟨at1, hat1⟩
      refine WP.spec_mono (ih at1 word1 byte (by scalar_tac)) ?_
      intro r hr
      rw [hr, hword1, hat1]
    | false =>
      cases marked word.val with
      | true => simp
      | false =>
        simp
        step with with_letter_spec as ⟨word1, hword1⟩
        step as ⟨at1, hat1⟩
        refine WP.spec_mono (ih at1 word1 byte (by scalar_tac)) ?_
        intro r hr
        rw [hr, hword1, hat1]
        simp [EMPTY_WORD]

/-- For every text, the classifier answers whether one of its whole words is a marker. -/
theorem names_mutant_iff (text : Slice U8) :
    names_mutant text ⦃ r => (r = true ↔ namesMutant (values text)) ⦄ := by
  unfold names_mutant
  refine WP.spec_mono (loop_scans text _ 0#usize EMPTY_WORD 0#u8 rfl) ?_
  intro r hr
  have small : ∀ c ∈ values text, c < 256 := by
    intro c hc
    obtain ⟨b, _, rfl⟩ := List.mem_map.mp hc
    scalar_tac
  rw [hr, ← scan_name _ small]
  simp [EMPTY_WORD]

/-- `Debug` holds `bug` without being a mutant; a hump, a separator and an upper-case word count. -/
theorem documented_names :
    ¬ namesMutant (bytes "publishesDebugTest") ∧ ¬ namesMutant (bytes "initForgetsToWakeUp") ∧
      ¬ namesMutant [] ∧ namesMutant (bytes "stepBugLooksAtNewest") ∧
      namesMutant (bytes "init__brokenStep") ∧ namesMutant (bytes "MUTANT") := by
  decide

theorem excluded_iff (mutant observed : Bool) :
    variant_verdict mutant observed = ok VariantVerdict.Excluded ↔ mutant = true := by
  cases mutant <;> cases observed <;> simp [variant_verdict]

theorem reached_iff (mutant observed : Bool) :
    variant_verdict mutant observed = ok VariantVerdict.Reached ↔ mutant = false ∧ observed = true := by
  cases mutant <;> cases observed <;> simp [variant_verdict]

theorem missed_iff (mutant observed : Bool) :
    variant_verdict mutant observed = ok VariantVerdict.Missed ↔ mutant = false ∧ observed = false := by
  cases mutant <;> cases observed <;> simp [variant_verdict]

theorem variable_iff (variable' taken offered : Bool) :
    action_origin variable' taken offered = ok ActionOrigin.Variable ↔ variable' = true := by
  cases variable' <;> cases taken <;> cases offered <;> simp [action_origin]

theorem action_taken_iff (variable' taken offered : Bool) :
    action_origin variable' taken offered = ok ActionOrigin.ActionTaken ↔
      variable' = false ∧ taken = true ∧ offered = true := by
  cases variable' <;> cases taken <;> cases offered <;> simp [action_origin]

theorem unknown_iff (variable' taken offered : Bool) :
    action_origin variable' taken offered = ok ActionOrigin.Unknown ↔
      variable' = false ∧ (taken = false ∨ offered = false) := by
  cases variable' <;> cases taken <;> cases offered <;> simp [action_origin]

/-- Nothing is reported without a trace, without a declared variant, or for impossible counts. -/
theorem no_percentage (measured : Bool) (hit declared : U64)
    (h : measured = false ∨ declared.val = 0 ∨ declared.val < hit.val) :
    coverage_tenths measured hit declared = ok none := by
  unfold coverage_tenths
  cases measured with
  | false => rfl
  | true =>
    by_cases zero : declared = 0#u64
    · simp [zero]
    · have over : hit > declared := by
        rcases h with h | h | h
        · simp at h
        · exact absurd (UScalar.eq_of_val_eq (by simpa using h)) zero
        · scalar_tac
      simp [zero, over]

/-- Otherwise the result is the only number of tenths `t` with
`t ≤ 1000 * hit / declared < t + 1`, for every 64-bit count. -/
theorem percentage_floor (hit declared : U64) (some_declared : 0 < declared.val)
    (within : hit.val ≤ declared.val) :
    coverage_tenths true hit declared ⦃ r => ∃ t, r = some t ∧
      t.val * declared.val ≤ hit.val * 1000 ∧ hit.val * 1000 < (t.val + 1) * declared.val ⦄ := by
  unfold coverage_tenths
  have zero : declared ≠ 0#u64 := by rintro rfl; simp at some_declared
  have over : ¬ hit > declared := by scalar_tac
  simp only [↓reduceIte, zero, over]
  have bound : hit.val * 1000 / declared.val ≤ 1000 :=
    Nat.div_le_of_le_mul (by rw [Nat.mul_comm declared.val]; rw [Nat.mul_comm hit.val]; exact Nat.mul_le_mul_left _ within)
  step as ⟨wide, hwide⟩
  step as ⟨scaled, hscaled⟩
  step as ⟨total, htotal⟩
  step as ⟨quotient, hquotient⟩
  have hq : quotient.val = hit.val * 1000 / declared.val := by simp_all
  step as ⟨tenths, htenths⟩
  have ht : tenths.val = hit.val * 1000 / declared.val := by
    rw [htenths, UScalar.cast_val_eq, hq]
    apply Nat.mod_eq_of_lt
    exact Nat.lt_of_le_of_lt bound (by decide)
  refine ⟨tenths, rfl, ?_, ?_⟩
  · rw [ht]; exact Nat.div_mul_le_self _ _
  · rw [ht, Nat.mul_comm (_ + 1)]; exact Nat.lt_mul_div_succ _ some_declared

/-- 100.0% is shown exactly when nothing is missed. -/
theorem full_iff (hit declared : U64) (some_declared : 0 < declared.val) (within : hit.val ≤ declared.val) :
    coverage_tenths true hit declared ⦃ r => ∃ t, r = some t ∧ t.val ≤ 1000 ∧
      (t.val = 1000 ↔ hit.val = declared.val) ⦄ := by
  refine WP.spec_mono (percentage_floor hit declared some_declared within) ?_
  rintro r ⟨t, rfl, low, high⟩
  have le : t.val ≤ 1000 := by
    by_contra h
    have : 1001 * declared.val ≤ t.val * declared.val := Nat.mul_le_mul_right _ (by agrind)
    agrind
  refine ⟨t, rfl, le, ?_, ?_⟩
  · intro h
    rw [h] at low
    agrind
  · intro h
    rw [h, Nat.mul_comm] at high
    have := Nat.lt_of_mul_lt_mul_right high
    agrind

end QntCoverage.Proofs

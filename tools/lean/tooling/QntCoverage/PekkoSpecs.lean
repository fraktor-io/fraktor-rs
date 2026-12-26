-- SPDX-License-Identifier: Apache-2.0
import QntCoverage.Funs
import QntCoverage.Spec

/-!
The decisions of `xtask qnt-coverage --pekko-specs` on the extraction of
`check-domain/src/pekko_spec_decisions.rs`. Every theorem holds for every slice and every number.
How a comment, a path and a line of Scala become these numbers is tested in Rust, not proven here.
-/
open Aeneas Aeneas.Std Result check_domain.pekko_spec_decisions
namespace QntCoverage.PekkoSpecs
open QntCoverage.Spec

/-! ### Steps of a loop -/

theorem next_left (total i next n : Nat) (h : total - i = n + 1) (hnext : next = i + 1) :
    total - next = n := by
  rw [hnext, Nat.sub_add_eq, h, Nat.add_sub_cancel]

theorem before_next (i next j : Nat) (hnext : next = i + 1) (hj : j < next) : j < i ∨ j = i :=
  Nat.lt_succ_iff_lt_or_eq.mp (Nat.lt_of_lt_of_eq hj hnext)

/-! ### Lines -/

/-- Two ranges overlap exactly when they share a line. A reversed range shares none. -/
theorem overlaps_iff (a b : LineRange) :
    LineRange.overlaps a b ⦃ r => (r = true ↔
      ∃ line, InRange a.first.val a.last.val line ∧ InRange b.first.val b.last.val line) ⦄ := by
  have h : LineRange.overlaps a b ⦃ r => (r = true ↔
      (a.first.val ≤ a.last.val ∧ a.first.val ≤ b.last.val) ∧
        b.first.val ≤ a.last.val ∧ b.first.val ≤ b.last.val) ⦄ := by
    unfold LineRange.overlaps
    by_cases h1 : a.first < b.first <;> by_cases h2 : a.last < b.last <;>
      simp only [h1, h2, ↓reduceIte] <;> simp <;> scalar_tac
  refine WP.spec_mono h ?_
  intro r hr
  rw [hr]
  unfold InRange
  constructor
  · rintro ⟨⟨h1, h2⟩, h3, h4⟩
    exact ⟨max a.first.val b.first.val, ⟨Nat.le_max_left _ _, Nat.max_le.mpr ⟨h1, h3⟩⟩,
      Nat.le_max_right _ _, Nat.max_le.mpr ⟨h2, h4⟩⟩
  · rintro ⟨line, ⟨h1, h2⟩, h3, h4⟩
    exact ⟨⟨Nat.le_trans h1 h2, Nat.le_trans h1 h4⟩, Nat.le_trans h3 h2, Nat.le_trans h3 h4⟩

theorem reaches_loop_iff (cited : Slice LineRange) (case' : LineRange) :
    ∀ (n : Nat) (at' : Usize), cited.length - at'.val = n →
      reaches_loop cited case' at' ⦃ r => (r = true ↔ ∃ (i : Nat) (range : LineRange), at'.val ≤ i ∧
        cited.val[i]? = some range ∧ ∃ line, InRange range.first.val range.last.val line ∧
          InRange case'.first.val case'.last.val line) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro at' hn
    rw [reaches_loop]
    have hend : ¬ at' < Slice.len cited := by scalar_tac
    simp only [hend, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
    rintro ⟨i, range, hi, some, _⟩
    have := (List.getElem?_eq_some_iff.mp some).1
    scalar_tac
  | succ k ih =>
    intro at' hn
    rw [reaches_loop]
    have hlt : at' < Slice.len cited := by scalar_tac
    have hin : at'.val < cited.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨range, hrange⟩
    have here : cited.val[at'.val]? = some range := by simp [hrange, hin]
    step with overlaps_iff as ⟨shared, hshared⟩
    cases shared with
    | true =>
      simp only [↓reduceIte, WP.spec_ok, true_iff]
      exact ⟨at'.val, range, Nat.le_refl _, here, hshared.mp rfl⟩
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨at1, hat1⟩
      refine WP.spec_mono (ih at1 (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · rintro ⟨i, other, hi, rest⟩
        exact ⟨i, other, by scalar_tac, rest⟩
      · rintro ⟨i, other, hi, some, line⟩
        refine ⟨i, other, ?_, some, line⟩
        rcases Nat.lt_or_eq_of_le hi with h | h
        · scalar_tac
        · subst h
          rw [here] at some
          cases some
          exact absurd (hshared.mpr line) (by simp)

/-- A case counts as covered exactly when a cited range has one of its lines. -/
theorem reaches_iff (cited : Slice LineRange) (case' : LineRange) :
    reaches cited case' ⦃ r => (r = true ↔ ∃ range ∈ cited.val, ∃ line,
      InRange range.first.val range.last.val line ∧ InRange case'.first.val case'.last.val line) ⦄ := by
  unfold reaches
  refine WP.spec_mono (reaches_loop_iff cited case' _ 0#usize rfl) ?_
  intro r hr
  rw [hr]
  constructor
  · rintro ⟨i, range, _, some, line⟩
    exact ⟨range, List.mem_of_getElem? some, line⟩
  · rintro ⟨range, mem, line⟩
    obtain ⟨i, some⟩ := List.mem_iff_getElem?.mp mem
    exact ⟨i, range, by simp, some, line⟩

/-! ### Paths -/

/-- The facts about the known paths as plain values. -/
def known (fits : Slice Fit) : List Known := fits.val.map fun f => ⟨f.whole, f.shared.val, f.beside⟩

theorem known_some (fits : Slice Fit) (i : Nat) (k : Known) :
    (known fits)[i]? = some k ↔ ∃ f, fits.val[i]? = some f ∧ k = ⟨f.whole, f.shared.val, f.beside⟩ := by
  simp only [known, List.getElem?_map, Option.map_eq_some_iff]
  constructor <;> rintro ⟨f, h, e⟩ <;> exact ⟨f, h, e.symm⟩

theorem in_slice (fits : Slice Fit) (i : Nat) (k : Known) (h : (known fits)[i]? = some k) :
    i < fits.length := by
  have := (List.getElem?_eq_some_iff.mp h).1
  simpa [known] using this

theorem first_whole_loop_spec (fits : Slice Fit) :
    ∀ (n : Nat) (at' : Usize), fits.length - at'.val = n →
      (∀ j, j < at'.val → ¬ Whole (known fits) j) →
      first_whole_loop fits at' ⦃ r =>
        (∃ i : Usize, r = .Known i ∧ Whole (known fits) i.val ∧ ∀ j, j < i.val → ¬ Whole (known fits) j) ∨
        (r = .Unknown ∧ ∀ j, ¬ Whole (known fits) j) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro at' hn before
    rw [first_whole_loop]
    have hend : ¬ at' < Slice.len fits := by scalar_tac
    simp only [hend, ↓reduceIte, WP.spec_ok]
    refine Or.inr ⟨trivial, fun j hj => ?_⟩
    obtain ⟨k, hk, _⟩ := id hj
    have := in_slice fits j k hk
    exact before j (by scalar_tac) hj
  | succ k ih =>
    intro at' hn before
    rw [first_whole_loop]
    have hlt : at' < Slice.len fits := by scalar_tac
    have hin : at'.val < fits.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨f, hf⟩
    have here : (known fits)[at'.val]? = some ⟨f.whole, f.shared.val, f.beside⟩ :=
      (known_some _ _ _).mpr ⟨f, by simp [hf, hin], rfl⟩
    cases hw : f.whole with
    | true =>
      simp only [↓reduceIte, WP.spec_ok]
      exact Or.inl ⟨at', rfl, ⟨_, here, hw⟩, before⟩
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨at1, hat1⟩
      refine ih at1 (next_left _ _ _ _ hn hat1) ?_
      intro j hj
      rcases before_next _ _ j hat1 hj with h | h
      · exact before j h
      · subst h
        rintro ⟨other, hother, whole⟩
        rw [here] at hother
        cases hother
        simp [hw] at whole

/-- A complete path means the first path of the ledger that it names, or none, and is never
ambiguous. -/
theorem complete_path (fits : Slice Fit) :
    pick true fits ⦃ r =>
      (∀ i : Usize, r = .Known i ↔
        Whole (known fits) i.val ∧ ∀ j, j < i.val → ¬ Whole (known fits) j) ∧
      (r = .Unknown ↔ ∀ j, ¬ Whole (known fits) j) ∧ r ≠ .Ambiguous ⦄ := by
  unfold pick first_whole
  simp only [↓reduceIte]
  refine WP.spec_mono (first_whole_loop_spec fits _ 0#usize rfl (by simp)) ?_
  rintro r (⟨i, rfl, whole, least⟩ | ⟨rfl, none⟩)
  · refine ⟨fun j => ⟨?_, ?_⟩, ?_, by simp⟩
    · intro h; cases h; exact ⟨whole, least⟩
    · rintro ⟨whole', least'⟩
      have : i.val = j.val := by
        rcases Nat.lt_trichotomy i.val j.val with h | h | h
        · exact absurd whole (least' _ h)
        · exact h
        · exact absurd whole' (least _ h)
      rw [UScalar.eq_of_val_eq this]
    · simp only [reduceCtorEq, false_iff]
      exact fun none => none _ whole
  · refine ⟨fun j => ?_, by simpa using none, by simp⟩
    simp only [reduceCtorEq, false_iff]
    exact fun h => none _ h.1

theorem most_shared_loop_spec (fits : Slice Fit) :
    ∀ (n : Nat) (most at' : Usize), fits.length - at'.val = n →
      (∀ (j : Nat) (k : Known), j < at'.val → (known fits)[j]? = some k → k.shared ≤ most.val) →
      (most.val = 0 ∨ ∃ (j : Nat) (k : Known), (known fits)[j]? = some k ∧ k.shared = most.val) →
      most_shared_loop fits most at' ⦃ r =>
        (∀ (j : Nat) (k : Known), (known fits)[j]? = some k → k.shared ≤ r.val) ∧
        (r.val = 0 ∨ ∃ (j : Nat) (k : Known), (known fits)[j]? = some k ∧ k.shared = r.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro most at' hn upper found
    rw [most_shared_loop]
    have hend : ¬ at' < Slice.len fits := by scalar_tac
    simp only [hend, ↓reduceIte, WP.spec_ok]
    refine ⟨fun j k hk => upper j k ?_ hk, found⟩
    have := in_slice fits j k hk
    scalar_tac
  | succ n ih =>
    intro most at' hn upper found
    rw [most_shared_loop]
    have hlt : at' < Slice.len fits := by scalar_tac
    have hin : at'.val < fits.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨f, hf⟩
    have here : (known fits)[at'.val]? = some ⟨f.whole, f.shared.val, f.beside⟩ :=
      (known_some _ _ _).mpr ⟨f, by simp [hf, hin], rfl⟩
    have choose : ∃ m : Usize, (if most < f.shared then ok f.shared else ok most) = ok m ∧
        most.val ≤ m.val ∧ f.shared.val ≤ m.val ∧ (m = most ∨ m = f.shared) := by
      by_cases less : most < f.shared
      · exact ⟨f.shared, by simp [less], by scalar_tac, Nat.le_refl _, Or.inr rfl⟩
      · exact ⟨most, by simp [less], Nat.le_refl _, by scalar_tac, Or.inl rfl⟩
    obtain ⟨m, hm, old, new, which⟩ := choose
    simp only [hm]
    step as ⟨at1, hat1⟩
    refine ih m at1 (next_left _ _ _ _ hn hat1) ?_ ?_
    · intro j k hj hk
      rcases before_next _ _ j hat1 hj with h | h
      · exact Nat.le_trans (upper j k h hk) old
      · subst h
        rw [here] at hk
        cases hk
        exact new
    · rcases which with rfl | rfl
      · exact found
      · exact Or.inr ⟨at'.val, _, here, rfl⟩

/-- One of the paths that share `most`, for `beside` only one that is cited beside. -/
def Among (fits : Slice Fit) (most : Usize) (beside : Bool) (i : Nat) : Prop :=
  ∃ k, (known fits)[i]? = some k ∧ k.shared = most.val ∧ (beside = true → k.beside = true)

theorem sole_loop_spec (fits : Slice Fit) (most : Usize) (beside : Bool) :
    ∀ (n : Nat) (found : Option Usize) (at' : Usize), fits.length - at'.val = n →
      (found = none → ∀ j, j < at'.val → ¬ Among fits most beside j) →
      (∀ i, found = some i → i.val < at'.val ∧ Among fits most beside i.val ∧
        ∀ j, j < at'.val → Among fits most beside j → j = i.val) →
      sole_loop fits most beside found at' ⦃ r =>
        (∀ i, r = some i → Only (Among fits most beside) i.val) ∧
        (r = none → ∀ i, ¬ Only (Among fits most beside) i) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro found at' hn no one
    rw [sole_loop]
    have hend : ¬ at' < Slice.len fits := by scalar_tac
    have all : ∀ j, Among fits most beside j → j < at'.val := by
      rintro j ⟨k, hk, _⟩
      have := in_slice fits j k hk
      scalar_tac
    simp only [hend, ↓reduceIte, WP.spec_ok]
    refine ⟨fun i hi => ?_, fun h i hi => no h i (all i hi.1) hi.1⟩
    obtain ⟨_, is, unique⟩ := one i hi
    exact ⟨is, fun j hj => unique j (all j hj) hj⟩
  | succ n ih =>
    intro found at' hn no one
    rw [sole_loop]
    have hlt : at' < Slice.len fits := by scalar_tac
    have hin : at'.val < fits.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨f, hf⟩
    have here : (known fits)[at'.val]? = some ⟨f.whole, f.shared.val, f.beside⟩ :=
      (known_some _ _ _).mpr ⟨f, by simp [hf, hin], rfl⟩
    have skip : ¬ Among fits most beside at'.val →
        (do let at1 ← at' + 1#usize; sole_loop fits most beside found at1) ⦃ r =>
          (∀ i, r = some i → Only (Among fits most beside) i.val) ∧
          (r = none → ∀ i, ¬ Only (Among fits most beside) i) ⦄ := by
      intro not
      step as ⟨at1, hat1⟩
      refine ih found at1 (next_left _ _ _ _ hn hat1) ?_ ?_
      · intro h j hj
        rcases before_next _ _ j hat1 hj with h' | rfl
        · exact no h j h'
        · exact not
      · intro i hi
        obtain ⟨lt, is, unique⟩ := one i hi
        refine ⟨by scalar_tac, is, fun j hj hj' => ?_⟩
        rcases before_next _ _ j hat1 hj with h' | rfl
        · exact unique j h' hj'
        · exact absurd hj' not
    have take : Among fits most beside at'.val →
        (if core.option.Option.is_some found = true then ok none
          else do let at1 ← at' + 1#usize; sole_loop fits most beside (some at') at1) ⦃ r =>
          (∀ i, r = some i → Only (Among fits most beside) i.val) ∧
          (r = none → ∀ i, ¬ Only (Among fits most beside) i) ⦄ := by
      intro is
      cases found with
      | some i =>
        obtain ⟨lt, is', _⟩ := one i rfl
        simp only [core.option.Option.is_some, Option.isSome_some, ↓reduceIte, WP.spec_ok]
        refine ⟨by simp, fun _ j hj => ?_⟩
        have h1 := hj.2 _ is
        have h2 := hj.2 _ is'
        agrind
      | none =>
        simp only [core.option.Option.is_some, Option.isSome_none, Bool.false_eq_true, ↓reduceIte]
        step as ⟨at1, hat1⟩
        refine ih (some at') at1 (next_left _ _ _ _ hn hat1) (by simp) ?_
        intro i hi
        cases hi
        refine ⟨by scalar_tac, is, fun j hj hj' => ?_⟩
        rcases before_next _ _ j hat1 hj with h' | h'
        · exact absurd hj' (no rfl j h')
        · exact h'
    by_cases same : f.shared = most
    · simp only [same, ↓reduceIte]
      cases beside with
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        exact take ⟨_, here, by simp [same], by simp⟩
      | true =>
        cases hb : f.beside with
        | true =>
          simp only [↓reduceIte]
          exact take ⟨_, here, by simp [same], fun _ => hb⟩
        | false =>
          simp only [Bool.false_eq_true, ↓reduceIte]
          refine skip ?_
          rintro ⟨k, hk, _, hk'⟩
          rw [here] at hk
          cases hk
          simp [hb] at hk'
    · simp only [same, ↓reduceIte]
      refine skip ?_
      rintro ⟨k, hk, hk', _⟩
      rw [here] at hk
      cases hk
      exact same (UScalar.eq_of_val_eq hk')

/-- With the largest `most`, `Among` is the rule of the specification. -/
theorem among_iff (fits : Slice Fit) (most : Usize) (positive : 0 < most.val)
    (upper : ∀ (j : Nat) (k : Known), (known fits)[j]? = some k → k.shared ≤ most.val)
    (found : ∃ (j : Nat) (k : Known), (known fits)[j]? = some k ∧ k.shared = most.val) :
    Among fits most false = Closest (known fits) ∧ Among fits most true = ClosestBeside (known fits) := by
  have closest : ∀ i, Closest (known fits) i ↔ ∃ k, (known fits)[i]? = some k ∧ k.shared = most.val := by
    intro i
    constructor
    · rintro ⟨k, hk, _, largest⟩
      obtain ⟨j, other, hj, hmost⟩ := found
      exact ⟨k, hk, Nat.le_antisymm (upper i k hk) (hmost ▸ largest j other hj)⟩
    · rintro ⟨k, hk, hmost⟩
      exact ⟨k, hk, hmost ▸ positive, fun j other hj => hmost ▸ upper j other hj⟩
  constructor <;> funext i <;> apply propext
  · rw [closest]
    simp [Among]
  · unfold ClosestBeside
    rw [closest]
    constructor
    · rintro ⟨k, hk, hmost, hb⟩
      exact ⟨⟨k, hk, hmost⟩, k, hk, hb rfl⟩
    · rintro ⟨⟨k, hk, hmost⟩, k', hk', hb⟩
      rw [hk] at hk'
      cases hk'
      exact ⟨k, hk, hmost, fun _ => hb⟩

theorem means_unique (paths : List Known) (i j : Nat) (hi : Means paths i) (hj : Means paths j) : i = j := by
  rcases hi with ⟨ci, oi⟩ | ⟨ci, oi⟩ <;> rcases hj with ⟨cj, oj⟩ | ⟨cj, oj⟩
  · exact oj i ci
  · exact (oi j cj.1).symm
  · exact oj i ci.1
  · exact oj i ci

/-- A short path means the closest path of the ledger, among equals the one cited beside it. It is
unknown when nothing shares its name, and ambiguous in every other case. -/
theorem short_path (fits : Slice Fit) :
    pick false fits ⦃ r =>
      (∀ i : Usize, r = .Known i ↔ Means (known fits) i.val) ∧
      (r = .Unknown ↔ ∀ i, ¬ Closest (known fits) i) ∧
      (r = .Ambiguous ↔ (∃ i, Closest (known fits) i) ∧ ∀ i, ¬ Means (known fits) i) ⦄ := by
  unfold pick most_shared sole
  simp only [Bool.false_eq_true, ↓reduceIte]
  step with most_shared_loop_spec fits _ 0#usize 0#usize rfl (by simp) (by simp) as ⟨most, upper, found⟩
  by_cases zero : most = 0#usize
  · have none : ∀ i, ¬ Closest (known fits) i := by
      rintro i ⟨k, hk, positive, _⟩
      have := upper i k hk
      simp [zero] at this
      agrind
    have nothing : ∀ i, ¬ Means (known fits) i := by
      rintro i (h | h)
      · exact none i h.1
      · exact none i h.1.1
    simp only [zero, ↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff, true_iff]
    exact ⟨fun i => nothing i.val, none, fun h => h.1.elim none⟩
  · have positive : 0 < most.val := by
      rcases Nat.eq_zero_or_pos most.val with h | h
      · exact absurd (UScalar.eq_of_val_eq (by simpa using h)) zero
      · exact h
    have found := found.resolve_left (Nat.pos_iff_ne_zero.mp positive)
    obtain ⟨eq, eqBeside⟩ := among_iff fits most positive upper found
    have some' : ∃ i, Closest (known fits) i := by
      obtain ⟨j, k, hk, hmost⟩ := found
      exact ⟨j, by rw [← eq]; exact ⟨k, hk, hmost, by simp⟩⟩
    have known' : ∀ i : Usize, Means (known fits) i.val →
        (∀ j : Usize, Resolution.Known i = .Known j ↔ Means (known fits) j.val) ∧
        (Resolution.Known i = .Unknown ↔ ∀ i, ¬ Closest (known fits) i) ∧
        (Resolution.Known i = .Ambiguous ↔
          (∃ i, Closest (known fits) i) ∧ ∀ i, ¬ Means (known fits) i) := by
      intro i hi
      refine ⟨fun j => ⟨fun h => by cases h; exact hi, fun h => ?_⟩, ?_, ?_⟩
      · rw [UScalar.eq_of_val_eq (means_unique _ _ _ hi h)]
      · simp only [reduceCtorEq, false_iff]
        exact fun h => some'.elim h
      · simp only [reduceCtorEq, false_iff]
        exact fun h => h.2 _ hi
    simp only [zero, ↓reduceIte]
    step with sole_loop_spec fits most false _ none 0#usize rfl (by simp) (by simp) as ⟨o, one, no⟩
    rw [eq] at one no
    cases o with
    | some i =>
      simp only [WP.spec_ok]
      exact known' i (Or.inl (one i rfl))
    | none =>
      step with sole_loop_spec fits most true _ none 0#usize rfl (by simp) (by simp) as ⟨o', one', no'⟩
      rw [eqBeside] at one' no'
      cases o' with
      | some i =>
        simp only [WP.spec_ok]
        exact known' i (Or.inr (one' i rfl))
      | none =>
        have nothing : ∀ i, ¬ Means (known fits) i := by
          rintro i (h | h)
          · exact no rfl i h
          · exact no' rfl i h
        simp only [WP.spec_ok, reduceCtorEq, false_iff, true_iff]
        exact ⟨fun i => nothing i.val, fun h => some'.elim h, some', nothing⟩

/-! ### Test cases -/

/-- The braces that line `k` of the block begins with, and what the rest of the line changes. -/
def closesAt (lines : Slice Braces) (opened k : Nat) : Nat :=
  (lines.val[opened + k]?.map (·.closes_first.val)).getD 0

def changeAt (lines : Slice Braces) (opened k : Nat) : Int :=
  (lines.val[opened + k]?.map (·.depth_change.val)).getD 0

theorem usize_small (x : Usize) : x.val < 18446744073709551616 := by
  have small : x.val < 2 ^ System.Platform.numBits := x.bv.isLt
  have wide : 2 ^ System.Platform.numBits ≤ 2 ^ 64 :=
    Nat.pow_le_pow_right (by decide) (by
      rcases System.Platform.numBits_eq with h | h
      · rw [h]; decide
      · exact Nat.le_of_eq h)
  exact Nat.lt_of_lt_of_le small wide

/-- A `usize` fits into `i128` on every platform. -/
theorem usize_fits (x : Usize) : (x.val : Int) ≤ IScalar.max .I128 := by
  have := usize_small x
  rw [IScalar.max_IScalarTy_I128_eq, I128.max_eq]
  agrind

theorem closing_line_loop_spec (lines : Slice Braces) (opened : Nat) :
    ∀ (n k : Nat) (at' : Usize) (depth : I128), lines.length - at'.val = n →
      at'.val = opened + k → at'.val < lines.length →
      depth.val ≤ (k + 1) * 9223372036854775807 →
      (∀ j, j < k → ¬ Closes (closesAt lines opened) (changeAt lines opened) j) →
      (depth.val ≤ 0 → Closes (closesAt lines opened) (changeAt lines opened) k) →
      (0 < depth.val → depth.val = height (closesAt lines opened) (changeAt lines opened) k ∧
        ¬ Closes (closesAt lines opened) (changeAt lines opened) k) →
      closing_line_loop lines at' depth ⦃ r => ∃ k, r.val = opened + k ∧ r.val < lines.length ∧
        (∀ j, j < k → ¬ Closes (closesAt lines opened) (changeAt lines opened) j) ∧
        (Closes (closesAt lines opened) (changeAt lines opened) k ∨ r.val + 1 = lines.length) ⦄ := by
  intro n
  induction n with
  | zero => intro k at' depth hn _ hin; scalar_tac
  | succ n ih =>
    intro k at' depth hn hat hin bound before closed inside
    rw [closing_line_loop]
    by_cases positive : depth > 0#i128
    · have positive' : 0 < depth.val := by scalar_tac
      obtain ⟨hdepth, notHere⟩ := inside positive'
      simp only [positive, ↓reduceIte]
      step as ⟨last, hlast⟩
      by_cases more : at' < last
      · simp only [more, ↓reduceIte]
        step as ⟨at1, hat1⟩
        step as ⟨b, hb⟩
        have hin1 : at1.val < lines.val.length := by scalar_tac
        have here : lines.val[opened + (k + 1)]? = some b := by
          have : opened + (k + 1) = at1.val := by scalar_tac
          rw [this]
          simp [hb, hin1]
        have hcloses : closesAt lines opened (k + 1) = b.closes_first.val := by simp [closesAt, here]
        have hchange : changeAt lines opened (k + 1) = b.depth_change.val := by simp [changeAt, here]
        have earlier : ∀ j, j < k + 1 → ¬ Closes (closesAt lines opened) (changeAt lines opened) j := by
          intro j hj
          rcases Nat.lt_or_eq_of_le (Nat.le_of_lt_succ hj) with h | rfl
          · exact before j h
          · exact notHere
        step with UScalar.hcast_inBounds_spec .I128 b.closes_first (usize_fits _) as ⟨i2, hi2⟩
        step as ⟨depth1, hdepth1⟩
        by_cases still : depth1 > 0#i128
        · simp only [still, ↓reduceIte]
          step with IScalar.cast_inBounds_spec .I128 b.depth_change (by scalar_tac) as ⟨i3, hi3⟩
          have small := usize_small at1
          have up : depth1.val + i3.val ≤ I128.max := by rw [I128.max_eq, hdepth1, hi2, hi3]; scalar_tac
          have down : I128.min ≤ depth1.val + i3.val := by rw [I128.min_eq, hi3]; scalar_tac
          step as ⟨depth2, hdepth2⟩
          have hheight : depth2.val = height (closesAt lines opened) (changeAt lines opened) (k + 1) := by
            simp only [height, hcloses, hchange, ← hdepth]
            scalar_tac
          refine ih (k + 1) at1 depth2 (by scalar_tac) (by scalar_tac) (by scalar_tac) (by scalar_tac) earlier ?_ ?_
          · intro h
            exact Or.inr (hheight ▸ h)
          · intro h
            refine ⟨hheight, ?_⟩
            rintro (h' | h')
            · rw [← hdepth, hcloses] at h'
              scalar_tac
            · rw [← hheight] at h'
              scalar_tac
        · simp only [still, ↓reduceIte]
          refine ih (k + 1) at1 depth1 (by scalar_tac) (by scalar_tac) (by scalar_tac) (by scalar_tac) earlier ?_ ?_
          · intro _
            refine Or.inl ?_
            rw [← hdepth, hcloses]
            scalar_tac
          · intro h
            scalar_tac
      · simp only [more, ↓reduceIte, WP.spec_ok]
        exact ⟨k, hat, hin, before, Or.inr (by scalar_tac)⟩
    · simp only [positive, ↓reduceIte, WP.spec_ok]
      exact ⟨k, hat, hin, before, Or.inl (closed (by scalar_tac))⟩

/-- A block ends on the first line that closes it, or on the last line of the file when none does,
for every count of braces. -/
theorem closing_line_first (lines : Slice Braces) (opened : Usize) (inside : opened.val < lines.length) :
    closing_line lines opened ⦃ r => ∃ k, r.val = opened.val + k ∧ r.val < lines.length ∧
      (∀ j, j < k → ¬ Closes (closesAt lines opened.val) (changeAt lines opened.val) j) ∧
      (Closes (closesAt lines opened.val) (changeAt lines opened.val) k ∨ r.val + 1 = lines.length) ⦄ := by
  unfold closing_line
  have hin : opened.val < lines.val.length := by scalar_tac
  have notEnd : ¬ opened ≥ Slice.len lines := by scalar_tac
  simp only [notEnd, ↓reduceIte]
  step as ⟨b, hb⟩
  have here : lines.val[opened.val + 0]? = some b := by simp [hb, hin]
  have hchange : changeAt lines opened.val 0 = b.depth_change.val := by simp only [changeAt, here]; rfl
  step with IScalar.cast_inBounds_spec .I128 b.depth_change (by scalar_tac) as ⟨depth, hdepth⟩
  refine closing_line_loop_spec lines opened.val _ 0 opened depth rfl rfl inside (by scalar_tac) (by simp) ?_ ?_
  · intro h
    simp only [Closes, height, hchange]
    scalar_tac
  · intro h
    simp only [Closes, height, hchange]
    exact ⟨by scalar_tac, by scalar_tac⟩

/-- A line behind the end of the file is its own end. -/
theorem closing_line_outside (lines : Slice Braces) (opened : Usize) (outside : lines.length ≤ opened.val) :
    closing_line lines opened = ok opened := by
  unfold closing_line
  have : opened ≥ Slice.len lines := by scalar_tac
  simp [this]

end QntCoverage.PekkoSpecs

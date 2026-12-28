/- Proofs about the parser of application versions (#884).

They state for every text what `onlyVersionsAreAccepted` of `app_version_contract.qnt` and its table `PARTS`
state for the texts of the model. The names of `Spec` cite the lines of Apache Pekko v2.0.0.

Outline: a scan for a character stops after `takeWhile`, `cut` then gives `takeWhile` and what follows the
character, and `segments` of the text without its last dots is `splitOn`. -/
import ClusterDomain.Funs
import ClusterDomain.Spec

namespace ClusterDomain.ParserProofs

open Aeneas Aeneas.Std Result fraktor_cluster_kernel_domain ClusterDomain.Spec
open app_version.version_parser app_version.version_parts app_version.app_version_error

/-! ### Lists -/

private theorem take_scan (p : U16 → Bool) (l : List U16) :
    l.take (l.takeWhile p).length = l.takeWhile p := by
  induction l with
  | nil => rfl
  | cons u l ih => by_cases h : p u <;> simp [h, ih]

private theorem drop_scan (p : U16 → Bool) (l : List U16) :
    l.drop ((l.takeWhile p).length + 1) = (l.dropWhile p).tail := by
  induction l with
  | nil => rfl
  | cons u l ih => by_cases h : p u <;> simp [h, ih]

private theorem scan_stops_iff (p : U16 → Bool) (l : List U16) :
    (l.takeWhile p).length < l.length ↔ ∃ u ∈ l, p u = false := by
  induction l with
  | nil => simp
  | cons u l ih => by_cases h : p u <;> simp [h, ih]

private theorem scan_two (a b : U16) (l : List U16) :
    min (l.takeWhile (· != a)).length (l.takeWhile (· != b)).length =
      (l.takeWhile fun u => u != a && u != b).length := by
  induction l with
  | nil => rfl
  | cons u l ih =>
    by_cases h : u = a <;> by_cases h' : u = b <;> simp [h, h', ← ih, Nat.succ_min_succ]

private theorem split_at_first (u : U16) (l : List U16) (h : u ∈ l) :
    l = l.takeWhile (· != u) ++ u :: (l.dropWhile (· != u)).tail := by
  induction l with
  | nil => simp at h
  | cons v l ih =>
    by_cases e : v = u
    · simp [e]
    · have : u ∈ l := by simpa [Ne.symm e] using h
      simpa [e] using ih this

private theorem not_in_scan (u : U16) (l : List U16) : u ∉ l.takeWhile (· != u) := by
  intro h
  have := List.mem_takeWhile_imp h
  simp at this

private theorem splitOn_last (d x : U16) (h : x ≠ d) (l : List U16) :
    ∃ parts part, (l ++ [x]).splitOn d = parts ++ [part ++ [x]] := by
  induction l with
  | nil => exact ⟨[], [], by simp [List.splitOn_eq_singleton, Ne.symm h]⟩
  | cons a l ih =>
    obtain ⟨parts, part, e⟩ := ih
    rw [List.cons_append, List.splitOn_cons_eq_ite_modifyHead, e]
    split_ifs
    · exact ⟨[] :: parts, part, rfl⟩
    · cases parts with
      | nil => exact ⟨[], a :: part, rfl⟩
      | cons first parts => exact ⟨(a :: first) :: parts, part, rfl⟩

private theorem drop_empty_parts (l : List U16) :
    (l.splitOn dot).rdropWhile (· = []) =
      if l.rdropWhile (· == dot) = [] then [] else (l.rdropWhile (· == dot)).splitOn dot := by
  induction l using List.reverseRecOn with
  | nil => simp [List.splitOn_nil, List.rdropWhile]
  | append_singleton l x ih =>
    by_cases h : x = dot
    · subst h
      rw [List.splitOn_append_cons_self, List.splitOn_nil,
        List.rdropWhile_concat_pos _ _ _ (by simp), List.rdropWhile_concat_pos _ _ _ (by simp), ih]
    · obtain ⟨parts, part, e⟩ := splitOn_last dot x h l
      rw [List.rdropWhile_concat_neg _ _ _ (by simp [h]), e,
        List.rdropWhile_concat_neg _ _ _ (by simp), ← e]
      simp

/- The parts of a text are the parts of the text without its last dots. -/
private theorem segments_eq (l : List U16) (some_text : l ≠ []) :
    segments l =
      if l.rdropWhile (· == dot) = [] then [] else (l.rdropWhile (· == dot)).splitOn dot := by
  unfold segments
  split_ifs with h h' h'
  · rw [drop_empty_parts, ite_eq_left h']
  · rw [drop_empty_parts, ite_eq_right h']
  · rw [List.rdropWhile_eq_nil_iff] at h'
    obtain ⟨u, hu⟩ := List.exists_mem_of_ne_nil l some_text
    have : u = dot := by simpa using h' u hu
    exact absurd (this ▸ hu) h
  · have whole : l.rdropWhile (· == dot) = l := by
      rw [List.rdropWhile_eq_self_iff]
      intro hl e
      have e : l.getLast hl = dot := by simpa using e
      exact h (e ▸ List.getLast_mem hl)
    rw [whole, List.splitOn_eq_singleton h]

/-! ### Scans of a text -/

private theorem index_of_loop_spec (text : Slice U16) (unit : U16) (index : Usize) :
    index_of_loop text unit index
      ⦃ r => r.val = index.val + ((text.val.drop index.val).takeWhile (· != unit)).length ⦄ := by
  unfold index_of_loop
  by_cases hi : index.val < text.val.length
  · have ci : index < Slice.len text := by scalar_tac
    simp only [ci, ite_true]
    rw [List.drop_eq_getElem_cons hi]
    apply WP.spec_bind (Slice.index_usize_spec text index hi)
    intro u hu
    rw [← hu]
    by_cases e : u = unit
    · simp [e]
    · simp only [e, ite_false]
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro next hnext
      have hn : next.val = index.val + 1 := by scalar_tac
      refine WP.spec_mono (index_of_loop_spec text unit next) ?_
      intro r hr
      rw [hr, hn]
      simp [e, Nat.add_assoc, Nat.add_comm 1]
  · have ci : ¬ index < Slice.len text := by scalar_tac
    simp [ci, List.drop_eq_nil_of_le (not_lt.mp hi)]
termination_by text.val.length - index.val
decreasing_by scalar_tac

private theorem index_of_spec (text : Slice U16) (unit : U16) :
    index_of text unit ⦃ r => r.val = (text.val.takeWhile (· != unit)).length ⦄ := by
  simpa [index_of] using index_of_loop_spec text unit 0#usize

private theorem cut_spec (text : Slice U16) (index : Usize) (p : U16 → Bool)
    (h : index.val = (text.val.takeWhile p).length) :
    cut text index ⦃ r =>
      (r = none ∧ ∀ u ∈ text.val, p u = true) ∨
      ∃ before after, r = some (before, after) ∧ (∃ u ∈ text.val, p u = false) ∧
        before.val = text.val.takeWhile p ∧ after.val = (text.val.dropWhile p).tail ⦄ := by
  unfold cut
  have stops := scan_stops_iff p text.val
  rw [← h] at stops
  by_cases hi : index.val < text.val.length
  · have ci : index < Slice.len text := by scalar_tac
    simp only [ci, ite_true]
    apply WP.spec_bind (core.slice.Slice.split_at.spec text index (Nat.le_of_lt hi))
    rintro ⟨before, others⟩ ⟨h1, h2, h3, h4⟩
    apply WP.spec_bind (core.slice.Slice.split_at.spec others 1#usize (by rw [h2]; exact Nat.sub_pos_of_lt hi))
    rintro ⟨one, after⟩ ⟨h5, h6, h7, h8⟩
    refine (WP.spec_ok _).mpr (.inr ⟨before, after, rfl, stops.mp hi, ?_, ?_⟩)
    · rw [h3, h, take_scan]
    · rw [h8, h4, List.drop_drop, ← drop_scan, h]
      rfl
  · have ci : ¬ index < Slice.len text := by scalar_tac
    simp only [ci, ite_false, WP.spec_ok]
    refine .inl ⟨trivial, ?_⟩
    intro u hu
    by_contra e
    exact hi (stops.mpr ⟨u, hu, by simpa using e⟩)

private theorem length_loop_spec (text : Slice U16) (length : Usize)
    (h : length.val ≤ text.val.length) :
    length_without_last_dots_loop text length ⦃ r => r.val ≤ length.val ∧
      text.val.take r.val = (text.val.take length.val).rdropWhile (· == dot) ⦄ := by
  unfold length_without_last_dots_loop
  by_cases hi : length > 0#usize
  · simp only [hi, ite_true]
    apply WP.spec_bind (Usize.sub_spec (by scalar_tac))
    intro i hi'
    have hl : length.val = i.val + 1 := by scalar_tac
    clear hi'
    have shorter : i.val < length.val := by rw [hl]; exact Nat.lt_succ_self _
    have bound : i.val < text.val.length := by scalar_tac
    apply WP.spec_bind (Slice.index_usize_spec text i bound)
    intro u hu
    have grown : text.val.take length.val = text.val.take i.val ++ [u] := by
      rw [hl, List.take_succ_eq_append_getElem bound, hu]
    have hdot : DOT = dot := by simp [DOT, dot]
    rw [grown, hdot]
    by_cases e : u = dot
    · simp only [e, bne_self_eq_false, Bool.false_eq_true, ite_false]
      refine WP.spec_mono (length_loop_spec text i (by scalar_tac)) ?_
      rintro r ⟨h1, h2⟩
      exact ⟨by scalar_tac, by rw [h2, List.rdropWhile_concat_pos _ _ _ (by simp)]⟩
    · have : (u != dot) = true := by simpa using e
      simp only [this, ite_true, WP.spec_ok]
      exact ⟨le_refl _, by rw [grown, List.rdropWhile_concat_neg _ _ _ (by simp [e])]⟩
  · have : length.val = 0 := by scalar_tac
    simp [hi, this, List.rdropWhile]
termination_by length.val
decreasing_by exact shorter

/-! ### Numbers -/

private theorem decimal_digit_loop_spec (unit : U16) (index : Usize) (h : index.val ≤ 37) :
    decimal_digit_loop unit index ⦃ r => r.map (·.val) =
      (((ZEROS.val.map (·.val)).drop index.val).find? fun base =>
        decide (base ≤ unit.val ∧ unit.val < base + 10)).map (unit.val - ·) ⦄ := by
  unfold decimal_digit_loop
  have size : ZEROS.val.length = 37 := ZEROS.property
  have sliced : (Slice.len (Array.to_slice ZEROS)).val = 37 := by simp
  simp only [lift, bind_ok]
  by_cases hi : index.val < 37
  · have ci : index < Slice.len (Array.to_slice ZEROS) := by scalar_tac
    simp only [ci, ite_true]
    apply WP.spec_bind (Array.index_usize_spec ZEROS index (by scalar_tac))
    intro base hz
    have next : (ZEROS.val.map (·.val)).drop index.val =
        base.val :: (ZEROS.val.map (·.val)).drop (index.val + 1) := by
      rw [List.drop_eq_getElem_cons (by simpa [size] using hi), List.getElem_map, hz]
    have later : ¬ (base.val ≤ unit.val ∧ unit.val < base.val + 10) →
        (do let index1 ← index + 1#usize
            decimal_digit_loop unit index1) ⦃ r => r.map (·.val) =
          (((ZEROS.val.map (·.val)).drop index.val).find? fun base =>
            decide (base ≤ unit.val ∧ unit.val < base + 10)).map (unit.val - ·) ⦄ := by
      intro other
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro index1 h1
      have h1 : index1.val = index.val + 1 := by scalar_tac
      refine WP.spec_mono (decimal_digit_loop_spec unit index1 (by scalar_tac)) ?_
      intro r hr
      rw [hr, next, h1, List.find?_cons_of_neg (by simpa using other)]
    by_cases low : base ≤ unit
    · simp only [low, ite_true]
      apply WP.spec_bind (U16.sub_spec (by scalar_tac))
      intro d hd
      by_cases small : d < 10#u16
      · simp only [small, ite_true, WP.spec_ok]
        rw [next, List.find?_cons_of_pos (by simp; scalar_tac)]
        simp
        scalar_tac
      · simp only [small, ite_false]
        exact later (by scalar_tac)
    · simp only [low, ite_false]
      exact later (by scalar_tac)
  · have ci : ¬ index < Slice.len (Array.to_slice ZEROS) := by scalar_tac
    simp only [ci, ite_false, WP.spec_ok]
    rw [List.drop_eq_nil_of_le (by simp [size]; scalar_tac)]
    rfl
termination_by 37 - index.val
decreasing_by scalar_tac

/- A character is a digit exactly in one of the runs of `Nd` that Java knows, for all 65536 code units. -/
theorem decimal_digit_refines (unit : U16) :
    decimal_digit unit ⦃ r => r.map (·.val) = digit unit ⦄ := by
  have table : ZEROS.val.map (·.val) = digitZeros := by simp [ZEROS, digitZeros]
  have all := decimal_digit_loop_spec unit 0#usize (by scalar_tac)
  rw [table] at all
  simpa [decimal_digit, digit] using all

/- A digit is below ten. -/
theorem digit_below_ten (unit : U16) (n : Nat) (h : digit unit = some n) : n < 10 := by
  simp only [digit, Option.map_eq_some_iff] at h
  obtain ⟨base, found, rfl⟩ := h
  have := List.find?_some found
  simp only [decide_eq_true_eq] at this
  exact Nat.sub_lt_left_of_lt_add this.1 this.2

/- No two runs overlap, so a character stands for one digit, whatever the order of the table. -/
theorem digit_runs_are_apart :
    digitZeros.Pairwise fun a b => a + 10 ≤ b := by
  decide

/- Of the ASCII characters exactly `0` to `9` are digits. -/
theorem ascii_digits (unit : U16) (ascii : unit.val < 128) :
    digit unit = if 48 ≤ unit.val ∧ unit.val < 58 then some (unit.val - 48) else none := by
  have table : ∀ n < 128,
      (digitZeros.find? fun base => decide (base ≤ n ∧ n < base + 10)).map (n - ·) =
        if 48 ≤ n ∧ n < 58 then some (n - 48) else none := by decide
  exact table unit.val ascii

/- Half of a surrogate pair is no digit, so a digit outside the Basic Multilingual Plane is none. -/
theorem surrogates_are_no_digits (unit : U16) (low : 0xD800 ≤ unit.val) (high : unit.val < 0xE000) :
    digit unit = none := by
  have apart : ∀ base ∈ digitZeros, base + 10 ≤ 0xD800 ∨ 0xE000 ≤ base := by decide
  simp only [digit, Option.map_eq_none_iff, List.find?_eq_none, decide_eq_true_eq]
  intro base member inside
  rcases apart base member with h | h
  · exact absurd (lt_of_lt_of_le inside.2 h) (not_lt.mpr low)
  · exact absurd (lt_of_lt_of_le high h) (not_lt.mpr inside.1)

/-- `r` is the number that `expected` names, or the refusal of a number. -/
private def Reads {ty : IScalarTy} (r : core.result.Result (IScalar ty) AppVersionError)
    (expected : Option Int) : Prop :=
  (∃ n, r = .Ok n ∧ expected = some n.val) ∨ (r = .Err .InvalidNumber ∧ expected = none)

/-- The number that digits after `start` make, up to `limit`. -/
private def bounded (start : Nat) (limit : Int) (text : List U16) : Option Int :=
  match text.mapM digit with
  | none => none
  | some values =>
    let number := values.foldl (fun number next => 10 * number + next) start
    if (number : Int) ≤ limit then some number else none

private theorem digits_grow (values : List Nat) (start : Nat) :
    start ≤ values.foldl (fun number next => 10 * number + next) start := by
  induction values generalizing start with
  | nil => exact le_refl _
  | cons v values ih =>
    refine le_trans ?_ (ih (10 * start + v))
    exact le_trans (Nat.le_mul_of_pos_left start (by decide)) (Nat.le_add_right _ _)

private theorem bounded_cons_none (start : Nat) (limit : Int) (u : U16) (l : List U16)
    (h : digit u = none) : bounded start limit (u :: l) = none := by
  simp [bounded, List.mapM_cons, h]

private theorem bounded_cons_some (start d : Nat) (limit : Int) (u : U16) (l : List U16)
    (h : digit u = some d) :
    bounded start limit (u :: l) = bounded (10 * start + d) limit l := by
  simp only [bounded, List.mapM_cons, h]
  cases l.mapM digit with
  | none => rfl
  | some values => simp; rfl

private theorem bounded_high (start : Nat) (limit : Int) (l : List U16) (h : limit < start) :
    bounded start limit l = none := by
  unfold bounded
  cases l.mapM digit with
  | none => rfl
  | some values =>
    have := digits_grow values start
    simp only [ite_eq_right_iff, reduceCtorEq, imp_false, not_le]
    exact lt_of_lt_of_le h (by exact_mod_cast this)

private theorem magnitude_loop_spec (text : Slice U16) (limit number : I64) (index : Usize) (start : Nat) (hs : number.val = start)
    (hn : number.val ≤ limit.val) (hl : limit.val ≤ 2147483648) :
    parse_magnitude_loop text limit number index
      ⦃ r => Reads r (bounded start limit.val (text.val.drop index.val)) ⦄ := by
  unfold parse_magnitude_loop
  by_cases hi : index.val < text.val.length
  · have ci : index < Slice.len text := by scalar_tac
    simp only [ci, ite_true]
    rw [List.drop_eq_getElem_cons hi]
    apply WP.spec_bind (Slice.index_usize_spec text index hi)
    intro u hu
    rw [← hu]
    apply WP.spec_bind (decimal_digit_refines u)
    intro o ho
    cases o with
    | none =>
      simp only [WP.spec_ok]
      exact .inr ⟨rfl, bounded_cons_none _ _ _ _ (by simpa using ho.symm)⟩
    | some d =>
      have ho : digit u = some d.val := by simpa using ho.symm
      have small := digit_below_ten u d.val ho
      rw [bounded_cons_some _ _ _ _ _ ho]
      apply WP.spec_bind (I64.mul_spec (by scalar_tac) (by scalar_tac))
      intro i2 h2
      apply WP.spec_bind (UScalar.hcast_inBounds_spec .I64 d (by scalar_tac))
      intro i3 h3
      have h2 : i2.val = number.val * 10 := by simpa using h2
      apply WP.spec_bind (I64.add_spec (by scalar_tac) (by scalar_tac))
      intro number1 h4
      have h5 : number1.val = ((10 * start + d.val : Nat) : Int) := by
        push_cast
        scalar_tac
      by_cases big : number1 > limit
      · simp only [big, ite_true, WP.spec_ok]
        exact .inr ⟨rfl, bounded_high _ _ _ (by rw [← h5]; exact big)⟩
      · simp only [big, ite_false]
        apply WP.spec_bind (Usize.add_spec (by scalar_tac))
        intro next hnext
        have hx : next.val = index.val + 1 := by scalar_tac
        have rest := magnitude_loop_spec text limit number1 next _ h5
          (by scalar_tac) hl
        rw [hx] at rest
        exact rest
  · have ci : ¬ index < Slice.len text := by scalar_tac
    simp only [ci, ite_false, WP.spec_ok]
    rw [List.drop_eq_nil_of_le (not_lt.mp hi)]
    refine .inl ⟨number, rfl, ?_⟩
    simp [bounded, ← hs, hn]
termination_by text.val.length - index.val
decreasing_by scalar_tac

private theorem lowest (n : Nat) :
    (if -2 ^ 31 ≤ -1 * (n : Int) ∧ -1 * (n : Int) < 2 ^ 31 then some (-1 * (n : Int)) else none) =
      (if (n : Int) ≤ 2147483648 then some (n : Int) else none).map (- ·) := by
  have low := Int.natCast_nonneg n
  split_ifs with a b b
  · simp
  · exact absurd (by linarith [a.1]) b
  · exact absurd ⟨by linarith, by linarith⟩ a
  · rfl

private theorem highest (n : Nat) :
    (if -2 ^ 31 ≤ 1 * (n : Int) ∧ 1 * (n : Int) < 2 ^ 31 then some (1 * (n : Int)) else none) =
      if (n : Int) ≤ 2147483647 then some (n : Int) else none := by
  have low := Int.natCast_nonneg n
  split_ifs with a b b
  · simp
  · exact absurd (by linarith [a.2]) b
  · exact absurd ⟨by linarith, by linarith⟩ a
  · rfl

private theorem signed_negative (l : List U16) (h : l ≠ []) :
    signedNumber (-1) l = (bounded 0 2147483648 l).map (- ·) := by
  unfold signedNumber bounded decimal
  rw [ite_eq_right h]
  cases l.mapM digit with
  | none => rfl
  | some values => exact lowest _

private theorem signed_positive (l : List U16) (h : l ≠ []) :
    signedNumber 1 l = bounded 0 2147483647 l := by
  unfold signedNumber bounded decimal
  rw [ite_eq_right h]
  cases l.mapM digit with
  | none => rfl
  | some values => exact highest _

private theorem bounded_range (l : List U16) (limit : Int) (n : Int)
    (h : bounded 0 limit l = some n) : 0 ≤ n ∧ n ≤ limit := by
  unfold bounded at h
  cases hv : l.mapM digit with
  | none => simp [hv] at h
  | some values =>
    simp only [hv, Option.ite_none_right_eq_some, Option.some.injEq] at h
    obtain ⟨h1, rfl⟩ := h
    exact ⟨Int.natCast_nonneg _, h1⟩

private theorem parse_digits_spec (text : Slice U16) (negative : Bool) :
    parse_digits text negative ⦃ r => Reads r (signedNumber (if negative then -1 else 1) text.val) ⦄ := by
  unfold parse_digits
  by_cases empty : text.val = []
  · simp [Slice.length, empty, signedNumber, Reads]
  · have full : ¬ text.val.length = 0 := by simpa using empty
    simp only [core.slice.Slice.is_empty, Slice.length, full, decide_false, bind_ok,
      Bool.false_eq_true, ite_false]
    cases negative with
    | true =>
      simp only [ite_true, bind_ok]
      rw [signed_negative _ empty]
      have all := magnitude_loop_spec text 2147483648#i64 0#i64 0#usize 0 (by simp)
        (by simp) (by simp)
      apply WP.spec_bind all
      intro r hr
      have hr : Reads r (bounded 0 2147483648 text.val) := by simpa using hr
      rcases hr with ⟨n, rfl, hn⟩ | ⟨rfl, hn⟩
      · have range := bounded_range _ _ _ hn
        simp only
        apply WP.spec_bind (HNeg.hNeg.step n (by scalar_tac))
        intro m hm
        apply WP.spec_bind (IScalar.cast_inBounds_spec .I32 m (by scalar_tac))
        intro i hi
        simp only [WP.spec_ok]
        exact .inl ⟨i, rfl, by rw [hn, hi, hm]; rfl⟩
      · simp only [WP.spec_ok]
        exact .inr ⟨rfl, by rw [hn]; rfl⟩
    | false =>
      simp only [Bool.false_eq_true, ite_false, bind_ok]
      rw [signed_positive _ empty]
      have all := magnitude_loop_spec text 2147483647#i64 0#i64 0#usize 0 (by simp)
        (by simp) (by simp)
      apply WP.spec_bind all
      intro r hr
      have hr : Reads r (bounded 0 2147483647 text.val) := by simpa using hr
      rcases hr with ⟨n, rfl, hn⟩ | ⟨rfl, hn⟩
      · have range := bounded_range _ _ _ hn
        simp only
        apply WP.spec_bind (IScalar.cast_inBounds_spec .I32 n (by scalar_tac))
        intro i hi
        simp only [WP.spec_ok]
        exact .inl ⟨i, rfl, by rw [hn, hi]⟩
      · simp only [WP.spec_ok]
        exact .inr ⟨rfl, hn⟩

private theorem parse_int_spec (text : Slice U16) :
    parse_int text ⦃ r => Reads r (toInt text.val) ⦄ := by
  unfold parse_int
  unfold toInt
  cases h : text.val with
  | nil => simp [Slice.length, h, signedNumber, Reads]
  | cons u l =>
    have long : 0 < text.val.length := by simp [h]
    have full : ¬ text.val.length = 0 := by simp [h]
    simp only [core.slice.Slice.is_empty, Slice.length, full, decide_false, bind_ok,
      Bool.false_eq_true, ite_false]
    apply WP.spec_bind (Slice.index_usize_spec text 0#usize long)
    intro i hi
    have hi : i = u := by simpa [h] using hi
    subst hi
    have hm : MINUS = minus := by simp [MINUS, minus]
    have hp : PLUS = plus := by simp [PLUS, plus]
    have after : ∀ negative : Bool,
        (do let (_, s) ← core.slice.Slice.split_at text 1#usize
            parse_digits s negative) ⦃ r => Reads r (signedNumber (if negative then -1 else 1) l) ⦄ := by
      intro negative
      apply WP.spec_bind (core.slice.Slice.split_at.spec text 1#usize (by scalar_tac))
      rintro ⟨one, s⟩ ⟨_, _, _, hs⟩
      have hs : s.val = l := by simpa [h] using hs
      rw [← hs]
      exact parse_digits_spec s negative
    rw [hm, hp]
    simp only [List.head?_cons, Option.some.injEq, List.tail_cons]
    by_cases e : i = minus
    · simp only [e, ite_true]
      simpa using after true
    · simp only [e, ite_false]
      by_cases e' : i = plus
      · simp only [e', ite_true]
        simpa using after false
      · simp only [e', ite_false]
        rw [← h]
        simpa using parse_digits_spec text false

private theorem starts_with_digit_spec (text : Slice U16) :
    starts_with_digit text ⦃ r => r = startsWithDigit text.val ⦄ := by
  unfold starts_with_digit
  cases h : text.val with
  | nil => simp [Slice.length, h, startsWithDigit]
  | cons u l =>
    have long : 0 < text.val.length := by simp [h]
    have full : ¬ text.val.length = 0 := by simp [h]
    simp only [core.slice.Slice.is_empty, Slice.length, full, decide_false, bind_ok,
      Bool.false_eq_true, ite_false]
    apply WP.spec_bind (Slice.index_usize_spec text 0#usize long)
    intro i hi
    have hi : i = u := by simpa [h] using hi
    subst hi
    apply WP.spec_bind (decimal_digit_refines i)
    intro o ho
    simp only [WP.spec_ok, startsWithDigit, List.head?_cons, Option.any_some, ← ho]
    cases o <;> rfl

/-! ### Parts -/

private theorem parse_commits_spec (text : Slice U16) :
    parse_commits text ⦃ r => (r.1.val, r.2.val) = dynverPart text.val ⦄ := by
  unfold parse_commits dynverPart
  apply WP.spec_bind (starts_with_digit_spec text)
  intro b hb
  rw [← hb]
  cases b with
  | false => simp
  | true =>
    have hm : MINUS = minus := by simp [MINUS, minus]
    simp only [ite_true, true_and, hm]
    apply WP.spec_bind (index_of_spec text minus)
    intro i hi
    apply WP.spec_bind (cut_spec text i _ hi)
    intro o ho
    rcases ho with ⟨rfl, all⟩ | ⟨before, after, rfl, ⟨u, hu, eu⟩, h1, h2⟩
    · have : minus ∉ text.val := fun h => by simpa using all minus h
      simp [this]
    · have eu : u = minus := by simpa using eu
      have found : minus ∈ text.val := eu ▸ hu
      simp only [found, ite_true]
      apply WP.spec_bind (parse_int_spec before)
      intro r hr
      rw [h1] at hr
      rcases hr with ⟨n, rfl, hn⟩ | ⟨rfl, hn⟩ <;> simp [hn, h2]

private theorem parse_last_spec (text : Slice U16) (some_text : text.val ≠ []) :
    parse_last text ⦃ r =>
      (∃ n commits rest, r = .Ok (n, commits, rest) ∧
        lastParts text.val = some (n.val, commits.val, rest.val)) ∨
      (r = .Err .InvalidNumber ∧ lastParts text.val = none) ⦄ := by
  unfold parse_last
  have hm : MINUS = minus := by simp [MINUS, minus]
  have hp : PLUS = plus := by simp [PLUS, plus]
  rw [hm, hp]
  apply WP.spec_bind (index_of_spec text minus)
  intro i hi
  apply WP.spec_bind (index_of_spec text plus)
  intro j hj
  have both : (if i < j then i else j).val =
      (text.val.takeWhile fun u => u != minus && u != plus).length := by
    rw [← scan_two, ← hi, ← hj]
    split_ifs <;> scalar_tac
  have one : (if i < j then ok i else ok j) = (ok (if i < j then i else j) : Result Usize) := by
    split_ifs <;> rfl
  rw [one, bind_ok]
  simp only [lastParts, lastPart, some_text, ite_false]
  apply WP.spec_bind (cut_spec text _ _ both)
  intro o ho
  rcases ho with ⟨rfl, all⟩ | ⟨before, after, rfl, _, h1, h2⟩
  · rw [List.takeWhile_eq_self_iff.mpr all, List.dropWhile_eq_nil_iff.mpr all]
    simp only
    apply WP.spec_bind (parse_int_spec text)
    intro r hr
    rcases hr with ⟨n, rfl, hn⟩ | ⟨rfl, hn⟩
    · have nothing : ((Std.Array.empty U16).to_slice).val = [] := rfl
      simp only [lift, bind_ok, WP.spec_ok]
      exact .inl ⟨n, 0#i32, _, rfl, by simp [hn, nothing, dynverPart, startsWithDigit]⟩
    · simp [hn]
  · simp only
    apply WP.spec_bind (parse_int_spec before)
    intro r hr
    rw [h1] at hr
    rcases hr with ⟨n, rfl, hn⟩ | ⟨rfl, hn⟩
    · simp only
      apply WP.spec_bind (parse_commits_spec after)
      rintro ⟨commits, rest⟩ hc
      rw [h2] at hc
      exact (WP.spec_ok _).mpr (.inl ⟨n, commits, rest, rfl, by simp [hn, ← hc]⟩)
    · simp [hn]

/-- The answer of the parser with its numbers read as integers. -/
def read (r : core.result.Result VersionParts AppVersionError) :
    core.result.Result Meaning AppVersionError :=
  match r with
  | .Ok parts => .Ok (meaning parts)
  | .Err error => .Err error

private theorem to_vec_spec (text : Slice U16) :
    alloc.slice.Slice.to_vec core.clone.CloneU16 text ⦃ v => v.val = text.val ⦄ := by
  refine WP.spec_mono (alloc.slice.Slice.to_vec_spec core.clone.CloneU16 text (by simp)) ?_
  intro v hv
  rw [hv]
  rfl

private theorem parse_only_spec (text : Slice U16) :
    parse_only text ⦃ r => meaning r = onlyPart text.val ⦄ := by
  unfold parse_only onlyPart
  apply WP.spec_bind (starts_with_digit_spec text)
  intro b hb
  rw [← hb]
  have whole : (do
      let v ← alloc.slice.Slice.to_vec core.clone.CloneU16 text
      ok ({ first := 0#i32, second := 0#i32, third := 0#i32, fourth := 0#i32, rest := v } :
        VersionParts))
      ⦃ r => meaning r = ⟨0, 0, 0, 0, text.val⟩ ⦄ := by
    apply WP.spec_bind (to_vec_spec text)
    intro v hv
    simp [meaning, hv]
  cases b with
  | false => simpa using whole
  | true =>
    simp only [ite_true]
    apply WP.spec_bind (parse_int_spec text)
    intro r hr
    rcases hr with ⟨n, rfl, hn⟩ | ⟨rfl, hn⟩
    · simp [hn, meaning]
    · simpa [hn] using whole

private theorem parse_two_spec (first last : Slice U16) (some_text : last.val ≠ []) :
    parse_two first last ⦃ r => read r =
      match toInt first.val, lastParts last.val with
      | some first, some (second, third, rest) => .Ok ⟨first, second, third, 0, rest⟩
      | _, _ => .Err .InvalidNumber ⦄ := by
  unfold parse_two
  apply WP.spec_bind (parse_int_spec first)
  intro r hr
  apply WP.spec_bind (parse_last_spec last some_text)
  intro r1 hr1
  rcases hr with ⟨n, rfl, hn⟩ | ⟨rfl, hn⟩
  · rcases hr1 with ⟨m, commits, rest, rfl, hm⟩ | ⟨rfl, hm⟩
    · simp only [hn, hm]
      apply WP.spec_bind (to_vec_spec rest)
      intro v hv
      simp [read, meaning, hv]
    · simp [hn, hm, read]
  · simp [hn, read]

private theorem parse_three_spec (first second last : Slice U16) (some_text : last.val ≠ []) :
    parse_three first second last ⦃ r => read r =
      match toInt first.val, toInt second.val, lastParts last.val with
      | some first, some second, some (third, fourth, rest) =>
        .Ok ⟨first, second, third, fourth, rest⟩
      | _, _, _ => .Err .InvalidNumber ⦄ := by
  unfold parse_three
  apply WP.spec_bind (parse_int_spec first)
  intro r hr
  apply WP.spec_bind (parse_int_spec second)
  intro r1 hr1
  apply WP.spec_bind (parse_last_spec last some_text)
  intro r2 hr2
  rcases hr with ⟨n, rfl, hn⟩ | ⟨rfl, hn⟩
  · rcases hr1 with ⟨n', rfl, hn'⟩ | ⟨rfl, hn'⟩
    · rcases hr2 with ⟨m, commits, rest, rfl, hm⟩ | ⟨rfl, hm⟩
      · simp only [hn, hn', hm]
        apply WP.spec_bind (to_vec_spec rest)
        intro v hv
        simp [read, meaning, hv]
      · simp [hn, hn', hm, read]
    · simp [hn, hn', read]
  · simp [hn, read]

/-! ### Versions -/

private theorem cut_at_dot {α : Type} (text : Slice U16)
    (next : Option (Slice U16 × Slice U16) → Result α) (post : α → Prop)
    (none_left : dot ∉ text.val → next none ⦃ post ⦄)
    (some_left : ∀ before after, dot ∉ before.val → text.val = before.val ++ dot :: after.val →
      next (some (before, after)) ⦃ post ⦄) :
    (do let i ← index_of text DOT
        let o ← cut text i
        next o) ⦃ post ⦄ := by
  have hdot : DOT = dot := by simp [DOT, dot]
  rw [hdot]
  apply WP.spec_bind (index_of_spec text dot)
  intro i hi
  apply WP.spec_bind (cut_spec text i _ hi)
  rintro r (⟨rfl, all⟩ | ⟨before, after, rfl, ⟨u, hu, eu⟩, h1, h2⟩)
  · exact none_left fun h => by simpa using all dot h
  · have eu : u = dot := by simpa using eu
    refine some_left before after (h1 ▸ not_in_scan dot text.val) ?_
    rw [h1, h2]
    exact split_at_first dot text.val (eu ▸ hu)

private theorem otherwise {α : Type} {c : Prop} [Decidable c] (h : ¬ c) {a b : Result α}
    {post : α → Prop} (hb : b ⦃ post ⦄) : (if decide c = true then a else b) ⦃ post ⦄ := by
  simpa [h] using hb

private theorem splitOn_cut (before after : List U16) (h : dot ∉ before) :
    (before ++ dot :: after).splitOn dot = before :: after.splitOn dot :=
  List.splitOn_append_cons_self_of_not_mem h _

private theorem last_stays (before after : List U16)
    (h : ∀ full : before ++ dot :: after ≠ [], (before ++ dot :: after).getLast full ≠ dot) :
    after ≠ [] ∧ ∀ full : after ≠ [], after.getLast full ≠ dot := by
  have some_text : after ≠ [] := by
    rintro rfl
    exact h (by simp) (by simp)
  refine ⟨some_text, fun full e => h (by simp) ?_⟩
  rw [List.getLast_append_of_ne_nil _ (by simp), List.getLast_cons some_text, e]

/- The parser answers for every text what Pekko's `Version.parse` answers: the accepted formats, the numbers
that do not fit into 32 bits, the Unicode digits and the counts of commits. It never panics. -/
theorem parse_refines (text : Slice U16) :
    parse_units text ⦃ r => read r = Spec.parse text.val ⦄ := by
  unfold parse_units
  by_cases empty : text.val = []
  · simp [Slice.length, empty, Spec.parse, segments, read]
  have full : ¬ text.val.length = 0 := by simpa using empty
  simp only [core.slice.Slice.is_empty, Slice.length, full, decide_false, bind_ok,
    Bool.false_eq_true, ite_false]
  unfold Spec.parse
  rw [segments_eq _ empty]
  apply WP.spec_bind (Pₘ := fun n : Usize => n.val ≤ text.val.length ∧
    text.val.take n.val = text.val.rdropWhile (· == dot))
  · refine WP.spec_mono (length_loop_spec text (Slice.len text) (by scalar_tac)) ?_
    rintro n ⟨h1, h2⟩
    exact ⟨by scalar_tac, by simpa using h2⟩
  rintro n ⟨h1, h2⟩
  apply WP.spec_bind (core.slice.Slice.split_at.spec text n (by scalar_tac))
  rintro ⟨kept, dots⟩ ⟨_, _, h3, _⟩
  rw [h2] at h3
  have ends : ∀ some_text : kept.val ≠ [], kept.val.getLast some_text ≠ dot := by
    rw [h3]
    intro some_text
    simpa using List.rdropWhile_last_not (· == dot) text.val some_text
  rw [← h3]
  by_cases none_kept : kept.val = []
  · simp [none_kept, read]
  have full : ¬ kept.val.length = 0 := by simpa using none_kept
  rw [ite_eq_right none_kept]
  refine otherwise full ?_
  refine cut_at_dot kept _ _ ?_ ?_
  · intro no_dot
    rw [List.splitOn_eq_singleton no_dot]
    simp only [none_kept, ite_false]
    apply WP.spec_bind (parse_only_spec kept)
    intro r hr
    simp [read, hr]
  intro first others no_dot h4
  rw [h4] at ends ⊢
  rw [splitOn_cut _ _ no_dot]
  obtain ⟨some_others, ends⟩ := last_stays _ _ ends
  dsimp only
  refine cut_at_dot others _ _ ?_ ?_
  · intro no_dot'
    rw [List.splitOn_eq_singleton no_dot']
    exact parse_two_spec first others some_others
  intro second last no_dot' h5
  rw [h5] at ends ⊢
  rw [splitOn_cut _ _ no_dot']
  obtain ⟨some_last, _⟩ := last_stays _ _ ends
  dsimp only
  have hdot : DOT = dot := by simp [DOT, dot]
  rw [hdot]
  apply WP.spec_bind (index_of_spec last dot)
  intro i hi
  have stops := scan_stops_iff (· != dot) last.val
  rw [← hi] at stops
  by_cases more : dot ∈ last.val
  · have ci : i < Slice.len last := by
      have := stops.mpr ⟨dot, more, by simp⟩
      scalar_tac
    simp only [ci, ite_true, WP.spec_ok]
    rw [split_at_first dot last.val more, splitOn_cut _ _ (not_in_scan _ _)]
    cases parts : List.splitOn dot (last.val.dropWhile (· != dot)).tail with
    | nil => exact absurd parts (List.splitOn_ne_nil _ _)
    | cons _ _ => rfl
  · have ci : ¬ i < Slice.len last := by
      intro small
      obtain ⟨u, hu, e⟩ := stops.mp (by scalar_tac)
      have e : u = dot := by simpa using e
      exact more (e ▸ hu)
    simp only [ci, ite_false]
    rw [List.splitOn_eq_singleton more]
    exact parse_three_spec first second last some_last

/-! ### What the answer of `parse` says -/

/- Only a number of 32 bits is a number. Everything beyond is refused, never wrapped or capped. -/
theorem numbers_fit_into_32_bits (text : List U16) (n : Int) (h : toInt text = some n) :
    -2 ^ 31 ≤ n ∧ n < 2 ^ 31 := by
  have all : ∀ sign l, signedNumber sign l = some n → -2 ^ 31 ≤ n ∧ n < 2 ^ 31 := by
    intro sign l h
    unfold signedNumber at h
    split_ifs at h
    cases hv : l.mapM digit with
    | none => simp [hv] at h
    | some values =>
      simp only [hv, Option.ite_none_right_eq_some, Option.some.injEq] at h
      obtain ⟨range, rfl⟩ := h
      exact range
  unfold toInt at h
  split_ifs at h <;> exact all _ _ h

/- One dot more at the end changes nothing, for every text (`Version.scala:108`). -/
theorem a_dot_at_the_end_does_not_count (text : List U16) (some_text : text ≠ []) :
    Spec.parse (text ++ [dot]) = Spec.parse text := by
  unfold Spec.parse
  rw [segments_eq _ some_text, segments_eq _ (by simp), List.rdropWhile_concat_pos _ _ _ (by simp)]

/- The format of `sbt-dynver`: the digits between the first separator and the next `-` are a number of their
own, for every number, count and text (`Version.scala:76-103`). -/
theorem commits_are_a_number (number commits rest : List U16) (separator : U16) (n count : Int)
    (separates : separator = minus ∨ separator = plus)
    (whole : ∀ u ∈ number, u ≠ minus ∧ u ≠ plus) (reads : toInt number = some n)
    (digits : ∀ u ∈ commits, (digit u).isSome) (counts : toInt commits = some count) :
    lastParts (number ++ separator :: (commits ++ minus :: rest)) = some (n, count, rest) := by
  have sign : digit minus = none := by decide
  have no_minus : ∀ u ∈ commits, (u != minus) = true := by
    intro u hu
    have some_digit := digits u hu
    by_contra e
    have e : u = minus := by simpa only [bne_iff_ne, ne_eq, not_not] using e
    rw [e, sign] at some_digit
    simp at some_digit
  have some_commits : commits ≠ [] := by
    rintro rfl
    simp [toInt, signedNumber] at counts
  have begins : startsWithDigit (commits ++ minus :: rest) = true := by
    cases commits with
    | nil => exact absurd rfl some_commits
    | cons u l => simpa [startsWithDigit] using digits u (by simp)
  have whole : ∀ u ∈ number, (u != minus && u != plus) = true := by simpa using whole
  have stops : (separator != minus && separator != plus) = false := by
    rcases separates with rfl | rfl <;> simp
  have first : lastPart (number ++ separator :: (commits ++ minus :: rest)) =
      some (n, commits ++ minus :: rest) := by
    simp only [lastPart, List.takeWhile_append_of_pos whole, List.dropWhile_append_of_pos whole,
      List.takeWhile_cons, List.dropWhile_cons, stops]
    simp [reads]
  have second : dynverPart (commits ++ minus :: rest) = (count, rest) := by
    simp only [dynverPart, begins, List.takeWhile_append_of_pos no_minus,
      List.dropWhile_append_of_pos no_minus]
    simp [counts]
  simp [lastParts, first, second]

/-- The code units of a text of ASCII characters. -/
private def units (text : String) : List U16 := text.toList.map fun char => ⟨BitVec.ofNat 16 char.toNat⟩

/- The largest and the smallest number, and their neighbours. -/
theorem the_ends_of_32_bits :
    toInt (units "2147483647") = some 2147483647 ∧ toInt (units "2147483648") = none ∧
    toInt (units "-2147483648") = some (-2147483648) ∧ toInt (units "-2147483649") = none := by
  decide

/- Rows of `PARTS` in `app_version_contract.qnt`. -/
theorem the_contract_accepts :
    Spec.parse (units "1") = .Ok ⟨1, 0, 0, 0, []⟩ ∧
    Spec.parse (units "1.2") = .Ok ⟨1, 2, 0, 0, []⟩ ∧
    Spec.parse (units "1.2.3") = .Ok ⟨1, 2, 3, 0, []⟩ ∧
    Spec.parse (units "1.2-M1") = .Ok ⟨1, 2, 0, 0, units "M1"⟩ ∧
    Spec.parse (units "1.0.10+3-1234abcd") = .Ok ⟨1, 0, 10, 3, units "1234abcd"⟩ ∧
    Spec.parse (units "1.0.10-10-1234abcd") = .Ok ⟨1, 0, 10, 10, units "1234abcd"⟩ ∧
    Spec.parse (units "1.2+3-1234abcd") = .Ok ⟨1, 2, 3, 0, units "1234abcd"⟩ ∧
    Spec.parse (units "1.0.10+3a-1234abcd") = .Ok ⟨1, 0, 10, 0, units "3a-1234abcd"⟩ ∧
    Spec.parse (units "2020-09-07") = .Ok ⟨0, 0, 0, 0, units "2020-09-07"⟩ ∧
    Spec.parse (units "foo") = .Ok ⟨0, 0, 0, 0, units "foo"⟩ := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> rfl

/- `TOO_MANY_PARTS` and `NOT_NUMBERS` in `app_version_contract.qnt`. -/
theorem the_contract_refuses :
    Spec.parse (units "1.2.3.1") = .Err .UnsupportedParts ∧
    ∀ text ∈ ["1.x.3", "1.2x.3", "1.2.x", "1.2.3x", "x.3", "1.x", "1.2x"],
      Spec.parse (units text) = .Err .InvalidNumber := by
  refine ⟨rfl, ?_⟩
  simp only [List.forall_mem_cons, List.not_mem_nil, false_implies, implies_true, and_true]
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> rfl

end ClusterDomain.ParserProofs

-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.Funs
import ConfigInclude.Spec

/-! The searches of `fraktor-config-kernel-domain::include` (#3101) against the list functions of `UrlSpec`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_kernel_domain
open include.authority_rule include.byte_scan include.url_rule include.url_verdict

/-- The values of the bytes `first..last`. -/
def part (input : Slice Std.U8) (first last : Nat) : List Nat :=
  ((input.val.map (·.val)).drop first).take (last - first)

theorem part_self (input : Slice Std.U8) (first : Nat) : part input first first = [] := by
  simp [part]

theorem part_all (input : Slice Std.U8) :
    part input 0 input.val.length = input.val.map (·.val) := by
  simp [part]

theorem part_cons (input : Slice Std.U8) (first last : Nat) (h : first < last)
    (hl : last ≤ input.val.length) :
    part input first last = (input.val[first]!).val :: part input (first + 1) last := by
  have h1 : first < (input.val.map (·.val)).length := by simp; scalar_tac
  have h2 : last - first = (last - (first + 1)) + 1 := by scalar_tac
  have h3 : first < input.val.length := by scalar_tac
  unfold part
  rw [List.drop_eq_getElem_cons h1, h2, List.take_succ_cons]
  simp [h3]

theorem part_snoc (input : Slice Std.U8) (first last : Nat) (h : first < last)
    (hl : last ≤ input.val.length) :
    part input first last = part input first (last - 1) ++ [(input.val[last - 1]!).val] := by
  have h2 : last - first = (last - 1 - first) + 1 := by scalar_tac
  have h3 : last - 1 < input.val.length := by scalar_tac
  have h4 : first + (last - 1 - first) = last - 1 := by scalar_tac
  unfold part
  rw [h2, List.take_add_one]
  simp [h4, h3]

theorem part_eq_nil (input : Slice Std.U8) (first last : Nat) (h : first ≤ last)
    (hl : last ≤ input.val.length) : part input first last = [] ↔ first = last := by
  constructor
  · intro hn
    by_contra hne
    rw [part_cons input first last (by scalar_tac) hl] at hn
    simp at hn
  · rintro rfl
    exact part_self input first

theorem part_length (input : Slice Std.U8) (first last : Nat) (hl : last ≤ input.val.length) :
    (part input first last).length = last - first := by
  simp only [part, List.length_take, List.length_drop, List.length_map]
  scalar_tac

theorem byte_spec (input : Slice Std.U8) (idx : Std.Usize) (h : idx.val < input.val.length) :
    Slice.index_usize input idx ⦃ byte => byte.val = (input.val[idx.val]!).val ⦄ := by
  step as ⟨byte, hb⟩
  simp [hb, h]

@[step]
theorem find_spec (input : Slice Std.U8) (last : Std.Usize) (byte : Std.U8) (idx : Std.Usize)
    (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    ByteScan.find_loop input last byte idx ⦃ r => idx.val ≤ r.val ∧ r.val ≤ last.val ∧
      UrlSpec.splitFirst byte.val (part input idx.val last.val) =
        (if r.val < last.val then some (part input idx.val r.val, part input (r.val + 1) last.val) else none) ∧
      (part input idx.val last.val).takeWhile (· ≠ byte.val) = part input idx.val r.val ⦄ := by
  unfold ByteScan.find_loop
  split
  · rename_i hlt
    have hc := part_cons input idx.val last.val (by scalar_tac) hl
    step with byte_spec as ⟨i, hi⟩
    rw [← hi] at hc
    split
    · rename_i heq
      simp only [WP.spec_ok]
      refine ⟨by scalar_tac, by scalar_tac, ?_, ?_⟩
      · rw [hc]
        have : idx.val < last.val := by scalar_tac
        simp [UrlSpec.splitFirst, heq, part_self, this]
      · rw [hc]
        simp [heq, part_self]
    · rename_i hne
      have hv : i.val ≠ byte.val := by scalar_tac
      step as ⟨idx1, h1⟩
      step as ⟨r, h2, h3, h4, h5⟩
      have hr := part_cons input idx.val r.val (by scalar_tac) (by scalar_tac)
      rw [← hi] at hr
      rw [h1] at h4 h5
      refine ⟨by scalar_tac, by scalar_tac, ?_, ?_⟩
      · rw [hc, hr]
        simp only [UrlSpec.splitFirst, hv, ↓reduceIte, h4]
        split <;> simp
      · rw [hc, hr, List.takeWhile_cons_of_pos (by simpa using hv), h5]
  · have : idx.val = last.val := by scalar_tac
    simp [this, part_self, UrlSpec.splitFirst]
termination_by last.val - idx.val
decreasing_by scalar_decr_tac

/-- Parts with one end are equal only when they start at the same index. -/
theorem part_inj (input : Slice Std.U8) (first1 first2 last : Nat) (h1 : first1 ≤ last)
    (h2 : first2 ≤ last) (hl : last ≤ input.val.length) :
    part input first1 last = part input first2 last ↔ first1 = first2 := by
  constructor
  · intro heq
    have := congrArg List.length heq
    rw [part_length input _ _ hl, part_length input _ _ hl] at this
    scalar_tac
  · rintro rfl
    rfl

/-- A search that takes everything in front of a byte ends early exactly when that byte occurs. -/
theorem found_iff (input : Slice Std.U8) (first last stop byte : Nat) (h1 : first ≤ stop)
    (h2 : stop ≤ last) (hl : last ≤ input.val.length)
    (h : (part input first last).takeWhile (· ≠ byte) = part input first stop) :
    stop < last ↔ byte ∈ part input first last := by
  constructor
  · intro hlt
    by_contra hn
    rw [List.takeWhile_eq_self_iff.mpr (fun x hx => by
      simp only [ne_eq, decide_not, Bool.not_eq_eq_eq_not, Bool.not_true, decide_eq_false_iff_not]
      rintro rfl; exact hn hx)] at h
    have := congrArg List.length h
    rw [part_length input _ _ hl, part_length input _ _ (Nat.le_trans h2 hl)] at this
    scalar_tac
  · intro hm
    by_contra hn
    have : stop = last := by scalar_tac
    rw [this, List.takeWhile_eq_self_iff] at h
    simpa using h byte hm

@[step]
theorem is_plain_loop_spec (input : Slice Std.U8) (last idx : Std.Usize)
    (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    ByteScan.is_plain_loop input last idx ⦃ r =>
      (r = last ↔ ∀ byte ∈ part input idx.val last.val, UrlSpec.Plain byte) ⦄ := by
  unfold ByteScan.is_plain_loop
  split
  · have hc := part_cons input idx.val last.val (by scalar_tac) hl
    have hne : idx ≠ last := by scalar_tac
    step with byte_spec as ⟨i, hi⟩
    rw [← hi] at hc
    rw [hc]
    simp only [List.mem_cons, forall_eq_or_imp, UrlSpec.Plain]
    split
    · simp only [WP.spec_ok]
      exact iff_of_false hne (by rintro ⟨⟨h1, -⟩, -⟩; scalar_tac)
    · split
      · simp only [WP.spec_ok]
        exact iff_of_false hne (by rintro ⟨⟨-, h1, -⟩, -⟩; scalar_tac)
      · split
        · simp only [WP.spec_ok]
          exact iff_of_false hne (by rintro ⟨⟨-, -, h1⟩, -⟩; scalar_tac)
        · have hv : 32 ≤ i.val ∧ i.val ≠ 127 ∧ i.val ≠ 92 := by scalar_tac
          step as ⟨idx1, h1⟩
          step as ⟨r, h2⟩
          rw [h2, h1]
          simp only [hv, true_and, ne_eq, not_false_eq_true, UrlSpec.Plain]
  · have hv : idx = last := by scalar_tac
    simp [hv, part_self]
termination_by last.val - idx.val
decreasing_by scalar_decr_tac

@[step]
theorem is_plain_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    ByteScan.is_plain input first last ⦃ r =>
      (r = true ↔ ∀ byte ∈ part input first.val last.val, UrlSpec.Plain byte) ⦄ := by
  unfold ByteScan.is_plain
  step as ⟨r, hr⟩
  simpa using hr

@[step]
theorem trim_start_spec (input : Slice Std.U8) (last idx : Std.Usize)
    (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    ByteScan.trim_start_loop input last idx ⦃ r => idx.val ≤ r.val ∧ r.val ≤ last.val ∧
      (part input idx.val last.val).dropWhile UrlSpec.blank = part input r.val last.val ⦄ := by
  unfold ByteScan.trim_start_loop
  split
  · have hc := part_cons input idx.val last.val (by scalar_tac) hl
    step with byte_spec as ⟨i, hi⟩
    rw [← hi] at hc
    split
    · simp only [WP.spec_ok]
      refine ⟨by scalar_tac, by scalar_tac, ?_⟩
      have hv : ¬ i.val ≤ 32 := by scalar_tac
      rw [hc, List.dropWhile_cons_of_neg (by simpa [UrlSpec.blank] using hv)]
    · have hv : i.val ≤ 32 := by scalar_tac
      step as ⟨idx1, h1⟩
      step as ⟨r, h2, h3, h4⟩
      refine ⟨by scalar_tac, by scalar_tac, ?_⟩
      rw [hc, List.dropWhile_cons_of_pos (by simpa [UrlSpec.blank] using hv), ← h1, h4]
  · have : idx.val = last.val := by scalar_tac
    simp [this, part_self]
termination_by last.val - idx.val
decreasing_by scalar_decr_tac

@[step]
theorem trim_end_spec (input : Slice Std.U8) (first idx : Std.Usize)
    (h : first.val ≤ idx.val) (hl : idx.val ≤ input.val.length) :
    ByteScan.trim_end_loop input first idx ⦃ r => first.val ≤ r.val ∧ r.val ≤ idx.val ∧
      (part input first.val idx.val).rdropWhile UrlSpec.blank = part input first.val r.val ⦄ := by
  unfold ByteScan.trim_end_loop
  split
  · have hc := part_snoc input first.val idx.val (by scalar_tac) hl
    step as ⟨i, hi⟩
    step with byte_spec as ⟨i1, hi1⟩
    have hi' : i.val = idx.val - 1 := by scalar_tac
    rw [hi'] at hi1
    rw [← hi1] at hc
    split
    · simp only [WP.spec_ok]
      refine ⟨by scalar_tac, by scalar_tac, ?_⟩
      have hv : ¬ i1.val ≤ 32 := by scalar_tac
      rw [hc, List.rdropWhile_concat_neg _ _ _ (by simpa [UrlSpec.blank] using hv)]
    · have hv : i1.val ≤ 32 := by scalar_tac
      step as ⟨r, h2, h3, h4⟩
      refine ⟨by scalar_tac, by scalar_tac, ?_⟩
      rw [hc, List.rdropWhile_concat_pos _ _ _ (by simpa [UrlSpec.blank] using hv), ← hi', h4]
  · have : first.val = idx.val := by scalar_tac
    simp [this, part_self]
termination_by idx.val
decreasing_by scalar_decr_tac

@[step]
theorem authority_end_spec (input : Slice Std.U8) (last idx : Std.Usize)
    (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    AuthorityRule.authority_end_loop input last idx ⦃ r => idx.val ≤ r.val ∧ r.val ≤ last.val ∧
      (part input idx.val last.val).takeWhile (fun byte => !UrlSpec.endsAuthority byte) =
        part input idx.val r.val ⦄ := by
  unfold AuthorityRule.authority_end_loop
  split
  · have hc := part_cons input idx.val last.val (by scalar_tac) hl
    step with byte_spec as ⟨i, hi⟩
    rw [← hi] at hc
    split
    · simp only [WP.spec_ok]
      refine ⟨by scalar_tac, by scalar_tac, ?_⟩
      rw [hc]
      simp_all [UrlSpec.endsAuthority, part_self]
    · split
      · simp only [WP.spec_ok]
        refine ⟨by scalar_tac, by scalar_tac, ?_⟩
        rw [hc]
        simp_all [UrlSpec.endsAuthority, part_self]
      · split
        · simp only [WP.spec_ok]
          refine ⟨by scalar_tac, by scalar_tac, ?_⟩
          rw [hc]
          simp_all [UrlSpec.endsAuthority, part_self]
        · have hv : i.val ≠ 47 ∧ i.val ≠ 63 ∧ i.val ≠ 35 := by scalar_tac
          step as ⟨idx1, h1⟩
          step as ⟨r, h2, h3, h4⟩
          refine ⟨by scalar_tac, by scalar_tac, ?_⟩
          rw [hc, List.takeWhile_cons_of_pos (by simp [UrlSpec.endsAuthority, hv]), ← h1, h4,
            part_cons input idx.val r.val (by scalar_tac) (by scalar_tac), ← hi, h1]
  · have : idx.val = last.val := by scalar_tac
    simp [this, part_self]
termination_by last.val - idx.val
decreasing_by scalar_decr_tac

end fraktor_config_kernel_domain

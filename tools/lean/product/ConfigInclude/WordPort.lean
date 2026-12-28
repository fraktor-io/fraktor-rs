-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.Chars

/-! The words and the port of `fraktor-config-kernel-domain::include` (#3101) against `UrlSpec.lower` and `UrlSpec.Port`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_kernel_domain
open include.authority_rule include.byte_scan include.char_scan include.url_rule include.url_verdict

@[step]
theorem to_lower_spec (byte : Std.U8) :
    ByteScan.to_lower byte ⦃ r => r.val = UrlSpec.lower byte.val ⦄ := by
  unfold ByteScan.to_lower UrlSpec.lower
  split
  · split
    · simp only [bind_ok, ↓reduceIte]
      step as ⟨r, hr⟩
      rw [ite_eq_left (by scalar_tac), hr]
    · simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      rw [ite_eq_right (by scalar_tac)]
  · simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
    rw [ite_eq_right (by scalar_tac)]

@[step]
theorem is_word_loop_spec (input : Slice Std.U8) (first : Std.Usize) (word : Slice Std.U8)
    (offset : Std.Usize) (last : Nat) (h : offset.val ≤ word.val.length)
    (he : last = first.val + word.val.length) (hl : last ≤ input.val.length) :
    ByteScan.is_word_loop input first word offset ⦃ r => r.val ≤ word.val.length ∧
      (r.val = word.val.length ↔
        (part input (first.val + offset.val) last).map UrlSpec.lower =
          part word offset.val word.val.length) ⦄ := by
  unfold ByteScan.is_word_loop
  simp only
  split
  · have hc := part_cons input (first.val + offset.val) last (by scalar_tac) hl
    have hw := part_cons word offset.val word.val.length (by scalar_tac) (Nat.le_refl _)
    step as ⟨i1, h1⟩
    step with byte_spec as ⟨i2, h2⟩
    rw [h1] at h2
    step as ⟨i3, h3⟩
    step with byte_spec as ⟨i4, h4⟩
    rw [← h2] at hc
    rw [← h4] at hw
    rw [hc, hw, List.map_cons, ← h3]
    split
    · rename_i hne
      have hv : i3.val ≠ i4.val := by
        intro hv
        have : i3 = i4 := by scalar_tac
        simp [this] at hne
      simp only [WP.spec_ok]
      exact ⟨h, iff_of_false (by scalar_tac) (by simp [hv])⟩
    · rename_i hne
      have hv : i3.val = i4.val := by simpa using hne
      step as ⟨offset1, h5⟩
      step as ⟨r, h6, h7⟩
      refine ⟨h6, ?_⟩
      rw [h7, h5, ← Nat.add_assoc]
      simp [hv]
  · have : offset.val = word.val.length := by scalar_tac
    simp only [WP.spec_ok]
    simp [this, he, part_self]
termination_by word.val.length - offset.val
decreasing_by scalar_decr_tac

@[step]
theorem is_word_spec (input : Slice Std.U8) (first last : Std.Usize) (word : Slice Std.U8)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    ByteScan.is_word input first last word ⦃ r =>
      (r = true ↔ (part input first.val last.val).map UrlSpec.lower = word.val.map (·.val)) ⦄ := by
  unfold ByteScan.is_word
  step as ⟨i, hi⟩
  split
  · rename_i hne
    have hv : i.val ≠ word.val.length := by
      intro hv
      have : i = Slice.len word := by scalar_tac
      simp [this] at hne
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    intro heq
    have := congrArg List.length heq
    rw [List.length_map, List.length_map, part_length input _ _ hl] at this
    scalar_tac
  · rename_i hne
    have hv' : i.val = word.val.length := by simpa using hne
    step with is_word_loop_spec input first word 0#usize last.val as ⟨r, h1, h2⟩
    rw [Nat.add_zero, part_all] at h2
    rw [← h2]
    simp only [decide_eq_true_eq]
    constructor <;> intro <;> scalar_tac

theorem fold_ge (digits : List Nat) (sum : Nat) :
    sum ≤ digits.foldl (fun sum code => sum * 10 + (UrlSpec.digit code).getD 0) sum := by
  induction digits generalizing sum with
  | nil => simp
  | cons head tail ih =>
    simp only [List.foldl_cons]
    have := ih (sum * 10 + (UrlSpec.digit head).getD 0)
    scalar_tac

@[step]
theorem is_number_loop_spec (input : Slice Std.U8) (last : Std.Usize) (max : Std.U32)
    (idx : Std.Usize) (sum : Std.U32) (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length)
    (hs : sum.val ≤ max.val) :
    AuthorityRule.is_number_loop input last max idx sum ⦃ r => r.val ≤ last.val ∧
      (r.val = last.val ↔
        (∀ code ∈ UrlSpec.characters (part input idx.val last.val), (UrlSpec.digit code).isSome) ∧
        (UrlSpec.characters (part input idx.val last.val)).foldl
          (fun sum code => sum * 10 + (UrlSpec.digit code).getD 0) sum.val ≤ max.val) ⦄ := by
  unfold AuthorityRule.is_number_loop
  split
  · have hlt : idx.val ≠ last.val := by scalar_tac
    step as ⟨o, code, tail, hc, ho⟩
    rw [hc]
    simp only [List.mem_cons, forall_eq_or_imp, List.foldl_cons]
    split
    · simp only at ho
      simp only [WP.spec_ok]
      exact ⟨h, iff_of_false hlt (by simp [ho])⟩
    · rename_i pair
      obtain ⟨digit, next⟩ := pair
      simp only at ho ⊢
      obtain ⟨hd, h1, h2, ht⟩ := ho
      have hge := fold_ge tail (sum.val * 10 + digit.val)
      simp only [hd, Option.getD_some, Option.isSome_some, true_and]
      change (if digit > max then _ else _) ⦃ _ ⦄
      split
      · simp only [WP.spec_ok]
        exact ⟨h, iff_of_false hlt (by rintro ⟨-, h3⟩; scalar_tac)⟩
      · step as ⟨i2, h3⟩
        step as ⟨i3, h4⟩
        split
        · simp only [WP.spec_ok]
          exact ⟨h, iff_of_false hlt (by rintro ⟨-, h3⟩; scalar_tac)⟩
        · step as ⟨i4, h5⟩
          step as ⟨sum1, h6⟩
          step as ⟨r, h8, h9⟩
          refine ⟨h8, ?_⟩
          have hsum : sum1.val = sum.val * 10 + digit.val := by scalar_tac
          rw [h9, hsum, ht]
  · have : idx.val = last.val := by scalar_tac
    simp only [WP.spec_ok]
    simp [this, part_self, UrlSpec.characters, hs]
termination_by last.val - idx.val
decreasing_by scalar_decr_tac

@[step]
theorem is_number_spec (input : Slice Std.U8) (first last : Std.Usize) (max : Std.U32)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    AuthorityRule.is_number input first last max ⦃ r =>
      (r = true ↔ UrlSpec.Number (part input first.val last.val) max.val) ⦄ := by
  unfold AuthorityRule.is_number
  step as ⟨r, h1, h2⟩
  have hn := part_eq_nil input first.val last.val h hl
  unfold UrlSpec.Number UrlSpec.value
  split
  · simp only [WP.spec_ok, decide_eq_true_eq]
    have h3 : r = last ↔ r.val = last.val := by constructor <;> intro <;> scalar_tac
    have h4 : first.val ≠ last.val := by scalar_tac
    simp only [h3, h2, ne_eq, hn, h4, not_false_eq_true, true_and]
  · have h4 : first.val = last.val := by scalar_tac
    simp [h4, part_self]

/-- A text that starts with a sign is no number. -/
theorem no_signed_number (sign : Nat) (text : List Nat) (max : Nat) (h : sign < 128)
    (hd : UrlSpec.digit sign = none) : ¬ UrlSpec.Number (sign :: text) max := by
  rintro ⟨-, h1, -⟩
  have := h1 sign (by rw [characters_ascii sign text h]; exact List.mem_cons_self)
  simp [hd] at this

theorem port_minus (text : List Nat) : UrlSpec.Port (45 :: text) ↔ UrlSpec.Number text 1 := by
  simp [UrlSpec.Port, no_signed_number 45 text _ (by decide) (by decide)]

theorem port_plus (text : List Nat) :
    UrlSpec.Port (43 :: text) ↔ UrlSpec.Number text (2 ^ 31 - 1) := by
  simp [UrlSpec.Port, no_signed_number 43 text _ (by decide) (by decide)]

theorem port_plain (head : Nat) (text : List Nat) (h1 : head ≠ 45) (h2 : head ≠ 43) :
    UrlSpec.Port (head :: text) ↔ UrlSpec.Number (head :: text) (2 ^ 31 - 1) := by
  simp [UrlSpec.Port, h1, h2]

theorem max_port : AuthorityRule.MAX_PORT.val = 2 ^ 31 - 1 := by
  simp [AuthorityRule.MAX_PORT]

@[step]
theorem is_port_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    AuthorityRule.is_port input first last ⦃ r =>
      (r = true ↔ UrlSpec.Port (part input first.val last.val)) ⦄ := by
  unfold AuthorityRule.is_port
  split
  · rename_i heq
    simp [heq, part_self, UrlSpec.Port]
  · have hc := part_cons input first.val last.val (by scalar_tac) hl
    step with byte_spec as ⟨i, hi⟩
    rw [← hi] at hc
    split
    · rename_i h45
      step as ⟨i1, h1⟩
      step as ⟨r, h2⟩
      have hv : i.val = 45 := by simp [h45]
      rw [h2, hc, hv, port_minus, h1]
    · split
      · rename_i h43
        step as ⟨i1, h1⟩
        step as ⟨r, h2⟩
        have hv : i.val = 43 := by simp [h43]
        rw [h2, hc, hv, port_plus, h1, max_port]
      · step as ⟨r, h2⟩
        rw [h2, hc, port_plain i.val _ (by scalar_tac) (by scalar_tac), max_port]

end fraktor_config_kernel_domain

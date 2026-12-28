-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.Scan

/-! The characters of `fraktor-config-kernel-domain::include` (#3160) against `UrlSpec.characters`, and its tables against
the characters that `UrlSpec` names. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_kernel_domain
open include.char_scan

/-- The first byte of a part, or 0. -/
def byteAt (input : Slice Std.U8) (idx last : Nat) : Nat := (part input idx last).getD 0 0

theorem continuation_spec (input : Slice Std.U8) (idx last : Std.Usize)
    (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    CharScan.continuation input idx last ⦃ o =>
      match o with
      | none => ¬ UrlSpec.Continues (byteAt input idx.val last.val)
      | some bits => UrlSpec.Continues (byteAt input idx.val last.val) ∧ idx.val < last.val ∧
          bits.val = byteAt input idx.val last.val - 128 ⦄ := by
  unfold CharScan.continuation
  split
  · have hb : byteAt input idx.val last.val = (input.val[idx.val]!).val := by
      rw [byteAt, part_cons input idx.val last.val (by scalar_tac) hl]
      rfl
    step with byte_spec as ⟨i, hi⟩
    rw [hb, ← hi]
    unfold UrlSpec.Continues
    split
    · split
      · step as ⟨i1, h1⟩
        step as ⟨i2, h2⟩
        refine ⟨by scalar_tac, by scalar_tac, by scalar_tac⟩
      · simp only [WP.spec_ok]
        scalar_tac
    · simp only [WP.spec_ok]
      scalar_tac
  · have : idx.val = last.val := by scalar_tac
    simp [byteAt, this, part_self, UrlSpec.Continues]

/-- An ASCII byte is a character of its own. -/
theorem characters_ascii (first : Nat) (rest : List Nat) (h : first < 128) :
    UrlSpec.characters (first :: rest) = first :: UrlSpec.characters rest := by
  rw [UrlSpec.characters, UrlSpec.character, ite_eq_left h]
  simp

/-- The specification reads what the UTF-8 encoder of Lean writes, for every character of the plane. -/
theorem characters_utf8 (char : Char) (rest : List Nat) (h : char.val.toNat < 65536) :
    UrlSpec.characters ((String.utf8EncodeChar char).map (·.toNat) ++ rest) =
      char.val.toNat :: UrlSpec.characters rest := by
  have byte : ∀ value, value < 256 → (UInt8.ofNat value).toNat = value := by
    intro value hv
    rw [UInt8.toNat_ofNat']
    exact Nat.mod_eq_of_lt hv
  unfold String.utf8EncodeChar
  generalize char.val.toNat = code at h ⊢
  simp only
  split
  · simp only [List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    rw [byte code (by scalar_tac), characters_ascii code rest (by scalar_tac)]
  split
  · simp only [List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    rw [byte _ (by scalar_tac), byte _ (by scalar_tac)]
    have hc : ∀ third, UrlSpec.character (code / 64 % 32 + 192) (code % 64 + 128) third = (code, 2) := by
      intro third
      unfold UrlSpec.character UrlSpec.Continues
      rw [ite_eq_right (by scalar_tac), ite_eq_left (by scalar_tac)]
      refine Prod.ext ?_ rfl
      simp only
      scalar_tac
    rw [UrlSpec.characters]
    simp only [List.getD_cons_zero, List.getD_cons_succ, hc]
    rfl
  · rw [ite_eq_left (by scalar_tac)]
    simp only [List.map_cons, List.map_nil, List.cons_append, List.nil_append]
    rw [byte _ (by scalar_tac), byte _ (by scalar_tac), byte _ (by scalar_tac)]
    have hc : UrlSpec.character (code / 4096 % 16 + 224) (code / 64 % 64 + 128) (code % 64 + 128) =
        (code, 3) := by
      unfold UrlSpec.character UrlSpec.Continues
      rw [ite_eq_right (by scalar_tac), ite_eq_right (by scalar_tac), ite_eq_left (by scalar_tac)]
      refine Prod.ext ?_ rfl
      simp only
      scalar_tac
    rw [UrlSpec.characters]
    simp only [List.getD_cons_zero, List.getD_cons_succ, hc]
    rfl

/-- `characters` takes one character off a part. -/
theorem characters_part (input : Slice Std.U8) (first last : Nat) (h : first < last)
    (hl : last ≤ input.val.length) (code size : Nat) (hs : 1 ≤ size) (hle : first + size ≤ last)
    (hc : UrlSpec.character (input.val[first]!).val (byteAt input (first + 1) last)
      (byteAt input (first + 2) last) = (code, size)) :
    UrlSpec.characters (part input first last) =
      code :: UrlSpec.characters (part input (first + size) last) := by
  have h1 : (part input (first + 1) last).getD 1 0 = byteAt input (first + 2) last := by
    unfold byteAt part
    simp only [List.getD_eq_getElem?_getD, List.getElem?_take, List.getElem?_drop]
    have : (1 < last - (first + 1)) = (0 < last - (first + 2)) := by
      apply propext; constructor <;> intro <;> scalar_tac
    simp only [this, Nat.add_zero, Nat.add_assoc]
  have h2 : (part input (first + 1) last).drop (size - 1) = part input (first + size) last := by
    unfold part
    rw [List.drop_take, List.drop_drop]
    congr 1
    · scalar_tac
    · congr 1; scalar_tac
  rw [part_cons input first last h hl, UrlSpec.characters]
  have h0 : (part input (first + 1) last).getD 0 0 = byteAt input (first + 1) last := rfl
  simp only [h0, h1, hc, h2]

@[step]
theorem decode_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val < last.val) (hl : last.val ≤ input.val.length) :
    CharScan.decode input first last ⦃ code next => first.val < next.val ∧ next.val ≤ last.val ∧
      UrlSpec.characters (part input first.val last.val) =
        code.val :: UrlSpec.characters (part input next.val last.val) ⦄ := by
  have key := characters_part input first.val last.val h hl
  unfold UrlSpec.character at key
  unfold CharScan.decode
  step with byte_spec as ⟨i, hi⟩
  rw [← hi] at key
  step as ⟨lead, hcast⟩
  have hlead : lead.val = i.val := by simp [hcast]
  clear hcast
  step as ⟨next, hnext⟩
  have hu : CharScan.UNKNOWN.val = 65533 := by simp [CharScan.UNKNOWN]
  split
  · simp only [WP.spec_ok]
    refine ⟨by scalar_tac, by scalar_tac, ?_⟩
    rw [hnext]
    exact key _ 1 (Nat.le_refl _) (by scalar_tac) (by rw [ite_eq_left (by scalar_tac)]; simp [hlead])
  rw [ite_eq_right (by scalar_tac)] at key
  have unknown : (¬(194 ≤ i.val ∧ i.val ≤ 223 ∧ UrlSpec.Continues (byteAt input (first.val + 1) last.val))) →
      (¬(224 ≤ i.val ∧ i.val ≤ 239 ∧ UrlSpec.Continues (byteAt input (first.val + 1) last.val) ∧
        UrlSpec.Continues (byteAt input (first.val + 2) last.val) ∧
        2048 ≤ (i.val - 224) * 4096 + (byteAt input (first.val + 1) last.val - 128) * 64 +
          (byteAt input (first.val + 2) last.val - 128))) →
      first.val < next.val ∧ next.val ≤ last.val ∧
      UrlSpec.characters (part input first.val last.val) =
        CharScan.UNKNOWN.val :: UrlSpec.characters (part input next.val last.val) := by
    intro h1 h2
    refine ⟨by scalar_tac, by scalar_tac, ?_⟩
    rw [hnext, hu]
    exact key _ 1 (Nat.le_refl _) (by scalar_tac) (by rw [ite_eq_right h1, ite_eq_right h2])
  step with continuation_spec as ⟨o, ho⟩
  rw [hnext] at ho
  split
  · simp only at ho
    simp only [WP.spec_ok]
    exact unknown (fun hp => ho hp.2.2) (fun hp => ho hp.2.2.1)
  · rename_i second
    simp only at ho
    obtain ⟨hc1, hlt, hv1⟩ := ho
    split
    · simp only [WP.spec_ok]
      exact unknown (by rintro ⟨h1, -⟩; scalar_tac) (by rintro ⟨h1, -⟩; scalar_tac)
    split
    · step as ⟨i1, h1⟩
      step as ⟨i2, h2⟩
      step as ⟨i3, h3⟩
      step as ⟨i4, h4⟩
      refine ⟨by scalar_tac, by scalar_tac, ?_⟩
      have h4' : i4.val = first.val + 2 := by scalar_tac
      rw [h4']
      refine key _ 2 (by decide) (by scalar_tac) ?_
      rw [ite_eq_left ⟨by scalar_tac, by scalar_tac, hc1⟩, h3, h2, h1, hv1, hlead]
    split
    · simp only [WP.spec_ok]
      exact unknown (by rintro ⟨-, h1, -⟩; scalar_tac) (by rintro ⟨-, h1, -⟩; scalar_tac)
    step as ⟨i1, h1⟩
    step with continuation_spec as ⟨o1, ho1⟩
    have h1' : i1.val = first.val + 2 := by scalar_tac
    rw [h1'] at ho1
    have hno : ¬(194 ≤ i.val ∧ i.val ≤ 223 ∧ UrlSpec.Continues (byteAt input (first.val + 1) last.val)) := by
      rintro ⟨-, h2, -⟩; scalar_tac
    split
    · simp only at ho1
      simp only [WP.spec_ok]
      exact unknown hno (fun hp => ho1 hp.2.2.2.1)
    · rename_i third
      simp only at ho1
      obtain ⟨hc2, hlt2, hv2⟩ := ho1
      step as ⟨i2, h2⟩
      step as ⟨i3, h3⟩
      step as ⟨i4, h4⟩
      step as ⟨i5, h5⟩
      step as ⟨code, h6⟩
      have hcode : code.val = (i.val - 224) * 4096 + (byteAt input (first.val + 1) last.val - 128) * 64 +
          (byteAt input (first.val + 2) last.val - 128) := by
        rw [h6, h5, h4, h3, h2, hv1, hv2, hlead]
      split
      · simp only [WP.spec_ok]
        exact unknown hno (by rintro ⟨-, -, -, -, h7⟩; rw [← hcode] at h7; scalar_tac)
      · step as ⟨i6, h7⟩
        refine ⟨by scalar_tac, by scalar_tac, ?_⟩
        have h7' : i6.val = first.val + 3 := by scalar_tac
        rw [h7']
        refine key _ 3 (by decide) (by scalar_tac) ?_
        rw [ite_eq_right hno, ite_eq_left ⟨by scalar_tac, by scalar_tac, hc1, hc2, by
          rw [← hcode]; scalar_tac⟩, hcode]

/-- The first and the last code point of each range. -/
def bounds (ranges : List (Std.U32 × Std.U32)) : List (Nat × Nat) :=
  ranges.map fun range => (range.1.val, range.2.val)

/-- Whether a range has the code point. -/
def within (code : Nat) (range : Nat × Nat) : Bool := range.1 ≤ code ∧ code ≤ range.2

@[step]
theorem position_loop_spec (ranges : Slice (Std.U32 × Std.U32)) (code : Std.U32) (idx : Std.Usize)
    (h : idx.val ≤ ranges.val.length) :
    CharScan.position_loop ranges code idx ⦃ r =>
      r.val = idx.val + (bounds (ranges.val.drop idx.val)).findIdx (within code.val) ⦄ := by
  unfold CharScan.position_loop
  simp only
  split
  · have hlt : idx.val < ranges.val.length := by scalar_tac
    have hc : bounds (ranges.val.drop idx.val) = ((ranges.val[idx.val]).1.val, (ranges.val[idx.val]).2.val) ::
        bounds (ranges.val.drop (idx.val + 1)) := by
      rw [List.drop_eq_getElem_cons hlt]; rfl
    step as ⟨range, hr⟩
    have hr' : range = ranges.val[idx.val] := by simp [hr]
    clear hr
    rw [← hr'] at hc
    rw [hc]
    clear hr' hc
    obtain ⟨low, high⟩ := range
    generalize hg : List.findIdx _ (_ :: _) = target
    rw [List.findIdx_cons] at hg
    change (if low ≤ code then _ else _) ⦃ _ ⦄
    split
    · split
      · have hw : within code.val (low.val, high.val) = true := by
          simp only [within, decide_eq_true_eq]; scalar_tac
        simp only [hw, ↓reduceIte] at hg
        simp [← hg]
      · have hw : within code.val (low.val, high.val) = false := by
          simp only [within, decide_eq_false_iff_not]; scalar_tac
        simp only [hw, Bool.false_eq_true, ↓reduceIte] at hg
        step as ⟨idx1, h1⟩
        step as ⟨r, h2⟩
        rw [h2, ← hg, h1]
        scalar_tac
    · have hw : within code.val (low.val, high.val) = false := by
        simp only [within, decide_eq_false_iff_not]; scalar_tac
      simp only [hw, Bool.false_eq_true, ↓reduceIte] at hg
      step as ⟨idx1, h1⟩
      step as ⟨r, h2⟩
      rw [h2, ← hg, h1]
      scalar_tac
  · have : idx.val = ranges.val.length := by scalar_tac
    simp [this, bounds]
termination_by ranges.val.length - idx.val
decreasing_by all_goals scalar_decr_tac

@[step]
theorem position_spec (ranges : Slice (Std.U32 × Std.U32)) (code : Std.U32) :
    CharScan.position ranges code ⦃ r =>
      r.val = (bounds ranges.val).findIdx (within code.val) ⦄ := by
  unfold CharScan.position
  step as ⟨r, hr⟩
  simpa using hr

/-- Whether a table has the code point. -/
def InTable (ranges : List (Std.U32 × Std.U32)) (code : Nat) : Prop :=
  (bounds ranges).findIdx (within code) < ranges.length

@[step]
theorem has_char_in_loop_spec (input : Slice Std.U8) (last : Std.Usize)
    (ranges : Slice (Std.U32 × Std.U32)) (idx : Std.Usize)
    (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    CharScan.has_char_in_loop input last ranges idx ⦃ r => (r.val < last.val ↔
      ∃ code ∈ UrlSpec.characters (part input idx.val last.val), InTable ranges.val code) ⦄ := by
  unfold CharScan.has_char_in_loop
  split
  · step as ⟨code, next, h1, h2, h3⟩
    step as ⟨i, hi⟩
    rw [h3]
    simp only [List.mem_cons, exists_eq_or_imp]
    split
    · simp only [WP.spec_ok]
      exact iff_of_true (by scalar_tac) (Or.inl (by unfold InTable; rw [← hi]; scalar_tac))
    · have hn : ¬ InTable ranges.val code.val := by unfold InTable; rw [← hi]; scalar_tac
      step as ⟨r, h4⟩
      rw [h4]
      simp only [hn, false_or]
  · have : idx.val = last.val := by scalar_tac
    simp [this, part_self, UrlSpec.characters]
termination_by last.val - idx.val
decreasing_by scalar_decr_tac

@[step]
theorem has_char_in_spec (input : Slice Std.U8) (first last : Std.Usize)
    (ranges : Slice (Std.U32 × Std.U32)) (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    CharScan.has_char_in input first last ranges ⦃ r => (r = true ↔
      ∃ code ∈ UrlSpec.characters (part input first.val last.val), InTable ranges.val code) ⦄ := by
  unfold CharScan.has_char_in
  step as ⟨r, hr⟩
  rw [← hr]
  simp

theorem findIdx_le_table (ranges : List (Std.U32 × Std.U32)) (code : Nat) :
    (bounds ranges).findIdx (within code) ≤ ranges.length := by
  have := List.findIdx_le_length (p := within code) (xs := bounds ranges)
  simpa [bounds] using this

@[step]
theorem has_char_outside_loop_spec (input : Slice Std.U8) (last : Std.Usize)
    (ranges : Slice (Std.U32 × Std.U32)) (idx : Std.Usize)
    (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    CharScan.has_char_outside_loop input last ranges idx ⦃ r => (r.val < last.val ↔
      ∃ code ∈ UrlSpec.characters (part input idx.val last.val), ¬ InTable ranges.val code) ⦄ := by
  unfold CharScan.has_char_outside_loop
  split
  · step as ⟨code, next, h1, h2, h3⟩
    step as ⟨i, hi⟩
    have hle := findIdx_le_table ranges.val code.val
    rw [h3]
    simp only [List.mem_cons, exists_eq_or_imp]
    split
    · simp only [WP.spec_ok]
      exact iff_of_true (by scalar_tac) (Or.inl (by unfold InTable; rw [← hi]; scalar_tac))
    · have hn : InTable ranges.val code.val := by unfold InTable; rw [← hi] at hle ⊢; scalar_tac
      step as ⟨r, h4⟩
      rw [h4]
      simp only [hn, not_true_eq_false, false_or]
  · have : idx.val = last.val := by scalar_tac
    simp [this, part_self, UrlSpec.characters]
termination_by last.val - idx.val
decreasing_by scalar_decr_tac

@[step]
theorem has_char_outside_spec (input : Slice Std.U8) (first last : Std.Usize)
    (ranges : Slice (Std.U32 × Std.U32)) (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    CharScan.has_char_outside input first last ranges ⦃ r => (r = true ↔
      ∃ code ∈ UrlSpec.characters (part input first.val last.val), ¬ InTable ranges.val code) ⦄ := by
  unfold CharScan.has_char_outside
  step as ⟨r, hr⟩
  rw [← hr]
  simp

theorem in_table_iff (ranges : List (Std.U32 × Std.U32)) (code : Nat) :
    InTable ranges code ↔ ∃ range ∈ bounds ranges, range.1 ≤ code ∧ code ≤ range.2 := by
  have hl : ranges.length = (bounds ranges).length := by simp [bounds]
  rw [InTable, hl, List.findIdx_lt_length]
  simp [within]

/-- The table of Rust has exactly the characters that the specification names. -/
theorem delimiters_table (code : Nat) :
    InTable (Array.to_slice CharScan.DELIMITERS).val code ↔ UrlSpec.Delimiter code := by
  rw [in_table_iff]
  simp [CharScan.DELIMITERS, bounds, UrlSpec.Delimiter, Array.make]
  scalar_tac

theorem white_space_table (code : Nat) :
    InTable (Array.to_slice CharScan.WHITE_SPACE).val code ↔ UrlSpec.WhiteSpace code := by
  rw [in_table_iff]
  simp [CharScan.WHITE_SPACE, bounds, UrlSpec.WhiteSpace, Array.make]
  scalar_tac

theorem digits_table :
    bounds CharScan.DIGITS.val = UrlSpec.zeros.map fun start => (start, start + 9) := by
  simp [CharScan.DIGITS, bounds, UrlSpec.zeros, Array.make]

theorem find_at_index {α : Type} (p : α → Bool) (list : List α) :
    list.find? p = list[list.findIdx p]? := by
  induction list with
  | nil => rfl
  | cons head tail ih =>
    rw [List.find?_cons, List.findIdx_cons]
    cases p head <;> simp [ih]

/-- The digit of the specification from the place of its range in the table of Rust. -/
theorem digit_at_index (code : Nat) :
    UrlSpec.digit code =
      ((bounds CharScan.DIGITS.val)[(bounds CharScan.DIGITS.val).findIdx (within code)]?).map (code - ·.1) := by
  rw [← find_at_index, digits_table, List.find?_map, Option.map_map]
  rfl

@[step]
theorem digit_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val < last.val) (hl : last.val ≤ input.val.length) :
    CharScan.digit input first last ⦃ o => ∃ code tail,
      UrlSpec.characters (part input first.val last.val) = code :: tail ∧
      match o with
      | none => UrlSpec.digit code = none
      | some (digit, next) => UrlSpec.digit code = some digit.val ∧ first.val < next.val ∧
          next.val ≤ last.val ∧ tail = UrlSpec.characters (part input next.val last.val) ⦄ := by
  unfold CharScan.digit
  step as ⟨code, next, h1, h2, h3⟩
  step as ⟨s, hs⟩
  step as ⟨idx, hidx⟩
  step as ⟨s1, hs1⟩
  have e : s.val = CharScan.DIGITS.val := by simp [hs]
  have e1 : s1.val = CharScan.DIGITS.val := by simp [hs1]
  have hd := digit_at_index code.val
  rw [e] at hidx
  rw [← hidx] at hd
  split
  · have hlt : idx.val < CharScan.DIGITS.val.length := by rw [← e1]; scalar_tac
    have hf : (bounds CharScan.DIGITS.val).findIdx (within code.val) < (bounds CharScan.DIGITS.val).length := by
      rw [← hidx]; simpa [bounds] using hlt
    have hw := List.findIdx_getElem (w := hf)
    step as ⟨low, high, hr⟩
    have hb : (bounds CharScan.DIGITS.val)[idx.val]? = some (low.val, high.val) := by
      rw [bounds, List.getElem?_map, List.getElem?_eq_getElem hlt, ← hr]
      rfl
    have hg := hb
    rw [hidx, List.getElem?_eq_getElem hf] at hg
    rw [Option.some.inj hg] at hw
    simp only [within, decide_eq_true_eq] at hw
    step as ⟨value, hv⟩
    refine ⟨code.val, _, h3, ?_, h1, h2, rfl⟩
    rw [hd, hb]
    simp [hv]
  · simp only [WP.spec_ok]
    refine ⟨code.val, _, h3, ?_⟩
    have : CharScan.DIGITS.val.length ≤ idx.val := by rw [← e1]; scalar_tac
    rw [hd, List.getElem?_eq_none (by simpa [bounds] using this)]
    rfl

end fraktor_config_kernel_domain

-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.WordPort

/-! The IPv6 address and the zone of `fraktor-config-kernel-domain::include` (#3160) against `UrlSpec.Literal`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_kernel_domain
open include.byte_scan include.ipv6_rule

theorem split_none (byte : Nat) (text : List Nat) (h : UrlSpec.splitFirst byte text = none) :
    byte ∉ text := by
  induction text with
  | nil => simp
  | cons head tail ih =>
    unfold UrlSpec.splitFirst at h
    split at h
    · simp at h
    · rename_i hne
      simp only [Option.map_eq_none_iff] at h
      simp [Ne.symm hne, ih h]

theorem split_some (byte : Nat) (text first rest : List Nat)
    (h : UrlSpec.splitFirst byte text = some (first, rest)) : text = first ++ byte :: rest ∧ byte ∉ first := by
  induction text generalizing first with
  | nil => simp [UrlSpec.splitFirst] at h
  | cons head tail ih =>
    unfold UrlSpec.splitFirst at h
    split at h
    · rename_i heq
      obtain ⟨rfl, rfl⟩ := Prod.mk.inj (Option.some.inj h)
      simp [heq]
    · rename_i hne
      obtain ⟨⟨first1, rest1⟩, h1, h2⟩ := Option.map_eq_some_iff.mp h
      obtain ⟨rfl, rfl⟩ := Prod.mk.inj h2
      obtain ⟨rfl, h3⟩ := ih first1 h1
      simp [Ne.symm hne, h3]

/-- The first `byte` of a text is in one place. -/
theorem first_unique (byte : Nat) (first1 rest1 first2 rest2 : List Nat) (h1 : byte ∉ first1)
    (h2 : byte ∉ first2) (h : first1 ++ byte :: rest1 = first2 ++ byte :: rest2) :
    first1 = first2 ∧ rest1 = rest2 := by
  induction first1 generalizing first2 with
  | nil =>
    cases first2 with
    | nil => simpa using h
    | cons head2 tail2 =>
      simp only [List.nil_append, List.cons_append, List.cons.injEq] at h
      exact absurd (h.1 ▸ List.mem_cons_self) h2
  | cons head tail ih =>
    cases first2 with
    | nil =>
      simp only [List.nil_append, List.cons_append, List.cons.injEq] at h
      exact absurd (h.1 ▸ List.mem_cons_self) h1
    | cons head2 tail2 =>
      simp only [List.cons_append, List.cons.injEq, List.mem_cons, not_or] at h h1 h2
      obtain ⟨h3, h4⟩ := ih tail2 h1.2 h2.2 h.2
      simp [h.1, h3, h4]

/-- A numeral has no byte that is no digit. -/
theorem numeral_free (base max byte : Nat) (text : List Nat) (hb : UrlSpec.figure byte = none)
    (h : UrlSpec.Numeral base max text) : byte ∉ text := by
  intro hm
  obtain ⟨value, h1, -⟩ := h.2.1 byte hm
  simp [hb] at h1

theorem octets_free (count : Nat) (text : List Nat) (h : UrlSpec.Octets count text) : 58 ∉ text := by
  induction count generalizing text with
  | zero => exact h.elim
  | succ count ih =>
    cases count with
    | zero => exact numeral_free _ _ 58 text (by decide) h
    | succ count =>
      obtain ⟨first, rest, rfl, h1, h2⟩ := h
      simp [numeral_free _ _ 58 first (by decide) h1, ih rest h2]

/-- A digit has the value of its lowercase form, because no uppercase letter turns into a decimal digit. -/
theorem figure_lower (byte : Nat) : UrlSpec.figure byte =
    if 48 ≤ UrlSpec.lower byte ∧ UrlSpec.lower byte ≤ 57 then some (UrlSpec.lower byte - 48)
    else if 97 ≤ UrlSpec.lower byte ∧ UrlSpec.lower byte ≤ 102 then some (UrlSpec.lower byte - 87)
    else none := by
  unfold UrlSpec.figure UrlSpec.lower
  by_cases h : 65 ≤ byte ∧ byte ≤ 90
  · have h1 : ¬ (48 ≤ byte ∧ byte ≤ 57) := by scalar_tac
    have h2 : ¬ (48 ≤ byte + 32 ∧ byte + 32 ≤ 57) := by scalar_tac
    simp only [h, and_self, ↓reduceIte, h1, h2]
  · simp only [h, ↓reduceIte]

@[step]
theorem figure_spec (byte : Std.U8) :
    Ipv6Rule.figure byte ⦃ r => (r.val < 16 ∧ UrlSpec.figure byte.val = some r.val) ∨
      (r.val = 16 ∧ UrlSpec.figure byte.val = none) ⦄ := by
  unfold Ipv6Rule.figure
  step as ⟨low, h1⟩
  rw [figure_lower, ← h1]
  split
  · simp only [WP.spec_ok, Ipv6Rule.NO_FIGURE]
    have h2 : ¬ (48 ≤ low.val ∧ low.val ≤ 57) := by scalar_tac
    have h3 : ¬ (97 ≤ low.val ∧ low.val ≤ 102) := by scalar_tac
    simp [h2, h3]
  split
  · step as ⟨i, h2⟩
    have h3 : 48 ≤ low.val ∧ low.val ≤ 57 := by scalar_tac
    simp only [h3, and_self, ↓reduceIte, Option.some.injEq]
    left
    constructor <;> scalar_tac
  have h2 : ¬ (48 ≤ low.val ∧ low.val ≤ 57) := by scalar_tac
  simp only [h2, ↓reduceIte]
  split
  · simp only [WP.spec_ok, Ipv6Rule.NO_FIGURE]
    have h3 : ¬ (97 ≤ low.val ∧ low.val ≤ 102) := by scalar_tac
    simp [h3]
  split
  · step as ⟨i, h3⟩
    step as ⟨i1, h4⟩
    step as ⟨i2, h5⟩
    have h6 : 97 ≤ low.val ∧ low.val ≤ 102 := by scalar_tac
    simp only [h6, and_self, ↓reduceIte, Option.some.injEq]
    left
    constructor <;> scalar_tac
  · simp only [WP.spec_ok, Ipv6Rule.NO_FIGURE]
    have h3 : ¬ (97 ≤ low.val ∧ low.val ≤ 102) := by scalar_tac
    simp [h3]

theorem figures_ge (base : Nat) (h : 0 < base) (text : List Nat) (sum : Nat) :
    sum ≤ text.foldl (fun sum byte => sum * base + (UrlSpec.figure byte).getD 0) sum := by
  induction text generalizing sum with
  | nil => simp
  | cons head tail ih =>
    simp only [List.foldl_cons]
    exact Nat.le_trans (Nat.le_trans (Nat.le_mul_of_pos_right sum h) (Nat.le_add_right _ _)) (ih _)

@[step]
theorem is_numeral_loop_spec (input : Slice Std.U8) (last : Std.Usize) (base max : Std.U32)
    (idx : Std.Usize) (sum : Std.U32) (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length)
    (hb : 0 < base.val) (h16 : base.val ≤ 16) (hm : base.val ≤ max.val) (hs : sum.val ≤ max.val) :
    Ipv6Rule.is_numeral_loop input last base max idx sum ⦃ r => r.val ≤ last.val ∧
      (r.val = last.val ↔
        (∀ byte ∈ part input idx.val last.val, ∃ value, UrlSpec.figure byte = some value ∧ value < base.val) ∧
        (part input idx.val last.val).foldl
          (fun sum byte => sum * base.val + (UrlSpec.figure byte).getD 0) sum.val ≤ max.val) ⦄ := by
  unfold Ipv6Rule.is_numeral_loop
  split
  · have hlt : idx.val ≠ last.val := by scalar_tac
    have hc := part_cons input idx.val last.val (by scalar_tac) hl
    step with byte_spec as ⟨i, hi⟩
    rw [← hi] at hc
    rw [hc]
    simp only [List.mem_cons, forall_eq_or_imp, List.foldl_cons]
    step as ⟨digit, hd⟩
    split
    · simp only [WP.spec_ok]
      refine ⟨h, iff_of_false hlt ?_⟩
      rintro ⟨hv, -, -⟩
      rcases hd with ⟨-, h3⟩ | ⟨-, h3⟩
      · simp only [h3, Option.some.injEq, ↓existsAndEq, true_and] at hv
        scalar_tac
      · simp [h3] at hv
    · rename_i hlow
      have hd : UrlSpec.figure i.val = some digit.val := by
        rcases hd with ⟨-, h3⟩ | ⟨h3, -⟩
        · exact h3
        · scalar_tac
      step as ⟨room, h3⟩
      step as ⟨limit, h4⟩
      have hdiv : sum.val ≤ limit.val ↔ sum.val * base.val + digit.val ≤ max.val := by
        rw [h4, Nat.le_div_iff_mul_le hb]
        generalize sum.val * base.val = product
        scalar_tac
      have hge := figures_ge base.val hb (part input (idx.val + 1) last.val)
        (sum.val * base.val + (UrlSpec.figure i.val).getD 0)
      simp only [hd, Option.getD_some, Option.some.injEq] at hge ⊢
      split
      · simp only [WP.spec_ok]
        refine ⟨h, iff_of_false hlt ?_⟩
        rintro ⟨-, -, h5⟩
        have hle := hdiv.mpr (Nat.le_trans hge h5)
        clear hdiv hge h5
        scalar_tac
      · have hle := hdiv.mp (by scalar_tac)
        have hprod : sum.val * base.val ≤ max.val := Nat.le_trans (Nat.le_add_right _ _) hle
        step as ⟨product, h5⟩
        step as ⟨sum1, h6⟩
        step as ⟨idx1, h7⟩
        have hsum : sum1.val = sum.val * base.val + digit.val := by rw [h6, h5]
        step as ⟨r, h8, h9⟩
        refine ⟨h8, ?_⟩
        rw [h9, hsum, h7]
        have hlow : digit.val < base.val := by scalar_tac
        simp [hlow]
  · have : idx.val = last.val := by scalar_tac
    simp only [WP.spec_ok]
    simp [this, part_self, hs]
termination_by last.val - idx.val
decreasing_by scalar_decr_tac

@[step]
theorem is_numeral_spec (input : Slice Std.U8) (first last : Std.Usize) (base max : Std.U32)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length)
    (hb : 0 < base.val) (h16 : base.val ≤ 16) (hm : base.val ≤ max.val) :
    Ipv6Rule.is_numeral input first last base max ⦃ r =>
      (r = true ↔ UrlSpec.Numeral base.val max.val (part input first.val last.val)) ⦄ := by
  unfold Ipv6Rule.is_numeral
  step as ⟨r, h1, h2⟩
  have hn := part_eq_nil input first.val last.val h hl
  unfold UrlSpec.Numeral
  split
  · simp only [WP.spec_ok, decide_eq_true_eq]
    have h3 : r = last ↔ r.val = last.val := by constructor <;> intro <;> scalar_tac
    have h4 : first.val ≠ last.val := by scalar_tac
    simp only [h3, h2, ne_eq, hn, h4, not_false_eq_true, true_and]
  · have h4 : first.val = last.val := by scalar_tac
    simp [h4, part_self]

@[step]
theorem is_octet_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    Ipv6Rule.is_octet input first last ⦃ r =>
      (r = true ↔ UrlSpec.Numeral 10 255 (part input first.val last.val)) ⦄ := by
  unfold Ipv6Rule.is_octet
  step as ⟨r, hr⟩
  simpa using hr

/-- The first dot of a text ends its first octet. -/
theorem octets_more (count : Nat) (text : List Nat) (split : Option (List Nat × List Nat))
    (h : UrlSpec.splitFirst 46 text = split) :
    UrlSpec.Octets (count + 2) text ↔ ∃ first rest, split = some (first, rest) ∧
      UrlSpec.Numeral 10 255 first ∧ UrlSpec.Octets (count + 1) rest := by
  subst h
  constructor
  · rintro ⟨first, rest, rfl, h1, h2⟩
    have hf := numeral_free _ _ 46 first (by decide) h1
    cases hs : UrlSpec.splitFirst 46 (first ++ 46 :: rest) with
    | none => exact absurd (split_none _ _ hs) (by simp)
    | some pair =>
      obtain ⟨h3, h4⟩ := split_some _ _ _ _ hs
      obtain ⟨h5, h6⟩ := first_unique _ _ _ _ _ hf h4 h3
      exact ⟨first, rest, by rw [h5, h6], h1, h2⟩
  · rintro ⟨first, rest, h1, h2, h3⟩
    exact ⟨first, rest, (split_some _ _ _ _ h1).1, h2, h3⟩

@[step]
theorem is_dotted_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    Ipv6Rule.is_dotted input first last ⦃ r =>
      (r = true ↔ UrlSpec.Dotted (part input first.val last.val)) ⦄ := by
  unfold Ipv6Rule.is_dotted UrlSpec.Dotted
  rw [part_length input _ _ hl]
  step as ⟨size, h1⟩
  split
  · rename_i hlong
    simp only [Ipv6Rule.DOTTED_BYTES] at hlong
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    scalar_tac
  rename_i hlong
  simp only [Ipv6Rule.DOTTED_BYTES] at hlong
  have hsize : last.val - first.val ≤ 15 := by scalar_tac
  simp only [hsize, true_and]
  step as ⟨dot1, h2, h3, h4, _⟩
  rw [octets_more 2 _ _ h4]
  split
  · rw [ite_eq_right (by scalar_tac)]
    simp
  rw [ite_eq_left (by scalar_tac)]
  simp only [Option.some.injEq, Prod.mk.injEq, ↓existsAndEq, and_true, exists_eq_left']
  step as ⟨b, hb⟩
  split
  swap
  · simp_all
  rename_i ht
  simp only [hb.mp ht, true_and]
  step as ⟨second, h5⟩
  step as ⟨dot2, h6, h7, h8, _⟩
  rw [← h5, octets_more 1 _ _ h8]
  split
  · rw [ite_eq_right (by scalar_tac)]
    simp
  rw [ite_eq_left (by scalar_tac)]
  simp only [Option.some.injEq, Prod.mk.injEq, ↓existsAndEq, and_true, exists_eq_left']
  step as ⟨b1, hb1⟩
  split
  swap
  · simp_all
  rename_i ht1
  simp only [hb1.mp ht1, true_and]
  step as ⟨third, h9⟩
  step as ⟨dot3, h10, h11, h12, _⟩
  rw [← h9, octets_more 0 _ _ h12]
  split
  swap
  · rw [ite_eq_right (by scalar_tac)]
    simp
  rw [ite_eq_left (by scalar_tac)]
  simp only [Option.some.injEq, Prod.mk.injEq, ↓existsAndEq, and_true, exists_eq_left']
  step as ⟨b2, hb2⟩
  split
  swap
  · simp_all
  rename_i ht2
  simp only [hb2.mp ht2, true_and]
  step as ⟨fourth, h13⟩
  step as ⟨b3, hb3⟩
  rw [hb3, h13]
  rfl

theorem groups_not_nil (dotted : Bool) (count : Nat) (text : List Nat)
    (h : UrlSpec.Groups dotted count text) : text ≠ [] := by
  cases h with
  | one _ h1 => exact h1.1
  | octets _ _ h1 =>
    rintro rfl
    obtain ⟨_, _, h2, -⟩ := h1.2
    simp at h2
  | more => simp

/-- A text without a colon is one part. -/
theorem groups_last (dotted : Bool) (count : Nat) (text : List Nat) (h : 58 ∉ text) :
    UrlSpec.Groups dotted count text ↔
      (count = 1 ∧ UrlSpec.Group text) ∨ (count = 2 ∧ dotted = true ∧ UrlSpec.Dotted text) := by
  constructor
  · intro hg
    cases hg with
    | one _ h1 => exact Or.inl ⟨rfl, h1⟩
    | octets _ h1 h2 => exact Or.inr ⟨rfl, h1, h2⟩
    | more => simp at h
  · rintro (⟨rfl, h1⟩ | ⟨rfl, h1, h2⟩)
    · exact .one _ h1
    · exact .octets _ h1 h2

/-- The first colon ends the first group. -/
theorem groups_more (dotted : Bool) (count : Nat) (first rest : List Nat) (h : 58 ∉ first) :
    UrlSpec.Groups dotted count (first ++ 58 :: rest) ↔
      ∃ others, count = others + 1 ∧ UrlSpec.Group first ∧ UrlSpec.Groups dotted others rest := by
  constructor
  · intro hg
    generalize ht : first ++ 58 :: rest = text at hg
    cases hg with
    | one _ h1 => exact absurd (numeral_free _ _ 58 text (by decide) h1) (by simp [← ht])
    | octets _ _ h1 => exact absurd (octets_free _ _ h1.2) (by simp [← ht])
    | more others first1 rest1 h1 h2 =>
      obtain ⟨rfl, rfl⟩ := first_unique _ _ _ _ _ h (numeral_free _ _ 58 first1 (by decide) h1) ht
      exact ⟨others, rfl, h1, h2⟩
  · rintro ⟨others, rfl, h1, h2⟩
    exact .more _ _ _ h1 h2

/-- Groups follow every colon. -/
theorem groups_after (dotted : Bool) (count : Nat) (text : List Nat) (h : UrlSpec.Groups dotted count text) :
    ∀ first rest, text = first ++ 58 :: rest → ∃ others, UrlSpec.Groups dotted others rest := by
  induction h with
  | one text h1 =>
    rintro first rest rfl
    exact absurd (numeral_free _ _ 58 _ (by decide) h1) (by simp)
  | octets text _ h1 =>
    rintro first rest rfl
    exact absurd (octets_free _ _ h1.2) (by simp)
  | more count first1 rest1 h1 h2 ih =>
    intro first rest heq
    have hf := numeral_free _ _ 58 first1 (by decide) h1
    rcases List.append_eq_append_iff.mp heq with ⟨c, h3, h4⟩ | ⟨c, h3, h4⟩
    · cases c with
      | nil => simp only [List.nil_append, List.cons.injEq, true_and] at h4; exact ⟨_, h4 ▸ h2⟩
      | cons head tail =>
        simp only [List.cons_append, List.cons.injEq] at h4
        exact ih tail rest h4.2
    · cases c with
      | nil => simp only [List.nil_append, List.cons.injEq, true_and] at h4; exact ⟨_, h4 ▸ h2⟩
      | cons head tail =>
        simp only [List.cons_append, List.cons.injEq] at h4
        simp [h3, ← h4.1] at hf

/-- Groups have no `::`. -/
theorem groups_no_gap (dotted : Bool) (count : Nat) (first rest : List Nat) :
    ¬ UrlSpec.Groups dotted count (first ++ 58 :: 58 :: rest) := by
  intro h
  obtain ⟨others, h1⟩ := groups_after _ _ _ h first (58 :: rest) rfl
  obtain ⟨_, -, h2, -⟩ := (groups_more dotted others [] rest (by simp)).mp h1
  exact h2.1 rfl

/-- Groups do not end in a colon. -/
theorem groups_no_colon_last (dotted : Bool) (count : Nat) (first : List Nat) :
    ¬ UrlSpec.Groups dotted count (first ++ [58]) := by
  intro h
  obtain ⟨others, h1⟩ := groups_after _ _ _ h first [] rfl
  exact groups_not_nil _ _ _ h1 rfl

@[step]
theorem last_groups_spec (input : Slice Std.U8) (first last : Std.Usize) (dotted : Bool)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length)
    (hc : 58 ∉ part input first.val last.val) :
    Ipv6Rule.last_groups input first last dotted ⦃ r => r.val ≤ 9 ∧ ∀ count, count ≤ 8 →
      (r.val = count ↔ UrlSpec.Groups dotted count (part input first.val last.val)) ⦄ := by
  unfold Ipv6Rule.last_groups
  simp only [groups_last dotted _ _ hc]
  have hexclusive : UrlSpec.Group (part input first.val last.val) →
      ¬ UrlSpec.Dotted (part input first.val last.val) := by
    rintro h1 ⟨-, _, _, h2, -⟩
    exact absurd (numeral_free _ _ 46 _ (by decide) h1) (by rw [h2]; simp)
  step as ⟨b, hb⟩
  have hb : b = true ↔ UrlSpec.Group (part input first.val last.val) := by simpa [UrlSpec.Group] using hb
  split
  · rename_i ht
    simp only [WP.spec_ok]
    simp [hb.mp ht, hexclusive (hb.mp ht), eq_comm]
  · rename_i hf
    have hno : ¬ UrlSpec.Group (part input first.val last.val) := fun hp => hf (hb.mpr hp)
    split
    · rename_i hd
      step as ⟨b1, hb1⟩
      split
      · rename_i ht
        simp only [WP.spec_ok]
        simp [hno, hd, hb1.mp ht, eq_comm]
      · rename_i hf1
        have hno1 : ¬ UrlSpec.Dotted (part input first.val last.val) := fun hp => hf1 (hb1.mpr hp)
        simp only [WP.spec_ok, Ipv6Rule.NO_GROUPS]
        exact ⟨by simp, fun count hcount => iff_of_false (by scalar_tac) (by simp [hno, hno1])⟩
    · rename_i hd
      simp only [WP.spec_ok, Ipv6Rule.NO_GROUPS]
      exact ⟨by simp, fun count hcount => iff_of_false (by scalar_tac) (by simp [hno, hd])⟩

@[step]
theorem groups_loop_spec (input : Slice Std.U8) (last : Std.Usize) (dotted : Bool) (idx : Std.Usize)
    (count : Std.U32) (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) (hn : count.val ≤ 9) :
    Ipv6Rule.groups_loop input last dotted idx count ⦃ r => r.val ≤ 17 ∧ ∀ total, total ≤ 8 →
      (r.val = total ↔ ∃ others, total = count.val + others ∧
        UrlSpec.Groups dotted others (part input idx.val last.val)) ⦄ := by
  unfold Ipv6Rule.groups_loop
  simp only [Ipv6Rule.NO_GROUPS]
  split
  · step as ⟨colon, h1, h2, h3, _⟩
    split
    · rename_i heq
      rw [ite_eq_right (by scalar_tac)] at h3
      step as ⟨i, h4, h5⟩
      · exact split_none _ _ h3
      step as ⟨r, h6⟩
      refine ⟨by scalar_tac, fun total ht => ?_⟩
      constructor
      · intro h7
        exact ⟨i.val, by scalar_tac, (h5 i.val (by scalar_tac)).mp rfl⟩
      · rintro ⟨others, h7, h8⟩
        have := (h5 others (by scalar_tac)).mpr h8
        scalar_tac
    · rw [ite_eq_left (by scalar_tac)] at h3
      obtain ⟨h4, h5⟩ := split_some _ _ _ _ h3
      step as ⟨b, hb⟩
      have hb : b = true ↔ UrlSpec.Group (part input idx.val colon.val) := by simpa [UrlSpec.Group] using hb
      rw [h4]
      have hmore := fun others => groups_more dotted others _ (part input (colon.val + 1) last.val) h5
      simp only [hmore]
      split
      · rename_i ht
        have hgroup := hb.mp ht
        step as ⟨count1, h6⟩
        step as ⟨idx1, h7⟩
        step as ⟨r, h8, h9⟩
        refine ⟨h8, fun total ht => ?_⟩
        rw [h9 total ht, h7, h6]
        constructor
        · rintro ⟨others, h10, h11⟩
          exact ⟨others + 1, by scalar_tac, others, rfl, hgroup, h11⟩
        · rintro ⟨_, h10, others, rfl, -, h11⟩
          exact ⟨others, by scalar_tac, h11⟩
      · rename_i hf
        have hno : ¬ UrlSpec.Group (part input idx.val colon.val) := fun hp => hf (hb.mpr hp)
        step as ⟨idx1, h7⟩
        step as ⟨r, h8, h9⟩
        refine ⟨h8, fun total ht => iff_of_false (fun heq => ?_) ?_⟩
        · obtain ⟨others, h10, -⟩ := (h9 total ht).mp heq
          scalar_tac
        · rintro ⟨_, -, _, -, hgroup, -⟩
          exact hno hgroup
  · simp only [WP.spec_ok]
    refine ⟨by scalar_tac, fun total ht => iff_of_false (by scalar_tac) ?_⟩
    rintro ⟨others, h1, -⟩
    scalar_tac
termination_by last.val - idx.val
decreasing_by all_goals scalar_decr_tac

@[step]
theorem groups_spec (input : Slice Std.U8) (first last : Std.Usize) (dotted : Bool)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    Ipv6Rule.groups input first last dotted ⦃ r => r.val ≤ 17 ∧ ∀ total, total ≤ 8 →
      (r.val = total ↔ UrlSpec.Side dotted total (part input first.val last.val)) ⦄ := by
  unfold Ipv6Rule.groups UrlSpec.Side
  split
  · rename_i heq
    simp only [WP.spec_ok]
    refine ⟨by simp, fun total _ => ?_⟩
    have hno : ¬ UrlSpec.Groups dotted total [] := fun hp => groups_not_nil _ _ _ hp rfl
    simp [heq, part_self, hno, eq_comm]
  · have hne : part input first.val last.val ≠ [] := by
      rw [ne_eq, part_eq_nil input _ _ h hl]
      scalar_tac
    step as ⟨r, h1, h2⟩
    refine ⟨h1, fun total ht => ?_⟩
    rw [h2 total ht]
    simp [hne]

@[step]
theorem gap_loop_spec (input : Slice Std.U8) (last idx : Std.Usize)
    (h : idx.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    Ipv6Rule.gap_loop input last idx ⦃ r => idx.val ≤ r.val ∧ r.val ≤ last.val ∧
      (2 ≤ last.val - r.val → part input idx.val last.val =
        part input idx.val r.val ++ 58 :: 58 :: part input (r.val + 2) last.val) ∧
      ∀ left right, part input idx.val last.val = left ++ 58 :: 58 :: right →
        2 ≤ last.val - r.val ∧ r.val - idx.val ≤ left.length ⦄ := by
  unfold Ipv6Rule.gap_loop
  step as ⟨i, h1⟩
  split
  · have hc := part_cons input idx.val last.val (by scalar_tac) hl
    have hc2 := part_cons input (idx.val + 1) last.val (by scalar_tac) hl
    have next : ∀ idx1 : Std.Usize, idx1.val = idx.val + 1 →
        ¬ ((input.val[idx.val]!).val = 58 ∧ (input.val[idx.val + 1]!).val = 58) →
        ∀ r : Std.Usize, idx1.val ≤ r.val → r.val ≤ last.val →
        (2 ≤ last.val - r.val → part input idx1.val last.val =
          part input idx1.val r.val ++ 58 :: 58 :: part input (r.val + 2) last.val) →
        (∀ left right, part input idx1.val last.val = left ++ 58 :: 58 :: right →
          2 ≤ last.val - r.val ∧ r.val - idx1.val ≤ left.length) →
        idx.val ≤ r.val ∧ r.val ≤ last.val ∧
        (2 ≤ last.val - r.val → part input idx.val last.val =
          part input idx.val r.val ++ 58 :: 58 :: part input (r.val + 2) last.val) ∧
        ∀ left right, part input idx.val last.val = left ++ 58 :: 58 :: right →
          2 ≤ last.val - r.val ∧ r.val - idx.val ≤ left.length := by
      intro idx1 h2 hno r h3 h4 h5 h6
      refine ⟨by scalar_tac, h4, fun h7 => ?_, fun left right heq => ?_⟩
      · rw [hc, ← h2, h5 h7, part_cons input idx.val r.val (by scalar_tac) (by scalar_tac), h2]
        rfl
      · cases left with
        | nil =>
          rw [hc, hc2] at heq
          simp only [List.nil_append, List.cons.injEq] at heq
          exact absurd ⟨heq.1, heq.2.1⟩ hno
        | cons head tail =>
          rw [hc, ← h2] at heq
          simp only [List.cons_append, List.cons.injEq] at heq
          obtain ⟨h7, h8⟩ := h6 tail right heq.2
          exact ⟨h7, by simp only [List.length_cons]; scalar_tac⟩
    step with byte_spec as ⟨i1, h2⟩
    split
    · rename_i h58
      have hv : i1.val = 58 := by simp [h58]
      step as ⟨i2, h3⟩
      step with byte_spec as ⟨i3, h4⟩
      rw [h3] at h4
      split
      · rename_i h58b
        have hv3 : i3.val = 58 := by simp [h58b]
        simp only [WP.spec_ok]
        refine ⟨Nat.le_refl _, h, fun _ => ?_, fun _ _ _ => ⟨by scalar_tac, by simp⟩⟩
        rw [hc, hc2, ← h2, ← h4, hv, hv3, part_self]
        rfl
      · rename_i h58b
        have hv3 : i3.val ≠ 58 := by scalar_tac
        step as ⟨r, h5, h6, h7, h8⟩
        exact next i2 h3 (fun hp => hv3 (h4.trans hp.2)) r h5 h6 h7 h8
    · rename_i h58
      have hv : i1.val ≠ 58 := by scalar_tac
      step as ⟨i2, h3⟩
      step as ⟨r, h5, h6, h7, h8⟩
      exact next i2 h3 (fun hp => hv (h2.trans hp.1)) r h5 h6 h7 h8
  · simp only [WP.spec_ok]
    refine ⟨Nat.le_refl _, h, fun _ => by scalar_tac, fun left right heq => ?_⟩
    have := congrArg List.length heq
    rw [part_length input _ _ hl] at this
    simp only [List.length_append, List.length_cons] at this
    scalar_tac
termination_by last.val - idx.val
decreasing_by all_goals scalar_decr_tac

/-- Of a text with an address the first `::` is the only one. -/
theorem gap_unique (dotted : Bool) (count : Nat) (left1 right1 left2 right2 : List Nat)
    (h : left1 ++ 58 :: 58 :: right1 = left2 ++ 58 :: 58 :: right2) (hlen : left1.length ≤ left2.length)
    (hside : UrlSpec.Side dotted count left2) : left1 = left2 ∧ right1 = right2 := by
  have none : ∀ rest, left2 ≠ left1 ++ 58 :: rest ∨ (rest ≠ [] ∧ rest.head? ≠ some 58) := by
    intro rest
    by_cases heq : left2 = left1 ++ 58 :: rest
    swap
    · exact Or.inl heq
    right
    rcases hside with ⟨h1, -⟩ | h1
    · simp [heq] at h1
    · constructor
      · rintro rfl
        exact groups_no_colon_last _ _ _ (heq ▸ h1)
      · intro h2
        obtain ⟨tail, rfl⟩ := List.head?_eq_some_iff.mp h2
        exact groups_no_gap _ _ _ _ (heq ▸ h1)
  rcases List.append_eq_append_iff.mp h with ⟨c, h1, h2⟩ | ⟨c, h1, h2⟩
  · cases c with
    | nil => simp_all
    | cons head tail =>
      simp only [List.cons_append, List.cons.injEq] at h2
      obtain ⟨rfl, h2⟩ := h2
      rcases none tail with h3 | ⟨h3, h4⟩
      · exact absurd h1 h3
      · cases tail with
        | nil => exact absurd rfl h3
        | cons head2 tail2 =>
          simp only [List.cons_append, List.cons.injEq] at h2
          simp [← h2.1] at h4
  · have : c = [] := by
      rw [h1, List.length_append] at hlen
      exact List.length_eq_zero_iff.mp (by scalar_tac)
    subst this
    simp_all

@[step]
theorem is_address_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    Ipv6Rule.is_address input first last ⦃ r =>
      (r = true ↔ UrlSpec.Address (part input first.val last.val)) ⦄ := by
  unfold Ipv6Rule.is_address UrlSpec.Address
  step as ⟨gap, h1, h2, h3, h4⟩
  step as ⟨i, h5⟩
  simp only [Ipv6Rule.GROUPS]
  split
  · step as ⟨i1, h6, h7⟩
    have hno : ¬ ∃ left right before after, part input first.val last.val = left ++ 58 :: 58 :: right ∧
        UrlSpec.Side false before left ∧ UrlSpec.Side true after right ∧ before + after ≤ 7 := by
      rintro ⟨left, right, _, _, h8, -⟩
      have := (h4 left right h8).1
      scalar_tac
    have h8 := h7 8 (Nat.le_refl _)
    simp only [UrlSpec.Side, Nat.reduceEqDiff, and_false, false_or] at h8
    simp only [hno, or_false, decide_eq_true_eq, ← h8]
    constructor <;> intro <;> scalar_tac
  · have h3 := h3 (by scalar_tac)
    step as ⟨before, h6, h7⟩
    step as ⟨second, h8⟩
    step as ⟨after, h9, h10⟩
    step as ⟨sum, h11⟩
    rw [h8] at h10
    simp only [decide_eq_true_eq]
    constructor
    · intro hlt
      right
      exact ⟨_, _, before.val, after.val, h3, (h7 _ (by scalar_tac)).mp rfl, (h10 _ (by scalar_tac)).mp rfl,
        by scalar_tac⟩
    · rintro (h12 | ⟨left, right, before1, after1, h12, h13, h14, h15⟩)
      · rw [h3] at h12
        exact absurd h12 (groups_no_gap _ _ _ _)
      · have hlen := (h4 left right h12).2
        rw [← part_length input first.val gap.val (by scalar_tac)] at hlen
        obtain ⟨h16, h17⟩ := gap_unique _ _ _ _ _ _ (h3.symm.trans h12) hlen h13
        have h18 := (h7 before1 (by scalar_tac)).mpr (h16 ▸ h13)
        have h19 := (h10 after1 (by scalar_tac)).mpr (h17 ▸ h14)
        scalar_tac

@[step]
theorem is_zone_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    Ipv6Rule.is_zone input first last ⦃ r =>
      (r = true ↔ UrlSpec.Zone (part input first.val last.val)) ⦄ := by
  unfold Ipv6Rule.is_zone UrlSpec.Zone
  rw [ne_eq, part_eq_nil input _ _ h hl]
  split
  · have hne : ¬ first.val = last.val := by scalar_tac
    simp only [hne, not_false_eq_true, true_and]
    step as ⟨b, hb⟩
    split
    · rename_i ht
      have hplain := hb.mp ht
      step as ⟨i, h1, h2, _, h3⟩
      rw [← found_iff input first.val last.val i.val 91 h1 h2 hl h3]
      rw [and_iff_right hplain, decide_eq_true_eq]
      constructor <;> intro <;> scalar_tac
    · rename_i hf
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      exact fun hp => hf (hb.mpr hp.1)
  · have heq : first.val = last.val := by scalar_tac
    simp [heq]

/-- For every byte string `Ipv6Rule::is_literal` ends without a panic, and takes exactly the addresses of
`UrlSpec.Literal`. -/
@[step]
theorem is_literal_spec (input : Slice Std.U8) (first last : Std.Usize)
    (h : first.val ≤ last.val) (hl : last.val ≤ input.val.length) :
    Ipv6Rule.is_literal input first last ⦃ r =>
      (r = true ↔ UrlSpec.Literal (part input first.val last.val)) ⦄ := by
  unfold Ipv6Rule.is_literal UrlSpec.Literal
  step as ⟨percent, h1, h2, h3, _⟩
  rw [h3]
  step as ⟨b, hb⟩
  split
  · rename_i ht
    split
    · rename_i heq
      rw [ite_eq_right (by scalar_tac)]
      simpa [← heq] using hb.mp ht
    · rw [ite_eq_left (by scalar_tac)]
      step as ⟨i, h4⟩
      step as ⟨b1, hb1⟩
      rw [hb1, h4]
      simp [hb.mp ht]
  · rename_i hf
    have hno := fun hp => hf (hb.mpr hp)
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    by_cases heq : percent.val < last.val
    · rw [ite_eq_left heq]
      exact fun hp => hno hp.1
    · have : percent.val = last.val := by scalar_tac
      rw [ite_eq_right heq]
      rwa [this] at hno

end fraktor_config_kernel_domain

-- SPDX-License-Identifier: Apache-2.0
import ConfigLiteral.Proofs

/-! Rendered key order (#1024). Apache Pekko v2.0.0 delegates rendering to config 1.4.9
(`actor/src/main/scala/org/apache/pekko/util/Helpers.scala:192`, `project/Dependencies.scala:63`).
Its `config/src/test/scala/com/typesafe/config/impl/ConfigValueTest.scala:984-988` puts
decimal keys in numeric order before text, including a number beyond machine precision.
For the pure projection in `docs/design/config-forward-specs.md:61,100`, we specify value by
base-ten place weights and text by lexicographic byte order.

Proof outline: scanning accepts exactly nonempty ASCII digit strings. Removing leading zeros
preserves their natural number value, including zero whose significant suffix is empty.
An n-digit suffix is less than 10^n, so the first unequal place decides equal-width numbers,
and any longer significant numeral is larger. The byte loop realizes lexicographic order. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain.RenderOrder
open literal.number_shape literal.render_key

def Digits (xs : List Std.U8) : Prop := ∀ b ∈ xs, 48 ≤ b.val ∧ b.val ≤ 57

def Numeric (xs : List Std.U8) : Prop := xs ≠ [] ∧ Digits xs

/-- A decimal positional expansion in unbounded natural numbers. -/
def decimal : List Std.U8 → Nat
  | [] => 0
  | b :: bs => (b.val - 48) * 10 ^ bs.length + decimal bs

def textOrder := List.compareLex (fun (a b : Std.U8) => compare a.val b.val)

open Classical in
noncomputable def keyOrder (xs ys : List Std.U8) : Ordering :=
  if Numeric xs then
    if Numeric ys then compare (decimal xs) (decimal ys) else .lt
  else if Numeric ys then .gt else textOrder xs ys

private theorem digits_cons {b : Std.U8} {bs : List Std.U8} :
    Digits (b :: bs) ↔ (48 ≤ b.val ∧ b.val ≤ 57) ∧ Digits bs := by
  simp [Digits]

private theorem decimal_bound (xs : List Std.U8) (hx : Digits xs) : decimal xs < 10 ^ xs.length := by
  induction xs with
  | nil => decide
  | cons b bs ih =>
    obtain ⟨⟨_, hb⟩, ht⟩ := digits_cons.mp hx
    rw [decimal, List.length_cons, Nat.pow_succ, Nat.mul_comm _ 10]
    calc
      _ < (b.val - 48 + 1) * 10 ^ bs.length := by
        rw [Nat.succ_mul]
        exact Nat.add_lt_add_left (ih ht) _
      _ ≤ _ := Nat.mul_le_mul_right _ (by scalar_tac)

private theorem higher_place {a b : Std.U8} {xs ys : List Std.U8} (hlen : xs.length = ys.length)
    (hx : Digits (a :: xs)) (h : a.val < b.val) :
    decimal (a :: xs) < decimal (b :: ys) := by
  obtain ⟨⟨ha, _⟩, ht⟩ := digits_cons.mp hx
  rw [decimal, decimal, ← hlen]
  calc
    _ < (a.val - 48 + 1) * 10 ^ xs.length := by
      rw [Nat.succ_mul]
      exact Nat.add_lt_add_left (decimal_bound xs ht) _
    _ ≤ (b.val - 48) * 10 ^ xs.length := Nat.mul_le_mul_right _ (Nat.sub_lt_sub_right ha h)
    _ ≤ _ := Nat.le_add_right _ _

private theorem equal_width (xs ys : List Std.U8) (hx : Digits xs) (hy : Digits ys)
    (hlen : xs.length = ys.length) : textOrder xs ys = compare (decimal xs) (decimal ys) := by
  induction xs generalizing ys with
  | nil =>
    cases ys with
    | nil => rfl
    | cons => simp at hlen
  | cons a xs ih =>
    cases ys with
    | nil => simp at hlen
    | cons b ys =>
      have ht := Nat.succ.inj hlen
      rw [textOrder, List.compareLex_cons_cons]
      change (compare a.val b.val).then (textOrder xs ys) = _
      cases h : compare a.val b.val with
      | lt => exact (Nat.compare_eq_lt.mpr (higher_place ht hx (Nat.compare_eq_lt.mp h))).symm
      | gt => exact (Nat.compare_eq_gt.mpr (higher_place ht.symm hy (Nat.compare_eq_gt.mp h))).symm
      | eq =>
        change textOrder xs ys = _
        rw [ih ys (digits_cons.mp hx).2 (digits_cons.mp hy).2 ht, decimal, decimal,
          Nat.compare_eq_eq.mp h, ht]
        cases hc : compare (decimal xs) (decimal ys) with
        | lt => exact (Nat.compare_eq_lt.mpr (Nat.add_lt_add_left (Nat.compare_eq_lt.mp hc) _)).symm
        | gt => exact (Nat.compare_eq_gt.mpr (Nat.add_lt_add_left (Nat.compare_eq_gt.mp hc) _)).symm
        | eq => exact (Nat.compare_eq_eq.mpr (by rw [Nat.compare_eq_eq.mp hc])).symm

/-- Zero has no significant digits. Any other numeral starts at a nonzero digit. -/
def Significant : List Std.U8 → Prop
  | [] => True
  | b :: _ => b ≠ 48#u8

private theorem shorter {xs ys : List Std.U8} (hx : Digits xs) (hy : Digits ys)
    (hs : Significant ys) (hlen : xs.length < ys.length) : decimal xs < decimal ys := by
  cases ys with
  | nil => simp at hlen
  | cons b ys =>
    have hb := (digits_cons.mp hy).1.1
    have hn : b.val ≠ 48 := fun h => hs (UScalar.eq_of_val_eq h)
    rw [decimal]
    calc
      _ < 10 ^ xs.length := decimal_bound xs hx
      _ ≤ 10 ^ ys.length := Nat.pow_le_pow_right (by decide) (Nat.le_of_lt_succ hlen)
      _ ≤ (b.val - 48) * 10 ^ ys.length := Nat.le_mul_of_pos_left _ (by scalar_tac)
      _ ≤ _ := Nat.le_add_right _ _

private theorem next_index {s : Slice Std.U8} {i : Std.Usize} (h : i.val < s.val.length) :
    ∃ j : Std.Usize, i + 1#usize = ok j ∧ j.val = i.val + 1 :=
  ok_of_spec (Std.Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))

private theorem scan_digits (s : Slice Std.U8) :
    ∀ (n : Nat) (i : Std.Usize), i.val + n = s.val.length →
      ∃ j, NumberShape.scan_digits_loop s i = ok j ∧
        (j = Slice.len s ↔ Digits (s.val.drop i.val)) := by
  intro n
  induction n with
  | zero =>
    intro i hi
    have he : i = Slice.len s := by scalar_tac
    rw [NumberShape.scan_digits_loop]
    refine ⟨i, ?_, ?_⟩
    · simp [he]
    · simp [he, Digits]
  | succ n ih =>
    intro i hi
    have h : i.val < s.val.length := by scalar_tac
    have hlt : i < Slice.len s := by scalar_tac
    obtain ⟨r, hr, hd⟩ := is_ascii_digit_spec (s.val[i.val]'h)
    rw [NumberShape.scan_digits_loop, List.drop_eq_getElem_cons h, digits_cons, ← hd]
    simp only [hlt, ↓reduceIte, idx_ok_nat s i _ rfl h, bind_ok, hr]
    cases r with
    | false =>
      have hne : i ≠ Slice.len s := by scalar_tac
      exact ⟨i, rfl, by simp [hne]⟩
    | true =>
      obtain ⟨j, hj, hjv⟩ := next_index h
      simpa only [↓reduceIte, hj, bind_ok, true_and, hjv] using ih j (by scalar_tac)

private theorem skip_zeros (s : Slice Std.U8) :
    ∀ (n : Nat) (i : Std.Usize), i.val + n = s.val.length →
      ∃ j, RenderKey.number_start_loop s i = ok j ∧ j.val ≤ s.val.length ∧
        Significant (s.val.drop j.val) ∧ decimal (s.val.drop j.val) = decimal (s.val.drop i.val) := by
  intro n
  induction n with
  | zero =>
    intro i hi
    have he : i.val = s.val.length := by scalar_tac
    have hn : ¬ i < Slice.len s := by scalar_tac
    rw [RenderKey.number_start_loop]
    exact ⟨i, by simp [hn], he.le, by simp [he, Significant], rfl⟩
  | succ n ih =>
    intro i hi
    have h : i.val < s.val.length := by scalar_tac
    have hlt : i < Slice.len s := by scalar_tac
    rw [RenderKey.number_start_loop]
    simp only [hlt, ↓reduceIte, idx_ok_nat s i _ rfl h, bind_ok]
    split
    · rename_i hz
      obtain ⟨j, hj, hjv⟩ := next_index h
      obtain ⟨k, hk, hkv, hsig, hdec⟩ := ih j (by scalar_tac)
      refine ⟨k, by simp [hj, hk], hkv, hsig, ?_⟩
      rw [hdec, hjv, List.drop_eq_getElem_cons h, hz, decimal]
      simp
    · rename_i hn
      exact ⟨i, rfl, h.le, by rw [List.drop_eq_getElem_cons h]; exact hn, rfl⟩

/-- Exactly the nonempty digit strings have a numeric value. The returned suffix represents
that same value and has no leading zero. -/
theorem number_start_spec (s : Slice Std.U8) :
    ∃ r, RenderKey.number_start s = ok r ∧
      match r with
      | none => ¬ Numeric s.val
      | some i => Numeric s.val ∧ i.val ≤ s.val.length ∧ Significant (s.val.drop i.val) ∧
          decimal (s.val.drop i.val) = decimal s.val := by
  rw [RenderKey.number_start]
  split
  · rename_i h
    have he : s.val = [] := List.length_eq_zero_iff.mp (by scalar_tac)
    exact ⟨none, rfl, by simp [Numeric, he]⟩
  · rename_i h
    have hn : s.val ≠ [] := by
      intro he
      have : s.val.length = 0 := by simp [he]
      scalar_tac
    obtain ⟨j, hj, hd⟩ := scan_digits s s.val.length 0#usize (by scalar_tac)
    simp only [show (0#usize).val = 0 by rfl, List.drop_zero] at hd
    simp only [NumberShape.scan_digits, hj, bind_ok, bne_iff_ne]
    split
    · rename_i hne
      exact ⟨none, rfl, fun hx => hne (hd.mpr hx.2)⟩
    · rename_i heq
      obtain ⟨k, hk, hkv, hsig, hdec⟩ := skip_zeros s s.val.length 0#usize (by scalar_tac)
      refine ⟨some k, by simp [hk], ⟨hn, hd.mp (not_not.mp heq)⟩, hkv, hsig, ?_⟩
      simpa using hdec

private theorem remaining {s : Slice Std.U8} {i : Std.Usize} (hi : i.val ≤ s.val.length) :
    ∃ n : Std.Usize, Slice.len s - i = ok n ∧ n.val = (s.val.drop i.val).length := by
  obtain ⟨n, hn, hnv, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len s) (y := i) (by scalar_tac))
  exact ⟨n, hn, by rw [List.length_drop]; exact hnv⟩

private theorem at_end (xs ys : List Std.U8) (h : xs = [] ∨ ys = []) :
    compare xs.length ys.length = textOrder xs ys := by
  rcases h with rfl | rfl
  · cases ys <;> rfl
  · cases xs <;> rfl

private theorem byte_cmp (a b : Std.U8) : core.cmp.impls.OrdU8.cmp a b = compare a.val b.val := rfl

private theorem compare_bytes (x y : Slice Std.U8) :
    ∀ (n : Nat) (i j : Std.Usize), i.val + n = x.val.length → j.val ≤ y.val.length →
      RenderKey.compare_bytes_loop x i y j = ok (textOrder (x.val.drop i.val) (y.val.drop j.val)) := by
  intro n
  induction n with
  | zero =>
    intro i j hi hj
    have hn : ¬ i < Slice.len x := by scalar_tac
    obtain ⟨a, ha, hav⟩ := remaining (s := x) (i := i) (by scalar_tac)
    obtain ⟨b, hb, hbv⟩ := remaining hj
    rw [RenderKey.compare_bytes_loop]
    simp only [hn, ↓reduceIte, ha, hb, bind_ok]
    change ok (compare a.val b.val) = _
    rw [hav, hbv, at_end _ _ (.inl (by rw [show i.val = x.val.length by scalar_tac, List.drop_length]))]
  | succ n ih =>
    intro i j hi hj
    have hx : i.val < x.val.length := by scalar_tac
    have hlt : i < Slice.len x := by scalar_tac
    rw [RenderKey.compare_bytes_loop]
    simp only [hlt, ↓reduceIte]
    split
    · rename_i hy
      have hy' : j.val < y.val.length := by scalar_tac
      simp only [idx_ok_nat x i _ rfl hx, idx_ok_nat y j _ rfl hy', bind_ok, lift]
      rw [List.drop_eq_getElem_cons hx, List.drop_eq_getElem_cons hy', textOrder, List.compareLex_cons_cons]
      rw [byte_cmp]
      cases compare (x.val[i.val]'hx).val (y.val[j.val]'hy').val with
      | lt | gt => rfl
      | eq =>
        obtain ⟨i', hi', hiv⟩ := next_index hx
        obtain ⟨j', hj', hjv⟩ := next_index hy'
        have hrec := ih i' j' (by scalar_tac) (by scalar_tac)
        rw [hiv, hjv] at hrec
        simp only [hi', hj', bind_ok]
        exact hrec
    · rename_i hn
      obtain ⟨a, ha, hav⟩ := remaining hx.le
      obtain ⟨b, hb, hbv⟩ := remaining hj
      simp only [ha, hb, bind_ok]
      change ok (compare a.val b.val) = _
      rw [hav, hbv, at_end _ _ (.inr (by rw [show j.val = y.val.length by scalar_tac, List.drop_length]))]

private theorem digits_drop {xs : List Std.U8} (h : Digits xs) (i : Nat) : Digits (xs.drop i) :=
  fun b hb => h b (List.mem_of_mem_drop hb)

private theorem compare_suffixes (x y : Slice Std.U8) {i j : Std.Usize}
    (hi : i.val ≤ x.val.length) (hj : j.val ≤ y.val.length) :
    RenderKey.compare_bytes x i y j = ok (textOrder (x.val.drop i.val) (y.val.drop j.val)) :=
  compare_bytes x y (x.val.length - i.val) i j (Nat.add_sub_of_le hi) hj

/-- On every pair of byte slices, including empty keys, rendering compares numbers by their
unbounded decimal values, places numbers before text, and compares text lexicographically. -/
theorem compare_spec (x y : Slice Std.U8) :
    RenderKey.compare x y = ok (keyOrder x.val y.val) := by
  obtain ⟨a, ha, hx⟩ := number_start_spec x
  obtain ⟨b, hb, hy⟩ := number_start_spec y
  simp only [RenderKey.compare, ha, hb, bind_ok, keyOrder]
  cases a <;> cases b
  · change ¬ Numeric x.val at hx
    change ¬ Numeric y.val at hy
    simp only [hx, hy, ↓reduceIte]
    exact compare_suffixes x y (i := 0#usize) (j := 0#usize) (by scalar_tac) (by scalar_tac)
  · change ¬ Numeric x.val at hx
    obtain ⟨hny, _⟩ := hy
    simp [hx, hny]
  · change ¬ Numeric y.val at hy
    obtain ⟨hnx, _⟩ := hx
    simp [hnx, hy]
  · rename_i i j
    obtain ⟨hnx, hi, hsx, hvx⟩ := hx
    obtain ⟨hny, hj, hsy, hvy⟩ := hy
    have hdx := digits_drop hnx.2 i.val
    have hdy := digits_drop hny.2 j.val
    obtain ⟨m, hm, hmv⟩ := remaining hi
    obtain ⟨n, hn, hnv⟩ := remaining hj
    simp only [hnx, hny, ↓reduceIte, hm, hn, bind_ok, lift, compare_suffixes x y hi hj, ← hvx, ← hvy]
    have hc : core.cmp.impls.OrdUsize.cmp m n =
        compare (x.val.drop i.val).length (y.val.drop j.val).length := by
      rw [← hmv, ← hnv]
    rw [hc]
    cases h : compare (x.val.drop i.val).length (y.val.drop j.val).length with
    | lt => rw [Nat.compare_eq_lt.mpr (shorter hdx hdy hsy (Nat.compare_eq_lt.mp h))]
    | gt => rw [Nat.compare_eq_gt.mpr (shorter hdy hdx hsx (Nat.compare_eq_gt.mp h))]
    | eq => rw [equal_width _ _ hdx hdy (Nat.compare_eq_eq.mp h)]

end fraktor_config_domain.RenderOrder

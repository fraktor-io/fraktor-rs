-- SPDX-License-Identifier: Apache-2.0
import ConfigLiteral.Funs

/-! Formal proofs for `fraktor-config-domain::literal` (`NumberShape`, `EscapeDecoding`, `KeywordPrefix`, `UnquotedRule`, `FieldSeparator`, `BoolWord`, #1005, #1007, #1008). -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open literal.bool_word literal.escape_decoding literal.field_separator literal.keyword_prefix literal.number_shape literal.unquoted_rule text.char_class

private theorem idx_ok (s : Slice Std.U8) (i : Std.Usize) (h : i.val < s.val.length) :
    Slice.index_usize s i = ok (s.val[i.val]'h) := by
  simp [Slice.index_usize, h]

theorem idx_ok_nat (s : Slice Std.U8) (i : Std.Usize) (n : Nat)
    (heq : i.val = n) (h : n < s.val.length) :
    Slice.index_usize s i = ok (s.val[n]'h) := by
  subst heq
  simp [Slice.index_usize, h]

private theorem iff_of_impossible {P Q : Prop} (hP : ¬ P) (hQ : ¬ Q) : P ↔ Q :=
  ⟨fun hp => absurd hp hP, fun hq => absurd hq hQ⟩

theorem ok_of_spec {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ x => p x ⦄) :
    ∃ x, m = ok x ∧ p x := by
  cases m with
  | ret x => exact ⟨x, rfl, (WP.spec_ok x).mp h⟩
  | vis e k => exact ((WP.spec_vis e k).mp h).elim
  | div => exact (WP.spec_div.mp h).elim

theorem is_ascii_digit_spec (b : Std.U8) :
    ∃ r : Bool, NumberShape.is_ascii_digit b = ok r ∧ (r = true ↔ 48 ≤ b.val ∧ b.val ≤ 57) := by
  unfold NumberShape.is_ascii_digit
  by_cases h1 : 48#u8 <= b
  · by_cases h2 : b <= 57#u8
    · refine ⟨true, by simp only [h1, h2, ↓reduceIte], ?_⟩
      exact ⟨fun _ => ⟨by scalar_tac, by scalar_tac⟩, fun _ => rfl⟩
    · refine ⟨false, by simp only [h1, h2, ↓reduceIte], ?_⟩
      exact iff_of_impossible (fun h => by cases h) (fun ⟨_, hb⟩ => by scalar_tac)
  · refine ⟨false, by simp only [h1, ↓reduceIte], ?_⟩
    exact iff_of_impossible (fun h => by cases h) (fun ⟨ha, _⟩ => by scalar_tac)

private theorem is_ascii_digit_true (b : Std.U8) (h1 : 48 ≤ b.val) (h2 : b.val ≤ 57) :
    NumberShape.is_ascii_digit b = ok true := by
  obtain ⟨r, hr, hiff⟩ := is_ascii_digit_spec b
  rw [hiff.mpr ⟨h1, h2⟩] at hr
  exact hr

private theorem is_ascii_digit_false (b : Std.U8) (h : b.val < 48 ∨ 57 < b.val) :
    NumberShape.is_ascii_digit b = ok false := by
  obtain ⟨r, hr, hiff⟩ := is_ascii_digit_spec b
  cases r with
  | false => exact hr
  | true =>
    exfalso
    have := hiff.mp rfl
    rcases h with h | h <;> scalar_tac

theorem is_number_start_total (b : Std.U8) :
    ∃ r : Bool, NumberShape.is_number_start b = ok r := by
  unfold NumberShape.is_number_start
  by_cases hm : b = 45#u8
  · exact ⟨true, by simp only [hm, ↓reduceIte]⟩
  · obtain ⟨r, hr, _⟩ := is_ascii_digit_spec b
    exact ⟨r, by simp only [hm, ↓reduceIte, hr]⟩

private theorem scan_digits_loop_le (input : Slice Std.U8) :
    ∀ (k : Nat) (idx : Std.Usize), idx.val + k = input.val.length →
      NumberShape.scan_digits_loop input idx ⦃ r => idx.val ≤ r.val ∧ r.val ≤ input.val.length ⦄ := by
  intro k
  induction k with
  | zero =>
    intro idx hi
    rw [NumberShape.scan_digits_loop]
    have hnot : ¬ (idx < Slice.len input) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    exact ⟨Nat.le_refl _, by scalar_tac⟩
  | succ k ih =>
    intro idx hi
    rw [NumberShape.scan_digits_loop]
    have hlt : idx < Slice.len input := by scalar_tac
    have hlt_nat : idx.val < input.val.length := by scalar_tac
    obtain ⟨b, hb, _⟩ := is_ascii_digit_spec (input.val[idx.val]'hlt_nat)
    simp only [hlt, ↓reduceIte, idx_ok input idx hlt_nat, bind_ok, hb]
    cases b with
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      exact ⟨Nat.le_refl _, by scalar_tac⟩
    | true =>
      simp only [↓reduceIte]
      step as ⟨idx1, hidx1⟩
      refine WP.spec_mono (ih idx1 (by scalar_tac)) ?_
      intro r hr
      have hr1 := hr.1
      exact ⟨by scalar_tac, hr.2⟩

private theorem scan_digits_nonempty_le (input : Slice Std.U8) (start : Std.Usize) :
    NumberShape.scan_digits_nonempty input start ⦃ o =>
      match o with | some n => n.val ≤ input.val.length | none => True ⦄ := by
  unfold NumberShape.scan_digits_nonempty
  by_cases hge : start >= Slice.len input
  · simp only [hge, ↓reduceIte, WP.spec_ok]
  · simp only [hge, ↓reduceIte]
    have hlt : start.val < input.val.length := by scalar_tac
    obtain ⟨b, hb, _⟩ := is_ascii_digit_spec (input.val[start.val]'hlt)
    simp only [idx_ok input start hlt, bind_ok, hb]
    cases b with
    | false => simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
    | true =>
      simp only [↓reduceIte]
      step as ⟨i2, hi2⟩
      unfold NumberShape.scan_digits
      refine WP.spec_bind (scan_digits_loop_le input (input.val.length - i2.val) i2 (by scalar_tac)) ?_
      intro r hr
      simp only [WP.spec_ok]
      exact hr.2

private theorem scan_exp_tail_le (input : Slice Std.U8) (idx : Std.Usize) (is_dec : Bool)
    (hle : idx.val ≤ input.val.length) :
    NumberShape.scan_exp_tail input idx is_dec ⦃ s =>
      match s with
      | .Integer n => n.val ≤ input.val.length
      | .Decimal n => n.val ≤ input.val.length
      | _ => True ⦄ := by
  unfold NumberShape.scan_exp_tail
  by_cases hlt : idx < Slice.len input
  · have hlt_nat : idx.val < input.val.length := by scalar_tac
    simp only [hlt, ↓reduceIte, idx_ok input idx hlt_nat, bind_ok]
    have hexp_branch :
        (do
          let o ← NumberShape.scan_exp input idx
          match o with
          | none => ok NumberShape.Invalid
          | some e => ok (NumberShape.Decimal e)) ⦃ s =>
          match s with
          | NumberShape.Integer n => n.val ≤ input.val.length
          | NumberShape.Decimal n => n.val ≤ input.val.length
          | _ => True ⦄ := by
      have hexp : NumberShape.scan_exp input idx ⦃ o =>
          match o with | some n => n.val ≤ input.val.length | none => True ⦄ := by
        unfold NumberShape.scan_exp
        step as ⟨ae, hae⟩
        by_cases hge : ae >= Slice.len input
        · simp only [hge, ↓reduceIte, WP.spec_ok]
        · simp only [hge, ↓reduceIte]
          have hlt2 : ae.val < input.val.length := by scalar_tac
          simp only [idx_ok input ae hlt2, bind_ok]
          by_cases hp : input.val[ae.val]'hlt2 = 43#u8
          · simp only [hp, ↓reduceIte]
            step as ⟨ds, _⟩
            exact scan_digits_nonempty_le input ds
          · simp only [hp, ↓reduceIte]
            by_cases hm : input.val[ae.val]'hlt2 = 45#u8
            · simp only [hm, ↓reduceIte]
              step as ⟨ds, _⟩
              exact scan_digits_nonempty_le input ds
            · simp only [hm, ↓reduceIte, bind_ok]
              exact scan_digits_nonempty_le input ae
      refine WP.spec_bind hexp ?_
      intro o ho
      cases o with
      | none => simp only [WP.spec_ok]
      | some e =>
        simp only [WP.spec_ok]
        exact ho
    by_cases he : input.val[idx.val]'hlt_nat = 101#u8
    · simp only [he, ↓reduceIte]
      exact hexp_branch
    · simp only [he, ↓reduceIte]
      by_cases hE : input.val[idx.val]'hlt_nat = 69#u8
      · simp only [hE, ↓reduceIte]
        exact hexp_branch
      · simp only [hE, ↓reduceIte]
        cases is_dec with
        | true =>
          simp only [↓reduceIte, WP.spec_ok]
          exact hle
        | false =>
          simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
          exact hle
  · simp only [hlt, ↓reduceIte]
    cases is_dec with
    | true =>
      simp only [↓reduceIte, WP.spec_ok]
      exact hle
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      exact hle

private theorem scan_digits_stops_at (input : Slice Std.U8) (stop : Nat) (hstop : stop ≤ input.val.length)
    (hend : ∀ h : stop < input.val.length, (input.val[stop]'h).val < 48 ∨ 57 < (input.val[stop]'h).val) :
    ∀ (k : Nat) (idx : Std.Usize), idx.val + k = stop →
      (∀ j (hj : j < input.val.length), idx.val ≤ j → j < stop →
        48 ≤ (input.val[j]'hj).val ∧ (input.val[j]'hj).val ≤ 57) →
      NumberShape.scan_digits input idx ⦃ r => r.val = stop ⦄ := by
  unfold NumberShape.scan_digits
  intro k
  induction k with
  | zero =>
    intro idx hi _
    rw [NumberShape.scan_digits_loop]
    by_cases hlt : idx < Slice.len input
    · have hlt_nat : idx.val < input.val.length := by scalar_tac
      have heq : idx.val = stop := by scalar_tac
      subst heq
      simp only [hlt, ↓reduceIte, idx_ok input idx hlt_nat, bind_ok, is_ascii_digit_false _ (hend hlt_nat),
        Bool.false_eq_true, WP.spec_ok]
    · simp only [hlt, ↓reduceIte, WP.spec_ok]
      scalar_tac
  | succ k ih =>
    intro idx hi hall
    rw [NumberShape.scan_digits_loop]
    have hlt : idx < Slice.len input := by scalar_tac
    have hlt_nat : idx.val < input.val.length := by scalar_tac
    have hd := hall idx.val hlt_nat (Nat.le_refl _) (by scalar_tac)
    simp only [hlt, ↓reduceIte, idx_ok input idx hlt_nat, bind_ok, is_ascii_digit_true _ hd.1 hd.2]
    step as ⟨idx1, hidx1⟩
    exact ih idx1 (by scalar_tac) (fun j hj h1 h2 => hall j hj (by scalar_tac) h2)

private theorem scan_of_digit (input : Slice Std.U8) (h0lt : 0 < input.val.length)
    (h0 : 48 ≤ (input.val[0]'h0lt).val ∧ (input.val[0]'h0lt).val ≤ 57) :
    NumberShape.scan input =
      (do
        let after_int ← NumberShape.scan_digits input 0#usize
        NumberShape.scan_tail input after_int (0#usize < after_int)) := by
  unfold NumberShape.scan NumberShape.is_number_start
  have hne : ¬ (Slice.len input = 0#usize) := by scalar_tac
  have hnm : ¬ (input.val[0]'h0lt = 45#u8) := by scalar_tac
  simp only [hne, hnm, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt, is_ascii_digit_true _ h0.1 h0.2,
    ↓reduceIte, bind_ok]

private theorem scan_of_minus (input : Slice Std.U8) (h0lt : 0 < input.val.length)
    (h0 : input.val[0]'h0lt = 45#u8) :
    NumberShape.scan input =
      (do
        let after_int ← NumberShape.scan_digits input 1#usize
        NumberShape.scan_tail input after_int (1#usize < after_int)) := by
  unfold NumberShape.scan NumberShape.is_number_start
  have hne : ¬ (Slice.len input = 0#usize) := by scalar_tac
  simp only [hne, h0, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt, ↓reduceIte, bind_ok]

private theorem scan_exp_tail_at_end (input : Slice Std.U8) (idx : Std.Usize) (is_dec : Bool)
    (hend : idx.val = input.val.length) :
    NumberShape.scan_exp_tail input idx is_dec =
      ok (if is_dec then .Decimal (Slice.len input) else .Integer (Slice.len input)) := by
  have heq : idx = Slice.len input := by scalar_tac
  subst heq
  unfold NumberShape.scan_exp_tail
  have hnlt : ¬ (Slice.len input < Slice.len input) := by scalar_tac
  cases is_dec <;> simp only [hnlt, ↓reduceIte, Bool.false_eq_true]

/-- A non-empty text of ASCII digits is the integer of all its bytes. Config 1.4.9 reads `007` as a number,
although RFC 8259 has no leading zeros, so no first digit is excluded. -/
theorem number_shape_accepts_digits (input : Slice Std.U8) (hlen : 0 < input.val.length)
    (hall : ∀ j (hj : j < input.val.length), 48 ≤ (input.val[j]'hj).val ∧ (input.val[j]'hj).val ≤ 57) :
    NumberShape.scan input ⦃ s => s = .Integer (Slice.len input) ⦄ := by
  rw [scan_of_digit input hlen (hall 0 hlen)]
  refine WP.spec_bind (scan_digits_stops_at input input.val.length (Nat.le_refl _)
    (fun h => absurd h (Nat.lt_irrefl _)) input.val.length 0#usize (by scalar_tac)
    (fun j hj _ _ => hall j hj)) ?_
  intro r hr
  have hpos : 0#usize < r := by scalar_tac
  have hnlt : ¬ (r < Slice.len input) := by scalar_tac
  unfold NumberShape.scan_tail
  simp only [hnlt, hpos, decide_true, ↓reduceIte, scan_exp_tail_at_end input r false hr, Bool.false_eq_true,
    WP.spec_ok]

/-- Digits and a dot after them, such as `1.`, are the decimal of all bytes: config 1.4.9 needs no digit after the
dot. -/
theorem number_shape_accepts_trailing_dot (input : Slice Std.U8) (dot : Nat) (hpos : 0 < dot)
    (hlen : input.val.length = dot + 1)
    (hall : ∀ j (hj : j < input.val.length), j < dot →
      48 ≤ (input.val[j]'hj).val ∧ (input.val[j]'hj).val ≤ 57)
    (hdot : input.val[dot]'(by scalar_tac) = 46#u8) :
    NumberShape.scan input ⦃ s => s = .Decimal (Slice.len input) ⦄ := by
  have h0lt : 0 < input.val.length := by scalar_tac
  have hdlt : dot < input.val.length := by scalar_tac
  rw [scan_of_digit input h0lt (hall 0 h0lt hpos)]
  refine WP.spec_bind (scan_digits_stops_at input dot (by scalar_tac)
    (fun _ => Or.inl (by rw [hdot]; scalar_tac)) dot 0#usize (by scalar_tac)
    (fun j hj _ h => hall j hj h)) ?_
  intro r hr
  have hrpos : 0#usize < r := by scalar_tac
  have hrlt : r < Slice.len input := by scalar_tac
  unfold NumberShape.scan_tail
  simp only [hrlt, hrpos, decide_true, ↓reduceIte, idx_ok_nat input r dot hr hdlt, hdot, bind_ok]
  step as ⟨frac, hfrac⟩
  refine WP.spec_bind (scan_digits_stops_at input input.val.length (Nat.le_refl _)
    (fun h => absurd h (Nat.lt_irrefl _)) 0 frac (by scalar_tac)
    (fun j hj h1 h2 => absurd h2 (by scalar_tac))) ?_
  intro after hafter
  simp only [scan_exp_tail_at_end input after true hafter, ↓reduceIte, WP.spec_ok]

/-- Digits after `-.`, such as `-.5`, are the decimal of all bytes. -/
theorem number_shape_accepts_minus_dot_digits (input : Slice Std.U8) (hlen : 2 < input.val.length)
    (h0 : input.val[0]'(by scalar_tac) = 45#u8) (h1 : input.val[1]'(by scalar_tac) = 46#u8)
    (hall : ∀ j (hj : j < input.val.length), 2 ≤ j →
      48 ≤ (input.val[j]'hj).val ∧ (input.val[j]'hj).val ≤ 57) :
    NumberShape.scan input ⦃ s => s = .Decimal (Slice.len input) ⦄ := by
  rw [scan_of_minus input (by scalar_tac) h0]
  refine WP.spec_bind (scan_digits_stops_at input 1 (by scalar_tac)
    (fun _ => Or.inl (by rw [h1]; scalar_tac)) 0 1#usize (by scalar_tac)
    (fun j _ hj1 hj2 => absurd hj2 (by scalar_tac))) ?_
  intro r hr
  have hnpos : ¬ (1#usize < r) := by scalar_tac
  have hrlt : r < Slice.len input := by scalar_tac
  unfold NumberShape.scan_tail
  simp only [hrlt, hnpos, decide_false, ↓reduceIte, idx_ok_nat input r 1 hr (by scalar_tac), h1, bind_ok]
  step as ⟨frac, hfrac⟩
  refine WP.spec_bind (scan_digits_stops_at input input.val.length (Nat.le_refl _)
    (fun h => absurd h (Nat.lt_irrefl _)) (input.val.length - 2) frac (by scalar_tac)
    (fun j hj hj1 _ => hall j hj (by scalar_tac))) ?_
  intro after hafter
  have hdigits : frac < after := by scalar_tac
  simp only [Bool.false_eq_true, hdigits, scan_exp_tail_at_end input after true hafter, ↓reduceIte, WP.spec_ok]

/-- A leading dot starts no number, whatever follows it: `.5` is a text to config 1.4.9. -/
theorem number_shape_rejects_leading_dot (input : Slice Std.U8) (hlen : 0 < input.val.length)
    (hdot : input.val[0]'hlen = 46#u8) : NumberShape.scan input = ok .NoNumber := by
  unfold NumberShape.scan NumberShape.is_number_start
  have hne : ¬ (Slice.len input = 0#usize) := by scalar_tac
  have h46ne45 : ¬ (46#u8 = 45#u8) := by decide
  simp only [hne, h46ne45, idx_ok_nat input 0#usize 0 (by scalar_tac) hlen, hdot,
    is_ascii_digit_false 46#u8 (Or.inl (by scalar_tac)), Bool.false_eq_true, ↓reduceIte, bind_ok]

/-- A minus sign that no digit follows, neither at once nor after one dot, starts no valid number. -/
theorem number_shape_rejects_minus_without_digits (input : Slice Std.U8) (hlen : 0 < input.val.length)
    (h0 : input.val[0]'hlen = 45#u8)
    (h1 : ∀ h : 1 < input.val.length, (input.val[1]'h).val < 48 ∨ 57 < (input.val[1]'h).val)
    (h2 : ∀ h : 2 < input.val.length, input.val[1]'(by scalar_tac) = 46#u8 →
      (input.val[2]'h).val < 48 ∨ 57 < (input.val[2]'h).val) :
    NumberShape.scan input ⦃ s => s = .Invalid ⦄ := by
  rw [scan_of_minus input hlen h0]
  refine WP.spec_bind (scan_digits_stops_at input 1 (by scalar_tac) h1 0 1#usize (by scalar_tac)
    (fun j _ hj1 hj2 => absurd hj2 (by scalar_tac))) ?_
  intro r hr
  have hnpos : ¬ (1#usize < r) := by scalar_tac
  unfold NumberShape.scan_tail
  by_cases hrlt : r < Slice.len input
  · have h1lt : 1 < input.val.length := by scalar_tac
    simp only [hrlt, hnpos, decide_false, ↓reduceIte, idx_ok_nat input r 1 hr h1lt, bind_ok]
    by_cases hd : input.val[1]'h1lt = 46#u8
    · simp only [hd, ↓reduceIte]
      step as ⟨frac, hfrac⟩
      have hfrac2 : frac.val = 2 := by scalar_tac
      refine WP.spec_bind (scan_digits_stops_at input 2 (by scalar_tac) (fun h => h2 h hd) 0 frac
        (by scalar_tac) (fun j _ hj1 hj2 => absurd hj2 (by scalar_tac))) ?_
      intro after hafter
      have hnone : ¬ (frac < after) := by scalar_tac
      simp only [Bool.false_eq_true, hnone, ↓reduceIte, WP.spec_ok]
    · simp only [hd, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
  · simp only [hrlt, hnpos, decide_false, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]

/-- The consumed byte length of any scanned number never exceeds `input.len()`. -/
theorem number_shape_len_le_input (input : Slice Std.U8) :
    NumberShape.scan input ⦃ s =>
      match s with
      | .Integer n => n.val ≤ input.val.length
      | .Decimal n => n.val ≤ input.val.length
      | _ => True ⦄ := by
  have hdigits : ∀ start : Std.Usize, start.val ≤ input.val.length →
      NumberShape.scan_digits input start ⦃ r => r.val ≤ input.val.length ⦄ := by
    intro start hstart
    unfold NumberShape.scan_digits
    exact WP.spec_mono (scan_digits_loop_le input (input.val.length - start.val) start (by scalar_tac))
      (fun _ hr => hr.2)
  have htail : ∀ (after : Std.Usize) (has_int : Bool), after.val ≤ input.val.length →
      NumberShape.scan_tail input after has_int ⦃ s =>
        match s with
        | .Integer n => n.val ≤ input.val.length
        | .Decimal n => n.val ≤ input.val.length
        | _ => True ⦄ := by
    intro after has_int hle
    have hplain : (if has_int then NumberShape.scan_exp_tail input after false else ok .Invalid) ⦃ s =>
        match s with
        | .Integer n => n.val ≤ input.val.length
        | .Decimal n => n.val ≤ input.val.length
        | _ => True ⦄ := by
      cases has_int with
      | true => simp only [↓reduceIte]; exact scan_exp_tail_le input after false hle
      | false => simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
    unfold NumberShape.scan_tail
    by_cases hlt : after < Slice.len input
    · have hlt_nat : after.val < input.val.length := by scalar_tac
      simp only [hlt, ↓reduceIte, idx_ok input after hlt_nat, bind_ok]
      by_cases hd : input.val[after.val]'hlt_nat = 46#u8
      · simp only [hd, ↓reduceIte]
        step as ⟨frac, hfrac⟩
        refine WP.spec_bind (hdigits frac (by scalar_tac)) ?_
        intro after_frac haf
        cases has_int with
        | true => simp only [↓reduceIte]; exact scan_exp_tail_le input after_frac true haf
        | false =>
          simp only [Bool.false_eq_true, ↓reduceIte]
          by_cases hsome : frac < after_frac
          · simp only [hsome, ↓reduceIte]; exact scan_exp_tail_le input after_frac true haf
          · simp only [hsome, ↓reduceIte, WP.spec_ok]
      · simp only [hd, ↓reduceIte]
        exact hplain
    · simp only [hlt, ↓reduceIte]
      exact hplain
  unfold NumberShape.scan
  by_cases hempty : Slice.len input = 0#usize
  · simp only [hempty, ↓reduceIte, WP.spec_ok]
  · simp only [hempty, ↓reduceIte]
    have h0lt : 0 < input.val.length := by scalar_tac
    obtain ⟨b, hb⟩ := is_number_start_total (input.val[0]'h0lt)
    simp only [idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt, hb, bind_ok]
    cases b with
    | false => simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
    | true =>
      simp only [↓reduceIte]
      have his : (if input.val[0]'h0lt = 45#u8 then ok 1#usize else ok 0#usize) ⦃ s =>
          s.val ≤ input.val.length ⦄ := by
        by_cases hm : input.val[0]'h0lt = 45#u8
        · simp only [hm, ↓reduceIte, WP.spec_ok]; scalar_tac
        · simp only [hm, ↓reduceIte, WP.spec_ok]; scalar_tac
      refine WP.spec_bind his ?_
      intro int_start hstart
      refine WP.spec_bind (hdigits int_start hstart) ?_
      intro after hafter
      exact htail after _ hafter

/-- All eight RFC 8259 single-character JSON escapes decode to their documented code points. -/
theorem escape_decodes_documented :
    EscapeDecoding.decode_simple 34#u8 = ok (some 34#u32) ∧
    EscapeDecoding.decode_simple 92#u8 = ok (some 92#u32) ∧
    EscapeDecoding.decode_simple 47#u8 = ok (some 47#u32) ∧
    EscapeDecoding.decode_simple 98#u8 = ok (some 8#u32) ∧
    EscapeDecoding.decode_simple 102#u8 = ok (some 12#u32) ∧
    EscapeDecoding.decode_simple 110#u8 = ok (some 10#u32) ∧
    EscapeDecoding.decode_simple 114#u8 = ok (some 13#u32) ∧
    EscapeDecoding.decode_simple 116#u8 = ok (some 9#u32) :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Any valid UTF-16 high/low surrogate pair combines to a supplementary scalar in `[0x10000, 0x10FFFF]`. -/
theorem escape_surrogate_pair_combines (high low : Std.U16)
    (hhi : 55296 ≤ high.val ∧ high.val ≤ 56319) (hlo : 56320 ≤ low.val ∧ low.val ≤ 57343) :
    EscapeDecoding.combine_surrogate_pair high low ⦃ o =>
      match o with
      | some cp => cp.val = 65536 + (high.val - 55296) * 1024 + (low.val - 56320) ∧
          65536 ≤ cp.val ∧ cp.val ≤ 1114111
      | none => False ⦄ := by
  obtain ⟨hhi1, hhi2⟩ := hhi
  obtain ⟨hlo1, hlo2⟩ := hlo
  unfold EscapeDecoding.combine_surrogate_pair EscapeDecoding.is_high_surrogate EscapeDecoding.is_low_surrogate
  have h1 : 55296#u16 <= high := by scalar_tac
  have h2 : high <= 56319#u16 := by scalar_tac
  have h3 : 56320#u16 <= low := by scalar_tac
  have h4 : low <= 57343#u16 := by scalar_tac
  simp only [h1, h2, h3, h4, ↓reduceIte, lift, bind_ok]
  step as ⟨i, hi⟩
  have hc1 : (UScalar.cast .U32 i).val = i.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
  have hmul : (UScalar.cast .U32 i).val * (1024#u32).val ≤ U32.max := by
    rw [hc1]
    scalar_tac
  step as ⟨i2, hi2⟩
  step as ⟨i3, hi3⟩
  step as ⟨i4, hi4⟩
  have hc2 : (UScalar.cast .U32 i4).val = i4.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
  step as ⟨i6, hi6⟩
  exact ⟨by scalar_tac, by scalar_tac, by scalar_tac⟩

/-- Any lone low surrogate or unpaired high surrogate is rejected with `EscapeDecoding.LoneSurrogate`. -/
theorem escape_lone_surrogate_rejected (first : Std.U16) (second : Option Std.U16)
    (hlone : (56320 ≤ first.val ∧ first.val ≤ 57343) ∨
      ((55296 ≤ first.val ∧ first.val ≤ 56319) ∧
        match second with | none => True | some low => ¬ (56320 ≤ low.val ∧ low.val ≤ 57343))) :
    EscapeDecoding.decode_code_unit first second = ok .LoneSurrogate := by
  unfold EscapeDecoding.decode_code_unit EscapeDecoding.combine_surrogate_pair
    EscapeDecoding.is_low_surrogate EscapeDecoding.is_high_surrogate
  rcases hlone with ⟨hlo1, hlo2⟩ | ⟨⟨hhi1, hhi2⟩, hsec⟩
  · have a : 56320#u16 <= first := by scalar_tac
    have b : first <= 57343#u16 := by scalar_tac
    simp only [a, b, ↓reduceIte, bind_ok]
  · have hnlo : ¬ (56320#u16 <= first) := by scalar_tac
    have ha : 55296#u16 <= first := by scalar_tac
    have hb : first <= 56319#u16 := by scalar_tac
    cases second with
    | none => simp only [hnlo, ha, hb, Bool.false_eq_true, ↓reduceIte, bind_ok]
    | some low =>
      by_cases c1 : 56320#u16 <= low
      · have c2 : ¬ (low <= 57343#u16) := fun h => hsec ⟨by scalar_tac, by scalar_tac⟩
        simp only [hnlo, ha, hb, c1, c2, Bool.false_eq_true, ↓reduceIte, bind_ok]
      · simp only [hnlo, ha, hb, c1, Bool.false_eq_true, ↓reduceIte, bind_ok]

private theorem matches_tail3_spec (input : Slice Std.U8) (b1 b2 b3 : Std.U8) :
    ∃ r : Bool, KeywordPrefix.matches_tail3 input b1 b2 b3 = ok r ∧
      (r = true ↔ ∃ h : 4 ≤ input.val.length,
        input.val[1]'(by scalar_tac) = b1 ∧
        input.val[2]'(by scalar_tac) = b2 ∧
        input.val[3]'(by scalar_tac) = b3) := by
  by_cases hlen : Slice.len input < 4#usize
  · refine ⟨false, ?_, ?_⟩
    · unfold KeywordPrefix.matches_tail3
      simp only [hlen, ↓reduceIte]
    · exact iff_of_impossible (fun h => by cases h) (fun ⟨h, _⟩ => by scalar_tac)
  · have h4 : 4 ≤ input.val.length := by scalar_tac
    have h1lt : 1 < input.val.length := by scalar_tac
    have h2lt : 2 < input.val.length := by scalar_tac
    have h3lt : 3 < input.val.length := by scalar_tac
    have hbase : KeywordPrefix.matches_tail3 input b1 b2 b3 =
        (if (input.val[1]'h1lt != b1) = true then ok false
         else if input.val[2]'h2lt = b2 then ok (decide (input.val[3]'h3lt = b3))
         else ok false) := by
      unfold KeywordPrefix.matches_tail3
      simp only [hlen, ↓reduceIte, idx_ok_nat input 1#usize 1 (by scalar_tac) h1lt,
        idx_ok_nat input 2#usize 2 (by scalar_tac) h2lt,
        idx_ok_nat input 3#usize 3 (by scalar_tac) h3lt, bind_ok]
    by_cases c1 : input.val[1]'h1lt = b1
    · have hne1 : (input.val[1]'h1lt != b1) = false := by simp [c1]
      by_cases c2 : input.val[2]'h2lt = b2
      · by_cases c3 : input.val[3]'h3lt = b3
        · refine ⟨true, ?_, ⟨fun _ => ⟨h4, c1, c2, c3⟩, fun _ => rfl⟩⟩
          rw [hbase]
          simp only [hne1, Bool.false_eq_true, c2, ↓reduceIte, decide_eq_true c3]
        · refine ⟨false, ?_, ?_⟩
          · rw [hbase]
            simp only [hne1, Bool.false_eq_true, c2, ↓reduceIte, decide_eq_false c3]
          · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, _, _, h3⟩ => c3 h3)
      · refine ⟨false, ?_, ?_⟩
        · rw [hbase]
          simp only [hne1, Bool.false_eq_true, c2, ↓reduceIte]
        · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, _, h2, _⟩ => c2 h2)
    · have c1' : (input.val[1]'h1lt != b1) = true := bne_iff_ne.mpr c1
      refine ⟨false, ?_, ?_⟩
      · rw [hbase]
        simp only [c1', ↓reduceIte]
      · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h1, _, _⟩ => c1 h1)

theorem keyword_prefix_spec (input : Slice Std.U8) :
    ∃ kp : KeywordPrefix, KeywordPrefix.detect input = ok kp ∧
      (kp = .True ↔ ∃ h : 4 ≤ input.val.length,
        input.val[0]'(by scalar_tac) = 116#u8 ∧ input.val[1]'(by scalar_tac) = 114#u8 ∧
        input.val[2]'(by scalar_tac) = 117#u8 ∧ input.val[3]'(by scalar_tac) = 101#u8) ∧
      (kp = .False ↔ ∃ h : 5 ≤ input.val.length,
        input.val[0]'(by scalar_tac) = 102#u8 ∧ input.val[1]'(by scalar_tac) = 97#u8 ∧
        input.val[2]'(by scalar_tac) = 108#u8 ∧ input.val[3]'(by scalar_tac) = 115#u8 ∧
        input.val[4]'(by scalar_tac) = 101#u8) ∧
      (kp = .Null ↔ ∃ h : 4 ≤ input.val.length,
        input.val[0]'(by scalar_tac) = 110#u8 ∧ input.val[1]'(by scalar_tac) = 117#u8 ∧
        input.val[2]'(by scalar_tac) = 108#u8 ∧ input.val[3]'(by scalar_tac) = 108#u8) := by
  by_cases hempty : Slice.len input = 0#usize
  · refine ⟨.None, ?_, ?_, ?_, ?_⟩
    · unfold KeywordPrefix.detect
      simp only [hempty, ↓reduceIte]
    · exact iff_of_impossible (fun h => by cases h) (fun ⟨h, _⟩ => by scalar_tac)
    · exact iff_of_impossible (fun h => by cases h) (fun ⟨h, _⟩ => by scalar_tac)
    · exact iff_of_impossible (fun h => by cases h) (fun ⟨h, _⟩ => by scalar_tac)
  · have h0lt : 0 < input.val.length := by scalar_tac
    obtain ⟨bt, hbt, hbt_iff⟩ := matches_tail3_spec input 114#u8 117#u8 101#u8
    obtain ⟨bf, hbf, hbf_iff⟩ := matches_tail3_spec input 97#u8 108#u8 115#u8
    obtain ⟨bn, hbn, hbn_iff⟩ := matches_tail3_spec input 117#u8 108#u8 108#u8
    by_cases ht : input.val[0]'h0lt = 116#u8
    · have hfne : ¬ (116#u8 = 102#u8) := by decide
      have hnne : ¬ (116#u8 = 110#u8) := by decide
      cases bt with
      | true =>
        obtain ⟨h4, h1, h2, h3⟩ := hbt_iff.mp rfl
        refine ⟨.True, ?_, ⟨fun _ => ⟨h4, ht, h1, h2, h3⟩, fun _ => rfl⟩, ?_, ?_⟩
        · unfold KeywordPrefix.detect
          simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt, bind_ok, ht, hbt]
        · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hfne (ht.symm.trans h0))
        · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hnne (ht.symm.trans h0))
      | false =>
        refine ⟨.None, ?_, ?_, ?_, ?_⟩
        · unfold KeywordPrefix.detect
          simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
            bind_ok, ht, hbt, Bool.false_eq_true]
        · exact iff_of_impossible (fun h => by cases h)
            (fun ⟨h4, _, h1, h2, h3⟩ => Bool.noConfusion (hbt_iff.mpr ⟨h4, h1, h2, h3⟩))
        · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hfne (ht.symm.trans h0))
        · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hnne (ht.symm.trans h0))
    · by_cases hf : input.val[0]'h0lt = 102#u8
      · have htne : ¬ (102#u8 = 116#u8) := by decide
        have hnne : ¬ (102#u8 = 110#u8) := by decide
        by_cases h5u : Slice.len input >= 5#usize
        · have h5 : 5 ≤ input.val.length := by scalar_tac
          have h4lt : 4 < input.val.length := by scalar_tac
          by_cases he : input.val[4]'h4lt = 101#u8
          · cases bf with
            | true =>
              obtain ⟨_, h1, h2, h3⟩ := hbf_iff.mp rfl
              refine ⟨.False, ?_, ?_, ⟨fun _ => ⟨h5, hf, h1, h2, h3, he⟩, fun _ => rfl⟩, ?_⟩
              · unfold KeywordPrefix.detect
                simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
                  bind_ok, htne, hf, h5u, idx_ok_nat input 4#usize 4 (by scalar_tac) h4lt, he, hbf]
              · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => htne (hf.symm.trans h0))
              · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hnne (hf.symm.trans h0))
            | false =>
              refine ⟨.None, ?_, ?_, ?_, ?_⟩
              · unfold KeywordPrefix.detect
                simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
                  bind_ok, htne, hf, h5u, idx_ok_nat input 4#usize 4 (by scalar_tac) h4lt,
                  he, hbf, Bool.false_eq_true]
              · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => htne (hf.symm.trans h0))
              · exact iff_of_impossible (fun h => by cases h)
                  (fun ⟨h5', _, h1, h2, h3, _⟩ => Bool.noConfusion (hbf_iff.mpr ⟨by scalar_tac, h1, h2, h3⟩))
              · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hnne (hf.symm.trans h0))
          · refine ⟨.None, ?_, ?_, ?_, ?_⟩
            · unfold KeywordPrefix.detect
              simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
                bind_ok, htne, hf, h5u, idx_ok_nat input 4#usize 4 (by scalar_tac) h4lt, he]
            · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => htne (hf.symm.trans h0))
            · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, _, _, _, _, h4⟩ => he h4)
            · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hnne (hf.symm.trans h0))
        · refine ⟨.None, ?_, ?_, ?_, ?_⟩
          · unfold KeywordPrefix.detect
            simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
              bind_ok, htne, hf, h5u]
          · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => htne (hf.symm.trans h0))
          · exact iff_of_impossible (fun h => by cases h) (fun ⟨h5, _⟩ => by scalar_tac)
          · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hnne (hf.symm.trans h0))
      · by_cases hn : input.val[0]'h0lt = 110#u8
        · have htne : ¬ (110#u8 = 116#u8) := by decide
          have hfne : ¬ (110#u8 = 102#u8) := by decide
          cases bn with
          | true =>
            obtain ⟨h4, h1, h2, h3⟩ := hbn_iff.mp rfl
            refine ⟨.Null, ?_, ?_, ?_, ⟨fun _ => ⟨h4, hn, h1, h2, h3⟩, fun _ => rfl⟩⟩
            · unfold KeywordPrefix.detect
              simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
                bind_ok, htne, hfne, hn, hbn]
            · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => htne (hn.symm.trans h0))
            · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hfne (hn.symm.trans h0))
          | false =>
            refine ⟨.None, ?_, ?_, ?_, ?_⟩
            · unfold KeywordPrefix.detect
              simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
                bind_ok, htne, hfne, hn, hbn, Bool.false_eq_true]
            · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => htne (hn.symm.trans h0))
            · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hfne (hn.symm.trans h0))
            · exact iff_of_impossible (fun h => by cases h)
                (fun ⟨h4, _, h1, h2, h3⟩ => Bool.noConfusion (hbn_iff.mpr ⟨h4, h1, h2, h3⟩))
        · refine ⟨.None, ?_, ?_, ?_, ?_⟩
          · unfold KeywordPrefix.detect
            simp only [hempty, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
              bind_ok, ht, hf, hn]
          · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => ht h0)
          · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hf h0)
          · exact iff_of_impossible (fun h => by cases h) (fun ⟨_, h0, _⟩ => hn h0)

/-- `KeywordPrefix.detect` matches `true`, `false`, and `null` iff `input` starts with those exact bytes. -/
theorem keyword_prefix_exact (input : Slice Std.U8) :
    (KeywordPrefix.detect input = ok .True ↔ ∃ h : 4 ≤ input.val.length,
      input.val[0]'(by scalar_tac) = 116#u8 ∧ input.val[1]'(by scalar_tac) = 114#u8 ∧
      input.val[2]'(by scalar_tac) = 117#u8 ∧ input.val[3]'(by scalar_tac) = 101#u8) ∧
    (KeywordPrefix.detect input = ok .False ↔ ∃ h : 5 ≤ input.val.length,
      input.val[0]'(by scalar_tac) = 102#u8 ∧ input.val[1]'(by scalar_tac) = 97#u8 ∧
      input.val[2]'(by scalar_tac) = 108#u8 ∧ input.val[3]'(by scalar_tac) = 115#u8 ∧
      input.val[4]'(by scalar_tac) = 101#u8) ∧
    (KeywordPrefix.detect input = ok .Null ↔ ∃ h : 4 ≤ input.val.length,
      input.val[0]'(by scalar_tac) = 110#u8 ∧ input.val[1]'(by scalar_tac) = 117#u8 ∧
      input.val[2]'(by scalar_tac) = 108#u8 ∧ input.val[3]'(by scalar_tac) = 108#u8) := by
  obtain ⟨kp, hkp, ht, hf, hn⟩ := keyword_prefix_spec input
  rw [hkp]
  exact ⟨
    ⟨fun h => ht.mp (Result.ok_injective h), fun h => congrArg ok (ht.mpr h)⟩,
    ⟨fun h => hf.mp (Result.ok_injective h), fun h => congrArg ok (hf.mpr h)⟩,
    ⟨fun h => hn.mp (Result.ok_injective h), fun h => congrArg ok (hn.mpr h)⟩
  ⟩

/-- An unquoted string never begins with an ASCII digit (`0..=9`) or `-` (`0x2D`). -/
theorem unquoted_never_starts_with_digit_or_minus (input : Slice Std.U8)
    (hlen : 0 < input.val.length)
    (hlead : input.val[0]'hlen = 45#u8 ∨ (48 ≤ (input.val[0]'hlen).val ∧ (input.val[0]'hlen).val ≤ 57)) :
    UnquotedRule.can_start input = ok false ∧ UnquotedRule.scan input = ok 0#usize := by
  have hstart : NumberShape.is_number_start (input.val[0]'hlen) = ok true := by
    unfold NumberShape.is_number_start
    rcases hlead with hm | ⟨hlo, hhi⟩
    · simp only [hm, ↓reduceIte]
    · have hnm : ¬ (input.val[0]'hlen = 45#u8) := by scalar_tac
      simp only [hnm, ↓reduceIte, is_ascii_digit_true _ hlo hhi]
  have hcan : UnquotedRule.can_start input = ok false := by
    unfold UnquotedRule.can_start
    have hne : ¬ (Slice.len input = 0#usize) := by scalar_tac
    simp only [hne, idx_ok_nat input 0#usize 0 (by scalar_tac) hlen, hstart, ↓reduceIte, bind_ok]
  refine ⟨hcan, ?_⟩
  unfold UnquotedRule.scan
  simp only [hcan, bind_ok, Bool.false_eq_true, ↓reduceIte]

private theorem decode_utf8_at_loop_total (input : Slice Std.U8) (index len : Std.Usize)
    (hlen : index.val + len.val ≤ input.val.length) :
    ∀ (k : Nat) (cp : Std.U32) (off : Std.Usize), off.val + k = len.val →
      UnquotedRule.decode_utf8_at_loop input index len cp off ⦃ _ => True ⦄ := by
  intro k
  induction k with
  | zero =>
    intro cp off ho
    rw [UnquotedRule.decode_utf8_at_loop]
    have hnot : ¬ (off < len) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
  | succ k ih =>
    intro cp off ho
    rw [UnquotedRule.decode_utf8_at_loop]
    have hlt : off < len := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨i, hi⟩
    have hlt_nat : i.val < input.val.length := by scalar_tac
    simp only [idx_ok input i hlt_nat, lift, bind_ok]
    split
    · simp only [WP.spec_ok]
    · step as ⟨i2, _⟩
      step as ⟨off1, hoff1⟩
      exact ih _ off1 (by scalar_tac)

private theorem decode_utf8_at_total (input : Slice Std.U8) (index : Std.Usize)
    (hlt : index.val < input.val.length) :
    UnquotedRule.decode_utf8_at input index ⦃ _ => True ⦄ := by
  unfold UnquotedRule.decode_utf8_at
  simp only [idx_ok input index hlt, lift, bind_ok]
  refine WP.spec_bind
    (Pₘ := fun (t : Std.Usize × Std.U32 × Std.U32) => t.1 = 0#usize ∨ 1 ≤ t.1.val) ?_ ?_
  · split
    · simp only [WP.spec_ok]; right; scalar_tac
    · split
      · simp only [WP.spec_ok]; left; trivial
      · split
        · simp only [WP.spec_ok]; right; scalar_tac
        · split
          · simp only [WP.spec_ok]; right; scalar_tac
          · split
            · simp only [WP.spec_ok]; right; scalar_tac
            · simp only [WP.spec_ok]; left; trivial
  · intro ⟨len, cp, min_cp⟩ hlen1
    dsimp only at hlen1
    by_cases hl0 : len = 0#usize
    · simp [hl0]
    · simp [hl0]
      have hge1 : 1 ≤ len.val := hlen1.resolve_left hl0
      step as ⟨rem, hrem⟩
      split
      · simp
      · rename_i hshort
        refine WP.spec_bind
          (decode_utf8_at_loop_total input index len (by scalar_tac) (len.val - 1) cp 1#usize (by scalar_tac)) ?_
        intro ⟨cp1, ok1⟩ _
        cases ok1 with
        | false => simp
        | true =>
          simp
          split
          · simp
          · split
            · simp
            · split <;> simp

private theorem char_class_total (cp : Std.U32) : ∃ c : CharClass, CharClass.classify cp = ok c := by
  unfold CharClass.classify
  split <;> exact ⟨_, rfl⟩

theorem is_stop_at_total (input : Slice Std.U8) (index : Std.Usize) :
    UnquotedRule.is_stop_at input index ⦃ _ => True ⦄ := by
  have hds : UnquotedRule.is_double_slash_at input index ⦃ _ => True ⦄ := by
    unfold UnquotedRule.is_double_slash_at
    by_cases hge : index >= Slice.len input
    · simp only [hge, ↓reduceIte, WP.spec_ok]
    · simp only [hge, ↓reduceIte]
      step as ⟨rem, hrem⟩
      by_cases hr2 : rem >= 2#usize
      · simp only [hr2, ↓reduceIte]
        have hlt : index.val < input.val.length := by scalar_tac
        simp only [idx_ok input index hlt, bind_ok]
        by_cases hs : input.val[index.val]'hlt = 47#u8
        · simp only [hs, ↓reduceIte]
          step as ⟨i3, hi3⟩
          have hlt2 : i3.val < input.val.length := by scalar_tac
          simp only [idx_ok input i3 hlt2, bind_ok, WP.spec_ok]
        · simp only [hs, ↓reduceIte, WP.spec_ok]
      · simp only [hr2, ↓reduceIte, WP.spec_ok]
  unfold UnquotedRule.is_stop_at
  by_cases hge : index >= Slice.len input
  · simp only [hge, ↓reduceIte, WP.spec_ok]
  · simp only [hge, ↓reduceIte]
    refine WP.spec_bind hds ?_
    intro b _
    cases b with
    | true => simp only [↓reduceIte, WP.spec_ok]
    | false =>
      have hlt : index.val < input.val.length := by scalar_tac
      simp only [Bool.false_eq_true, ↓reduceIte]
      refine WP.spec_bind (decode_utf8_at_total input index hlt) ?_
      intro o _
      cases o with
      | none => simp only [WP.spec_ok]
      | some cp =>
        obtain ⟨c, hc⟩ := char_class_total cp
        simp only [hc, bind_ok]
        cases c <;> simp [CharClass.can_appear_in_unquoted, WP.spec_ok]

/-- A `//` sequence at `pos` always stops unquoted scanning at or before `pos`. -/
theorem double_slash_stops_unquoted (input : Slice Std.U8) (pos : Std.Usize)
    (hpos2 : pos.val + 1 < input.val.length)
    (hs0 : input.val[pos.val]'(by scalar_tac) = 47#u8)
    (hs1 : input.val[pos.val + 1]'hpos2 = 47#u8) :
    UnquotedRule.scan input ⦃ n => n.val ≤ pos.val ⦄ := by
  have hds_pos : UnquotedRule.is_double_slash_at input pos ⦃ b => b = true ⦄ := by
    unfold UnquotedRule.is_double_slash_at
    have hnge : ¬ (pos >= Slice.len input) := by scalar_tac
    simp only [hnge, ↓reduceIte]
    step as ⟨rem, hrem⟩
    have hr2 : rem >= 2#usize := by scalar_tac
    have hlt0 : pos.val < input.val.length := by scalar_tac
    simp only [hr2, idx_ok input pos hlt0, hs0, eq_self, ↓reduceIte, bind_ok]
    step as ⟨i3, hi3⟩
    rw [idx_ok_nat input i3 (pos.val + 1) (by scalar_tac) hpos2, hs1, bind_ok]
    simp only [WP.spec_ok]
    decide
  have hstop : UnquotedRule.is_stop_at input pos ⦃ b => b = true ⦄ := by
    unfold UnquotedRule.is_stop_at
    have hnge : ¬ (pos >= Slice.len input) := by scalar_tac
    simp only [hnge, ↓reduceIte]
    refine WP.spec_bind hds_pos ?_
    intro b hb
    subst hb
    simp only [↓reduceIte, WP.spec_ok, eq_self]
  have hloop : ∀ (k : Nat) (idx : Std.Usize), idx.val + k = pos.val →
      UnquotedRule.scan_loop input idx ⦃ r => r.val ≤ pos.val ⦄ := by
    intro k
    induction k with
    | zero =>
      intro idx hi
      rw [UnquotedRule.scan_loop]
      have heq : idx = pos := by scalar_tac
      subst heq
      have hlt : idx < Slice.len input := by scalar_tac
      simp only [hlt, ↓reduceIte]
      refine WP.spec_bind hstop ?_
      intro b hb
      subst hb
      simp only [↓reduceIte, WP.spec_ok]
      exact Nat.le_refl _
    | succ k ih =>
      intro idx hi
      rw [UnquotedRule.scan_loop]
      have hlt : idx < Slice.len input := by scalar_tac
      simp only [hlt, ↓reduceIte]
      refine WP.spec_bind (is_stop_at_total input idx) ?_
      intro b _
      cases b with
      | true =>
        simp only [↓reduceIte, WP.spec_ok]
        scalar_tac
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        step as ⟨idx1, hidx1⟩
        exact ih idx1 (by scalar_tac)
  unfold UnquotedRule.scan
  by_cases hp0 : pos = 0#usize
  · subst hp0
    have h0lt_u : (0#usize).val < input.val.length := by scalar_tac
    have hcan : UnquotedRule.can_start input ⦃ b => b = false ⦄ := by
      unfold UnquotedRule.can_start
      have hne0 : ¬ (Slice.len input = 0#usize) := by scalar_tac
      have hns : NumberShape.is_number_start 47#u8 = ok false := by
        unfold NumberShape.is_number_start
        have hne : ¬ (47#u8 = 45#u8) := by decide
        simp only [hne, ↓reduceIte, is_ascii_digit_false 47#u8 (Or.inl (by scalar_tac))]
      have hkp : KeywordPrefix.detect input = ok .None := by
        unfold KeywordPrefix.detect
        have ht : ¬ (47#u8 = 116#u8) := by decide
        have hf : ¬ (47#u8 = 102#u8) := by decide
        have hn : ¬ (47#u8 = 110#u8) := by decide
        simp only [hne0, idx_ok input 0#usize h0lt_u, hs0, ht, hf, hn, ↓reduceIte, bind_ok]
      simp only [hne0, idx_ok input 0#usize h0lt_u, hs0, hns, hkp, Bool.false_eq_true, ↓reduceIte, bind_ok]
      refine WP.spec_bind hstop ?_
      intro b hb
      subst hb
      simp only [WP.spec_ok]
      decide
    refine WP.spec_bind hcan ?_
    intro b hb
    subst hb
    simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
    exact Nat.le_refl _
  · have hct : UnquotedRule.can_start input ⦃ _ => True ⦄ := by
      unfold UnquotedRule.can_start
      have hne0 : ¬ (Slice.len input = 0#usize) := by scalar_tac
      have h0lt : 0 < input.val.length := by scalar_tac
      obtain ⟨b, hb⟩ := is_number_start_total (input.val[0]'h0lt)
      simp only [hne0, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt, hb, ↓reduceIte, bind_ok]
      cases b with
      | true => simp only [↓reduceIte, WP.spec_ok]
      | false =>
        obtain ⟨kp, hkp, _⟩ := keyword_prefix_spec input
        simp only [Bool.false_eq_true, ↓reduceIte, hkp, bind_ok]
        cases kp with
        | True | False | Null => simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
        | None =>
          simp only [bind_ok, ↓reduceIte]
          refine WP.spec_bind (is_stop_at_total input 0#usize) ?_
          intro _ _
          simp only [WP.spec_ok]
    refine WP.spec_bind hct ?_
    intro b _
    cases b with
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      scalar_tac
    | true =>
      simp only [↓reduceIte]
      exact hloop (pos.val - 1) 1#usize (by scalar_tac)

private theorem classify_non_newline (cp : Std.U32) (hnn : cp ≠ 10#u32) :
    ∃ c : CharClass, CharClass.classify cp = ok c ∧ CharClass.is_newline c = ok false := by
  unfold CharClass.classify
  split
  · exact absurd rfl hnn
  all_goals exact ⟨_, rfl, rfl⟩

/-- ASCII line feed (`0x0A`) classifies as `FieldSeparator.Newline` (an item separator), separates
    fields regardless of comma presence, and non-comma/non-newline code points classify as `None`. -/
theorem newline_separates_fields :
    FieldSeparator.classify_item_separator 10#u32 = ok .Newline ∧
    FieldSeparator.is_item_separator .Newline = ok true ∧
    (∀ saw_comma : Bool, FieldSeparator.separates_fields saw_comma true = ok true) ∧
    FieldSeparator.separates_fields false false = ok false ∧
    (∀ cp : Std.U32, cp ≠ 44#u32 → cp ≠ 10#u32 →
      FieldSeparator.classify_item_separator cp = ok .None) := by
  refine ⟨?_, rfl, ?_, rfl, ?_⟩
  · unfold FieldSeparator.classify_item_separator
    have h10ne44 : ¬ (10#u32 = 44#u32) := by decide
    have hcc : CharClass.classify 10#u32 = ok .Newline := rfl
    have hnl : CharClass.is_newline .Newline = ok true := rfl
    simp only [h10ne44, ↓reduceIte, hcc, hnl, bind_ok]
  · intro saw_comma
    cases saw_comma <;> rfl
  · intro cp hnc hnn
    obtain ⟨c, hcc, hnl⟩ := classify_non_newline cp hnn
    unfold FieldSeparator.classify_item_separator
    simp only [hnc, ↓reduceIte, hcc, hnl, bind_ok, Bool.false_eq_true]

/-- Opening brace `{` (`0x7B`) implies a key-value separator alongside explicit `:` (`0x3A`) and
    `=` (`0x3D`), and all other bytes classify as `FieldSeparator.None`. -/
theorem brace_implies_separator :
    FieldSeparator.classify_key_value_separator 123#u8 = ok .ImpliedBrace ∧
    FieldSeparator.is_key_value_separator .ImpliedBrace = ok true ∧
    FieldSeparator.classify_key_value_separator 58#u8 = ok .KeyValue ∧
    FieldSeparator.classify_key_value_separator 61#u8 = ok .KeyValue ∧
    FieldSeparator.is_key_value_separator .KeyValue = ok true ∧
    (∀ b : Std.U8, b ≠ 58#u8 → b ≠ 61#u8 → b ≠ 123#u8 →
      FieldSeparator.classify_key_value_separator b = ok .None) := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, ?_⟩
  intro b h58 h61 h123
  unfold FieldSeparator.classify_key_value_separator
  split
  · exact absurd rfl h58
  · exact absurd rfl h61
  · exact absurd rfl h123
  · rfl

private theorem ok_none_ne_true : (ok BoolWord.None : Result BoolWord) ≠ ok .True := by simp
private theorem ok_none_ne_false : (ok BoolWord.None : Result BoolWord) ≠ ok .False := by simp
private theorem ok_true_ne_false : (ok BoolWord.True : Result BoolWord) ≠ ok .False := by simp
private theorem ok_false_ne_true : (ok BoolWord.False : Result BoolWord) ≠ ok .True := by simp

private theorem ite_ok_eq {P : Prop} [Decidable P] {a b : Result BoolWord} {r : BoolWord}
    (h : (if P then a else b) = ok r) (hb : b ≠ ok r) : P ∧ a = ok r := by
  by_cases hp : P
  · simp only [hp, ↓reduceIte] at h
    exact ⟨hp, h⟩
  · simp only [hp, ↓reduceIte] at h
    exact absurd h hb

private theorem ite_ok_eq_else {P : Prop} [Decidable P] {a b : Result BoolWord} {r : BoolWord}
    (h : (if P then a else b) = ok r) (ha : a ≠ ok r) : ¬ P ∧ b = ok r := by
  by_cases hp : P
  · simp only [hp, ↓reduceIte] at h
    exact absurd h ha
  · simp only [hp, ↓reduceIte] at h
    exact ⟨hp, h⟩

private theorem ite_ne_of_branches {P : Prop} [Decidable P] {a b c : Result BoolWord}
    (ha : a ≠ c) (hb : b ≠ c) : (if P then a else b) ≠ c := by
  by_cases hp : P
  · simp only [hp, ↓reduceIte]
    exact ha
  · simp only [hp, ↓reduceIte]
    exact hb

private theorem bool_word_parse_len2 (input : Slice Std.U8) (h2 : Slice.len input = 2#usize)
    (h0lt : 0 < input.val.length) (h1lt : 1 < input.val.length) :
    BoolWord.parse input =
      if input.val[0]'h0lt = 111#u8 then
        if input.val[1]'h1lt = 110#u8 then ok .True else ok .None
      else if input.val[0]'h0lt = 110#u8 then
        if input.val[1]'h1lt = 111#u8 then ok .False else ok .None
      else ok .None := by
  unfold BoolWord.parse
  dsimp only
  simp only [h2, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
    idx_ok_nat input 1#usize 1 (by scalar_tac) h1lt, bind_ok]

private theorem bool_word_parse_len3 (input : Slice Std.U8)
    (h2 : ¬ (Slice.len input = 2#usize)) (h3 : Slice.len input = 3#usize)
    (h0lt : 0 < input.val.length) (h1lt : 1 < input.val.length) (h2lt : 2 < input.val.length) :
    BoolWord.parse input =
      if input.val[0]'h0lt = 121#u8 then
        if input.val[1]'h1lt = 101#u8 then
          if input.val[2]'h2lt = 115#u8 then ok .True else ok .None
        else ok .None
      else if input.val[0]'h0lt = 111#u8 then
        if input.val[1]'h1lt = 102#u8 then
          if input.val[2]'h2lt = 102#u8 then ok .False else ok .None
        else ok .None
      else ok .None := by
  unfold BoolWord.parse
  dsimp only
  simp only [h2, ↓reduceIte]
  simp only [h3, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
    idx_ok_nat input 1#usize 1 (by scalar_tac) h1lt,
    idx_ok_nat input 2#usize 2 (by scalar_tac) h2lt, bind_ok]

private theorem bool_word_parse_len4 (input : Slice Std.U8)
    (h2 : ¬ (Slice.len input = 2#usize)) (h3 : ¬ (Slice.len input = 3#usize))
    (h4 : Slice.len input = 4#usize)
    (h0lt : 0 < input.val.length) (h1lt : 1 < input.val.length)
    (h2lt : 2 < input.val.length) (h3lt : 3 < input.val.length) :
    BoolWord.parse input =
      if input.val[0]'h0lt = 116#u8 then
        if input.val[1]'h1lt = 114#u8 then
          if input.val[2]'h2lt = 117#u8 then
            if input.val[3]'h3lt = 101#u8 then ok .True else ok .None
          else ok .None
        else ok .None
      else ok .None := by
  unfold BoolWord.parse
  dsimp only
  simp only [h2, h3, ↓reduceIte]
  simp only [h4, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
    idx_ok_nat input 1#usize 1 (by scalar_tac) h1lt,
    idx_ok_nat input 2#usize 2 (by scalar_tac) h2lt,
    idx_ok_nat input 3#usize 3 (by scalar_tac) h3lt, bind_ok]

private theorem bool_word_parse_len5 (input : Slice Std.U8)
    (h2 : ¬ (Slice.len input = 2#usize)) (h3 : ¬ (Slice.len input = 3#usize))
    (h4 : ¬ (Slice.len input = 4#usize)) (h5 : Slice.len input = 5#usize)
    (h0lt : 0 < input.val.length) (h1lt : 1 < input.val.length)
    (h2lt : 2 < input.val.length) (h3lt : 3 < input.val.length) (h4lt : 4 < input.val.length) :
    BoolWord.parse input =
      if input.val[0]'h0lt = 102#u8 then
        if input.val[1]'h1lt = 97#u8 then
          if input.val[2]'h2lt = 108#u8 then
            if input.val[3]'h3lt = 115#u8 then
              if input.val[4]'h4lt = 101#u8 then ok .False else ok .None
            else ok .None
          else ok .None
        else ok .None
      else ok .None := by
  unfold BoolWord.parse
  dsimp only
  simp only [h2, h3, h4, ↓reduceIte]
  simp only [h5, ↓reduceIte, idx_ok_nat input 0#usize 0 (by scalar_tac) h0lt,
    idx_ok_nat input 1#usize 1 (by scalar_tac) h1lt,
    idx_ok_nat input 2#usize 2 (by scalar_tac) h2lt,
    idx_ok_nat input 3#usize 3 (by scalar_tac) h3lt,
    idx_ok_nat input 4#usize 4 (by scalar_tac) h4lt, bind_ok]

private theorem bool_word_parse_other (input : Slice Std.U8)
    (h2 : ¬ (Slice.len input = 2#usize)) (h3 : ¬ (Slice.len input = 3#usize))
    (h4 : ¬ (Slice.len input = 4#usize)) (h5 : ¬ (Slice.len input = 5#usize)) :
    BoolWord.parse input = ok .None := by
  unfold BoolWord.parse
  dsimp only
  simp only [h2, h3, h4, h5, ↓reduceIte]

/-- `BoolWord.parse` recognizes strictly the six documented lowercase HOCON boolean words
    (`on`, `yes`, `true` -> `True`; `no`, `off`, `false` -> `False`), and `BoolWord.as_bool` maps
    them to `some true`, `some false`, and `none`. -/
theorem bool_word_documented (input : Slice Std.U8) :
    (BoolWord.parse input = ok .True ↔
      (∃ h : input.val.length = 2,
        input.val[0]'(by scalar_tac) = 111#u8 ∧ input.val[1]'(by scalar_tac) = 110#u8) ∨
      (∃ h : input.val.length = 3,
        input.val[0]'(by scalar_tac) = 121#u8 ∧ input.val[1]'(by scalar_tac) = 101#u8 ∧
        input.val[2]'(by scalar_tac) = 115#u8) ∨
      (∃ h : input.val.length = 4,
        input.val[0]'(by scalar_tac) = 116#u8 ∧ input.val[1]'(by scalar_tac) = 114#u8 ∧
        input.val[2]'(by scalar_tac) = 117#u8 ∧ input.val[3]'(by scalar_tac) = 101#u8)) ∧
    (BoolWord.parse input = ok .False ↔
      (∃ h : input.val.length = 2,
        input.val[0]'(by scalar_tac) = 110#u8 ∧ input.val[1]'(by scalar_tac) = 111#u8) ∨
      (∃ h : input.val.length = 3,
        input.val[0]'(by scalar_tac) = 111#u8 ∧ input.val[1]'(by scalar_tac) = 102#u8 ∧
        input.val[2]'(by scalar_tac) = 102#u8) ∨
      (∃ h : input.val.length = 5,
        input.val[0]'(by scalar_tac) = 102#u8 ∧ input.val[1]'(by scalar_tac) = 97#u8 ∧
        input.val[2]'(by scalar_tac) = 108#u8 ∧ input.val[3]'(by scalar_tac) = 115#u8 ∧
        input.val[4]'(by scalar_tac) = 101#u8)) ∧
    BoolWord.as_bool .True = ok (some true) ∧
    BoolWord.as_bool .False = ok (some false) ∧
    BoolWord.as_bool .None = ok none := by
  refine ⟨?_, ?_, rfl, rfl, rfl⟩
  · by_cases h2 : Slice.len input = 2#usize
    · have hlen2 : input.val.length = 2 := by scalar_tac
      rw [bool_word_parse_len2 input h2 (by scalar_tac) (by scalar_tac)]
      refine ⟨fun h => ?_, fun h => ?_⟩
      · obtain ⟨ho, h⟩ := ite_ok_eq h
          (ite_ne_of_branches (ite_ne_of_branches ok_false_ne_true ok_none_ne_true) ok_none_ne_true)
        obtain ⟨hn, _⟩ := ite_ok_eq h ok_none_ne_true
        exact Or.inl ⟨hlen2, ho, hn⟩
      · rcases h with ⟨_, ho, hn⟩ | ⟨h3', _⟩ | ⟨h4', _⟩
        · simp only [ho, hn, ↓reduceIte]
        · scalar_tac
        · scalar_tac
    · by_cases h3 : Slice.len input = 3#usize
      · have hlen3 : input.val.length = 3 := by scalar_tac
        rw [bool_word_parse_len3 input h2 h3 (by scalar_tac) (by scalar_tac) (by scalar_tac)]
        refine ⟨fun h => ?_, fun h => ?_⟩
        · obtain ⟨hy, h⟩ := ite_ok_eq h
            (ite_ne_of_branches (ite_ne_of_branches (ite_ne_of_branches ok_false_ne_true ok_none_ne_true)
              ok_none_ne_true) ok_none_ne_true)
          obtain ⟨he, h⟩ := ite_ok_eq h ok_none_ne_true
          obtain ⟨hs, _⟩ := ite_ok_eq h ok_none_ne_true
          exact Or.inr (Or.inl ⟨hlen3, hy, he, hs⟩)
        · rcases h with ⟨h2', _⟩ | ⟨_, hy, he, hs⟩ | ⟨h4', _⟩
          · scalar_tac
          · simp only [hy, he, hs, ↓reduceIte]
          · scalar_tac
      · by_cases h4 : Slice.len input = 4#usize
        · have hlen4 : input.val.length = 4 := by scalar_tac
          rw [bool_word_parse_len4 input h2 h3 h4 (by scalar_tac) (by scalar_tac) (by scalar_tac) (by scalar_tac)]
          refine ⟨fun h => ?_, fun h => ?_⟩
          · obtain ⟨ht, h⟩ := ite_ok_eq h ok_none_ne_true
            obtain ⟨hr, h⟩ := ite_ok_eq h ok_none_ne_true
            obtain ⟨hu, h⟩ := ite_ok_eq h ok_none_ne_true
            obtain ⟨he, _⟩ := ite_ok_eq h ok_none_ne_true
            exact Or.inr (Or.inr ⟨hlen4, ht, hr, hu, he⟩)
          · rcases h with ⟨h2', _⟩ | ⟨h3', _⟩ | ⟨_, ht, hr, hu, he⟩
            · scalar_tac
            · scalar_tac
            · simp only [ht, hr, hu, he, ↓reduceIte]
        · by_cases h5 : Slice.len input = 5#usize
          · have hlen5 : input.val.length = 5 := by scalar_tac
            rw [bool_word_parse_len5 input h2 h3 h4 h5 (by scalar_tac) (by scalar_tac) (by scalar_tac)
              (by scalar_tac) (by scalar_tac)]
            exact iff_of_impossible
              (ite_ne_of_branches (ite_ne_of_branches (ite_ne_of_branches (ite_ne_of_branches
                (ite_ne_of_branches ok_false_ne_true ok_none_ne_true)
                ok_none_ne_true) ok_none_ne_true) ok_none_ne_true) ok_none_ne_true)
              (fun h => by rcases h with ⟨h2', _⟩ | ⟨h3', _⟩ | ⟨h4', _⟩ <;> scalar_tac)
          · rw [bool_word_parse_other input h2 h3 h4 h5]
            exact iff_of_impossible ok_none_ne_true (fun h => by
              rcases h with ⟨hl2, _⟩ | ⟨hl3, _⟩ | ⟨hl4, _⟩
              · exact h2 (by scalar_tac)
              · exact h3 (by scalar_tac)
              · exact h4 (by scalar_tac))
  · by_cases h2 : Slice.len input = 2#usize
    · have hlen2 : input.val.length = 2 := by scalar_tac
      rw [bool_word_parse_len2 input h2 (by scalar_tac) (by scalar_tac)]
      refine ⟨fun h => ?_, fun h => ?_⟩
      · obtain ⟨_, h⟩ := ite_ok_eq_else h (ite_ne_of_branches ok_true_ne_false ok_none_ne_false)
        obtain ⟨hn, h⟩ := ite_ok_eq h ok_none_ne_false
        obtain ⟨ho, _⟩ := ite_ok_eq h ok_none_ne_false
        exact Or.inl ⟨hlen2, hn, ho⟩
      · rcases h with ⟨_, hn, ho⟩ | ⟨h3', _⟩ | ⟨h5', _⟩
        · have hne : ¬ (110#u8 = 111#u8) := by decide
          simp only [hn, hne, ho, ↓reduceIte]
        · scalar_tac
        · scalar_tac
    · by_cases h3 : Slice.len input = 3#usize
      · have hlen3 : input.val.length = 3 := by scalar_tac
        rw [bool_word_parse_len3 input h2 h3 (by scalar_tac) (by scalar_tac) (by scalar_tac)]
        refine ⟨fun h => ?_, fun h => ?_⟩
        · obtain ⟨_, h⟩ := ite_ok_eq_else h
            (ite_ne_of_branches (ite_ne_of_branches ok_true_ne_false ok_none_ne_false) ok_none_ne_false)
          obtain ⟨ho, h⟩ := ite_ok_eq h ok_none_ne_false
          obtain ⟨hf1, h⟩ := ite_ok_eq h ok_none_ne_false
          obtain ⟨hf2, _⟩ := ite_ok_eq h ok_none_ne_false
          exact Or.inr (Or.inl ⟨hlen3, ho, hf1, hf2⟩)
        · rcases h with ⟨h2', _⟩ | ⟨_, ho, hf1, hf2⟩ | ⟨h5', _⟩
          · scalar_tac
          · have hne : ¬ (111#u8 = 121#u8) := by decide
            simp only [ho, hne, hf1, hf2, ↓reduceIte]
          · scalar_tac
      · by_cases h4 : Slice.len input = 4#usize
        · have hlen4 : input.val.length = 4 := by scalar_tac
          rw [bool_word_parse_len4 input h2 h3 h4 (by scalar_tac) (by scalar_tac) (by scalar_tac) (by scalar_tac)]
          exact iff_of_impossible
            (ite_ne_of_branches (ite_ne_of_branches (ite_ne_of_branches
              (ite_ne_of_branches ok_true_ne_false ok_none_ne_false)
              ok_none_ne_false) ok_none_ne_false) ok_none_ne_false)
            (fun h => by rcases h with ⟨h2', _⟩ | ⟨h3', _⟩ | ⟨h5', _⟩ <;> scalar_tac)
        · by_cases h5 : Slice.len input = 5#usize
          · have hlen5 : input.val.length = 5 := by scalar_tac
            rw [bool_word_parse_len5 input h2 h3 h4 h5 (by scalar_tac) (by scalar_tac) (by scalar_tac)
              (by scalar_tac) (by scalar_tac)]
            refine ⟨fun h => ?_, fun h => ?_⟩
            · obtain ⟨hf, h⟩ := ite_ok_eq h ok_none_ne_false
              obtain ⟨ha, h⟩ := ite_ok_eq h ok_none_ne_false
              obtain ⟨hl, h⟩ := ite_ok_eq h ok_none_ne_false
              obtain ⟨hs, h⟩ := ite_ok_eq h ok_none_ne_false
              obtain ⟨he, _⟩ := ite_ok_eq h ok_none_ne_false
              exact Or.inr (Or.inr ⟨hlen5, hf, ha, hl, hs, he⟩)
            · rcases h with ⟨h2', _⟩ | ⟨h3', _⟩ | ⟨_, hf, ha, hl, hs, he⟩
              · scalar_tac
              · scalar_tac
              · simp only [hf, ha, hl, hs, he, ↓reduceIte]
          · rw [bool_word_parse_other input h2 h3 h4 h5]
            exact iff_of_impossible ok_none_ne_false (fun h => by
              rcases h with ⟨hl2, _⟩ | ⟨hl3, _⟩ | ⟨hl5, _⟩
              · exact h2 (by scalar_tac)
              · exact h3 (by scalar_tac)
              · exact h5 (by scalar_tac))

end fraktor_config_domain

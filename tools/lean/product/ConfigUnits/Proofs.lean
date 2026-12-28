-- SPDX-License-Identifier: Apache-2.0
import ConfigUnits.Funs

/-! Formal proofs for `fraktor-config-kernel-domain::units` (#1010, all 14 theorems of `ConfigUnits`). -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_kernel_domain
open units.decimal_quantity units.duration_unit units.memory_size units.memory_unit units.unit_error units.unit_suffix

private theorem u64_max_val : core.num.U64.MAX.val = U64.max := by simp [core.num.U64.MAX, U64.rMax, U64.max, U64.numBits, UScalarTy.numBits]
private theorem u128_max_nat : U128.max = 2 ^ 128 - 1 := by simp [U128.max, U128.numBits, UScalarTy.numBits]
/-- Narrowing `MemorySize` to `u64` succeeds iff `bytes ≤ u64::MAX` and fails with `Overflow` otherwise. -/
theorem memory_size_narrow_iff_le_u64_max (size : MemorySize) :
    ((∃ n : Std.U64, MemorySize.to_bytes_u64 size = ok (.Ok n) ∧ n.val = size.bytes.val) ↔ size.bytes.val ≤ U64.max) ∧
    (MemorySize.to_bytes_u64 size = ok (.Err .Overflow) ↔ U64.max < size.bytes.val) := by
  unfold MemorySize.to_bytes_u64
  have hcast : (UScalar.cast .U128 core.num.U64.MAX).val = U64.max := by rw [UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide), u64_max_val]
  by_cases hle : size.bytes ≤ UScalar.cast .U128 core.num.U64.MAX
  · have hle_n : size.bytes.val ≤ U64.max := by have : size.bytes.val ≤ (UScalar.cast .U128 core.num.U64.MAX).val := hle; rw [hcast] at this; exact this
    simp only [lift, bind_ok, hle, ↓reduceIte]; exact ⟨⟨fun _ => hle_n, fun _ => ⟨UScalar.cast .U64 size.bytes, rfl, by scalar_tac⟩⟩, ⟨fun h => by simp at h, fun h => by scalar_tac⟩⟩
  · have hgt_n : U64.max < size.bytes.val := by have : ¬ (size.bytes.val ≤ (UScalar.cast .U128 core.num.U64.MAX).val) := hle; rw [hcast] at this; exact Nat.lt_of_not_ge this
    simp only [lift, bind_ok, hle, ↓reduceIte]; exact ⟨⟨fun ⟨_, h, _⟩ => by simp at h, fun h => by scalar_tac⟩, ⟨fun _ => hgt_n, fun _ => trivial⟩⟩
/-- Documented lowercase duration codes map to exact `DurationUnit` multipliers; others fail. -/
theorem duration_lookup_documented :
    (UnitSuffix.lookup_duration false 0#u8 = ok (.Ok .Milliseconds) ∧ DurationUnit.nanos_per_unit .Milliseconds = ok 1000000#u128) ∧
    (UnitSuffix.lookup_duration false 1#u8 = ok (.Ok .Nanoseconds) ∧ DurationUnit.nanos_per_unit .Nanoseconds = ok 1#u128) ∧
    (UnitSuffix.lookup_duration false 2#u8 = ok (.Ok .Microseconds) ∧ DurationUnit.nanos_per_unit .Microseconds = ok 1000#u128) ∧
    (UnitSuffix.lookup_duration false 3#u8 = ok (.Ok .Milliseconds) ∧ DurationUnit.nanos_per_unit .Milliseconds = ok 1000000#u128) ∧
    (UnitSuffix.lookup_duration false 4#u8 = ok (.Ok .Seconds) ∧ DurationUnit.nanos_per_unit .Seconds = ok 1000000000#u128) ∧
    (UnitSuffix.lookup_duration false 5#u8 = ok (.Ok .Minutes) ∧ DurationUnit.nanos_per_unit .Minutes = ok 60000000000#u128) ∧
    (UnitSuffix.lookup_duration false 6#u8 = ok (.Ok .Hours) ∧ DurationUnit.nanos_per_unit .Hours = ok 3600000000000#u128) ∧
    (UnitSuffix.lookup_duration false 7#u8 = ok (.Ok .Days) ∧ DurationUnit.nanos_per_unit .Days = ok 86400000000000#u128) ∧
    (∀ code : Std.U8, 7 < code.val → UnitSuffix.lookup_duration false code = ok (.Err .UnknownUnit)) := by
  refine ⟨⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, fun code hgt => ?_⟩
  unfold UnitSuffix.lookup_duration; simp only [Bool.false_eq_true, ↓reduceIte]; split <;> first | rfl | (exfalso; revert hgt; decide)
private theorem has_ascii_uppercase_loop_spec (bytes : Slice Std.U8) :
    ∀ (rest : List Std.U8) (i : Std.Usize), bytes.val.drop i.val = rest →
      UnitSuffix.has_ascii_uppercase_loop bytes i ⦃ b => b = true ↔ ∃ c ∈ rest, 65 ≤ c.val ∧ c.val ≤ 90 ⦄ := by
  intro rest; induction rest with
  | nil => intro i hdrop; rw [UnitSuffix.has_ascii_uppercase_loop]; have : bytes.val.length ≤ i.val := List.drop_eq_nil_iff.mp hdrop; have hnot : ¬ (i < Slice.len bytes) := (by scalar_tac); simp only [hnot, ↓reduceIte, WP.spec_ok]; simp
  | cons c rest ih =>
    intro i hdrop; rw [UnitSuffix.has_ascii_uppercase_loop]
    have hlen : i.val < bytes.val.length := (by by_contra h; rw [List.drop_eq_nil_iff.mpr (Nat.le_of_not_lt h)] at hdrop; cases hdrop)
    have hcons := List.drop_eq_getElem_cons hlen; rw [hdrop] at hcons; injection hcons with hc hrest
    have hlt : i < Slice.len bytes := (by scalar_tac); have hidx : Slice.index_usize bytes i = ok c := (by simp [Slice.index_usize, hlen, hc])
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    have hstep : ¬ (65 ≤ c.val ∧ c.val ≤ 90) → (do let i2 ← i + 1#usize; UnitSuffix.has_ascii_uppercase_loop bytes i2) ⦃ b => b = true ↔ ∃ x ∈ c :: rest, 65 ≤ x.val ∧ x.val ≤ 90 ⦄ := by
      intro hnotc; step as ⟨i2, hi2⟩; have hdrop2 : bytes.val.drop i2.val = rest := (by have : i2.val = i.val + 1 := (by scalar_tac); rw [this, hrest])
      refine WP.spec_mono (ih i2 hdrop2) (fun b hb => by
        rw [hb]; refine ⟨fun ⟨x, hx, h1, h2⟩ => ⟨x, List.mem_cons_of_mem c hx, h1, h2⟩, fun ⟨x, hx, h1, h2⟩ => ?_⟩
        rcases List.mem_cons.mp hx with hxc | hmem
        · subst hxc; exact absurd ⟨h1, h2⟩ hnotc
        · exact ⟨x, hmem, h1, h2⟩)
    by_cases hge : c ≥ 65#u8
    · simp only [hge, ↓reduceIte]; by_cases hle : c ≤ 90#u8
      · simp only [hle, ↓reduceIte, WP.spec_ok]; exact ⟨fun _ => ⟨c, List.mem_cons_self, by scalar_tac, by scalar_tac⟩, fun _ => trivial⟩
      · simp only [hle, ↓reduceIte]; exact hstep (fun h => hle (by scalar_tac))
    · simp only [hge, ↓reduceIte]; exact hstep (fun h => hge (by scalar_tac))
/-- Any ASCII uppercase byte (`A..=Z`) is flagged and rejected with `UnknownUnit`. -/
theorem duration_lookup_rejects_uppercase (bytes : Slice Std.U8) (code : Std.U8) :
    (UnitSuffix.has_ascii_uppercase bytes ⦃ b => b = true ↔ ∃ c ∈ bytes.val, 65 ≤ c.val ∧ c.val ≤ 90 ⦄) ∧ UnitSuffix.lookup_duration true code = ok (.Err .UnknownUnit) :=
  ⟨has_ascii_uppercase_loop_spec bytes bytes.val 0#usize (by simp), rfl⟩
/-- Documented memory-size exponents `0..=8` succeed; exponents `> 8` return `UnknownUnit`. -/
theorem memory_lookup_documented (binary : Bool) (exponent : Std.U8) :
    (exponent.val ≤ 8 → UnitSuffix.lookup_memory binary exponent = ok (.Ok ⟨binary, exponent⟩)) ∧ (8 < exponent.val → UnitSuffix.lookup_memory binary exponent = ok (.Err .UnknownUnit)) := by
  unfold UnitSuffix.lookup_memory MemoryUnit.new
  exact ⟨fun h => by have hle : exponent ≤ 8#u8 := (by scalar_tac); simp only [hle, ↓reduceIte], fun h => by have hnot : ¬ (exponent ≤ 8#u8) := (by scalar_tac); simp only [hnot, ↓reduceIte]⟩

private theorem bytes_per_unit_loop_spec (exp : Std.U8) (base : Std.U128) (hexp : exp.val ≤ 8) (hbase : base.val ≤ 1024) :
    ∀ (k : Nat) (acc : Std.U128) (i1 : Std.U8), i1.val + k = exp.val → acc.val = base.val ^ i1.val →
      MemoryUnit.bytes_per_unit_loop exp base acc i1 ⦃ m => m.val = base.val ^ exp.val ⦄ := by
  intro k; induction k with
  | zero => intro acc i1 hi hacc; rw [MemoryUnit.bytes_per_unit_loop]; have hnot : ¬ (i1 < exp) := (by scalar_tac); have heq : i1.val = exp.val := (by scalar_tac); simp only [hnot, ↓reduceIte, WP.spec_ok, hacc, heq]
  | succ k ih =>
    intro acc i1 hi hacc; rw [MemoryUnit.bytes_per_unit_loop]
    have hlt : i1 < exp := (by scalar_tac); have hlt8 : i1 < 8#u8 := (by scalar_tac); simp only [hlt, hlt8, ↓reduceIte]
    have : acc.val * base.val ≤ U128.max := by rw [hacc, ← Nat.pow_succ, u128_max_nat]; exact Nat.le_trans (Nat.pow_le_pow_left hbase _) (Nat.le_trans (Nat.pow_le_pow_right (by decide) (by scalar_tac)) (by decide : 1024 ^ 8 ≤ 2 ^ 128 - 1))
    step as ⟨acc1, hacc1⟩; step as ⟨i2, hi2⟩; exact ih acc1 i2 (by scalar_tac) (by rw [hacc1, hacc, ← Nat.pow_succ]; congr 1; scalar_tac)

/-- Every binary memory unit with exponent `e ≤ 8` has multiplier `1024 ^ e`. -/
theorem binary_multiplier_pow_1024 (u : MemoryUnit) (hbin : u.binary = true) (hexp : u.exponent.val ≤ 8) : MemoryUnit.bytes_per_unit u ⦃ m => m.val = 1024 ^ u.exponent.val ⦄ := by
  unfold MemoryUnit.bytes_per_unit; simp only [hbin, ↓reduceIte, bind_ok]; exact bytes_per_unit_loop_spec u.exponent 1024#u128 hexp (by decide) u.exponent.val 1#u128 0#u8 (by simp) (by simp)
/-- Every decimal memory unit with exponent `e ≤ 8` has multiplier `1000 ^ e`. -/
theorem decimal_multiplier_pow_1000 (u : MemoryUnit) (hdec : u.binary = false) (hexp : u.exponent.val ≤ 8) : MemoryUnit.bytes_per_unit u ⦃ m => m.val = 1000 ^ u.exponent.val ⦄ := by
  unfold MemoryUnit.bytes_per_unit; simp only [hdec, Bool.false_eq_true, ↓reduceIte, bind_ok]; exact bytes_per_unit_loop_spec u.exponent 1000#u128 hexp (by decide) u.exponent.val 1#u128 0#u8 (by simp) (by simp)
/-- Binary kibibyte (`binary = true, exponent = 1`) equals `1024` bytes. -/
theorem kibi_is_1024 : MemoryUnit.bytes_per_unit ⟨true, 1#u8⟩ ⦃ m => m = 1024#u128 ⦄ := WP.spec_mono (binary_multiplier_pow_1024 ⟨true, 1#u8⟩ rfl (by decide)) (fun _ h => by scalar_tac)
/-- Decimal kilobyte (`binary = false, exponent = 1`) equals `1000` bytes. -/
theorem kilo_is_1000 : MemoryUnit.bytes_per_unit ⟨false, 1#u8⟩ ⦃ m => m = 1000#u128 ⦄ := WP.spec_mono (decimal_multiplier_pow_1000 ⟨false, 1#u8⟩ rfl (by decide)) (fun _ h => by scalar_tac)
private theorem div_wide_by_10_exact (hi lo : Nat) (hlo : lo < 2 ^ 128) :
    let new_lo := hi % 10 * 34028236692093846346337460743176821145 + lo / 10 + (hi % 10 * 6 + lo % 10) / 10
    new_lo < 2 ^ 128 ∧ hi / 10 * 2 ^ 128 + new_lo = (hi * 2 ^ 128 + lo) / 10 := by
  dsimp only; set Q := 34028236692093846346337460743176821145; set qh := hi / 10; set rh := hi % 10
  set ql := lo / 10; set rl := lo % 10; set c := (rh * 6 + rl) / 10; set new_lo := rh * Q + ql + c
  have h10 : 0 < 10 := (by decide); have h2_128 : 2 ^ 128 = 10 * Q + 6 := (by decide)
  have hhi_eq := Nat.div_add_mod hi 10; have hlo_eq := Nat.div_add_mod lo 10; have hc_eq := Nat.div_add_mod (rh * 6 + rl) 10
  have hsub : 10 * new_lo + (rh * 6 + rl) % 10 = rh * 2 ^ 128 + lo := by
    calc 10 * new_lo + (rh * 6 + rl) % 10 = rh * (10 * Q) + 10 * ql + (10 * c + (rh * 6 + rl) % 10) := by scalar_tac
      _ = rh * (10 * Q + 6) + (10 * ql + rl) := by rw [hc_eq]; scalar_tac
      _ = rh * 2 ^ 128 + lo := by rw [← h2_128, hlo_eq]
  have hmain : 10 * (qh * 2 ^ 128 + new_lo) + (rh * 6 + rl) % 10 = hi * 2 ^ 128 + lo := by
    calc 10 * (qh * 2 ^ 128 + new_lo) + (rh * 6 + rl) % 10 = (10 * qh) * 2 ^ 128 + (10 * new_lo + (rh * 6 + rl) % 10) := by scalar_tac
      _ = (10 * qh + rh) * 2 ^ 128 + lo := by rw [hsub]; scalar_tac
      _ = hi * 2 ^ 128 + lo := by rw [hhi_eq]
  have hm : rh * 2 ^ 128 ≤ 9 * 2 ^ 128 := Nat.mul_le_mul_right _ (Nat.le_of_lt_succ (Nat.mod_lt hi h10))
  exact ⟨Nat.lt_of_mul_lt_mul_left (a := 10) (by scalar_tac), by rw [← hmain, Nat.mul_add_div h10, Nat.div_eq_of_lt (Nat.mod_lt _ h10), Nat.add_zero]⟩
private theorem to_scaled_loop_spec :
    ∀ (k : Nat) (lo hi : Std.U128) (rem_scale : Std.U8), rem_scale.val = k →
      DecimalQuantity.to_scaled_u128_loop lo hi rem_scale ⦃ r => r.2.val * 2 ^ 128 + r.1.val = (hi.val * 2 ^ 128 + lo.val) / 10 ^ k ⦄ := by
  intro k; induction k with
  | zero => intro lo hi rem_scale hk; rw [DecimalQuantity.to_scaled_u128_loop]; have hnot : ¬ (rem_scale > 0#u8) := (by scalar_tac); simp only [hnot, ↓reduceIte, WP.spec_ok, Nat.pow_zero, Nat.div_one]
  | succ k ih =>
    intro lo hi rem_scale hk; rw [DecimalQuantity.to_scaled_u128_loop]; have hgt : rem_scale > 0#u8 := (by scalar_tac); simp only [hgt, ↓reduceIte]
    have ⟨hbound, hdiv⟩ := div_wide_by_10_exact hi.val lo.val lo.hBounds
    step as ⟨q_hi, hq_hi⟩; step as ⟨r_hi, hr_hi⟩; step as ⟨q_lo, hq_lo⟩; step as ⟨r_lo, hr_lo⟩
    have hr_hi_lt : r_hi.val < 10 := by rw [hr_hi]; exact Nat.mod_lt _ (by decide)
    have hr_lo_lt : r_lo.val < 10 := by rw [hr_lo]; exact Nat.mod_lt _ (by decide)
    step as ⟨i, hi_eq⟩; step as ⟨i1, hi1_eq⟩; step as ⟨carry, hcarry⟩; have : r_hi.val * 34028236692093846346337460743176821145 ≤ U128.max := by rw [u128_max_nat]; have := Nat.mul_le_mul_right 34028236692093846346337460743176821145 (Nat.le_of_lt_succ hr_hi_lt); scalar_tac
    step as ⟨i2, hi2_eq⟩; have : i2.val + q_lo.val ≤ U128.max := by rw [hi2_eq, hr_hi, hq_lo, u128_max_nat]; scalar_tac
    step as ⟨i3, hi3_eq⟩; have : i3.val + carry.val ≤ U128.max := by rw [hi3_eq, hi2_eq, hr_hi, hq_lo, hcarry, hi1_eq, hi_eq, hr_hi, hr_lo, u128_max_nat]; scalar_tac
    step as ⟨lo1, hlo1⟩; step as ⟨rem_scale1, hrem1⟩
    exact WP.spec_mono (ih lo1 q_hi rem_scale1 (by scalar_tac)) (fun r hr => by rw [hr, show q_hi.val * 2 ^ 128 + lo1.val = (hi.val * 2 ^ 128 + lo.val) / 10 by rw [hq_hi, hlo1, hi3_eq, hi2_eq, hcarry, hi1_eq, hi_eq, hr_hi, hq_lo, hr_lo]; exact hdiv, Nat.div_div_eq_div_mul, ← Nat.pow_succ'])
private theorem mul_wide_exact (a b : Nat) (ha : a < 2 ^ 128) (hb : b < 2 ^ 128) :
    let P := 18446744073709551616; let p0 := a % P * (b % P); let p1 := a % P * (b / P); let p2 := a / P * (b % P); let p3 := a / P * (b / P)
    let mid := p0 / P + p1 % P + p2 % P; let lo := p0 % P + mid % P * P; let hi := p3 + p1 / P + p2 / P + mid / P
    p0 < 2 ^ 128 ∧ p1 < 2 ^ 128 ∧ p2 < 2 ^ 128 ∧ p3 < 2 ^ 128 ∧ mid < 2 ^ 128 ∧ lo < 2 ^ 128 ∧ hi < 2 ^ 128 ∧ hi * 2 ^ 128 + lo = a * b := by
  dsimp only; set P := 18446744073709551616; set p0 := a % P * (b % P); set p1 := a % P * (b / P); set p2 := a / P * (b % P); set p3 := a / P * (b / P); set mid := p0 / P + p1 % P + p2 % P
  have hPpos : 0 < P := by decide
  have hP2 : P * P = 2 ^ 128 := by decide
  have ha_lo := Nat.mod_lt a hPpos; have hb_lo := Nat.mod_lt b hPpos
  have ha_hi : a / P < P := (by rw [Nat.div_lt_iff_lt_mul hPpos, hP2]; exact ha)
  have hb_hi : b / P < P := (by rw [Nat.div_lt_iff_lt_mul hPpos, hP2]; exact hb)
  have mul_lt : ∀ x y, x < P → y < P → x * y < 2 ^ 128 := fun x y hx hy => (by have := Nat.mul_le_mul (Nat.le_of_lt_succ hx) (Nat.le_of_lt_succ hy); scalar_tac)
  have hp0 := mul_lt _ _ ha_lo hb_lo; have hp1 := mul_lt _ _ ha_lo hb_hi; have hp2 := mul_lt _ _ ha_hi hb_lo; have hp3 := mul_lt _ _ ha_hi hb_hi
  have hp0_div : p0 / P < P := (by rw [Nat.div_lt_iff_lt_mul hPpos, hP2]; exact hp0); have hp1_div : p1 / P < P := (by rw [Nat.div_lt_iff_lt_mul hPpos, hP2]; exact hp1)
  have hp2_div : p2 / P < P := (by rw [Nat.div_lt_iff_lt_mul hPpos, hP2]; exact hp2); have hp1_mod := Nat.mod_lt p1 hPpos; have hp2_mod := Nat.mod_lt p2 hPpos; have hp0_mod := Nat.mod_lt p0 hPpos
  have hmid_div : mid / P < 3 := (by rw [Nat.div_lt_iff_lt_mul hPpos]; scalar_tac); have hmid_mod := Nat.mod_lt mid hPpos
  have hlo_lt : p0 % P + mid % P * P < 2 ^ 128 := (by have := Nat.mul_le_mul_right P (Nat.le_of_lt_succ hmid_mod); scalar_tac)
  have hhi_lt : p3 + p1 / P + p2 / P + mid / P < 2 ^ 128 := (by have := Nat.mul_le_mul (Nat.le_of_lt_succ ha_hi) (Nat.le_of_lt_succ hb_hi); scalar_tac)
  refine ⟨hp0, hp1, hp2, hp3, by scalar_tac, hlo_lt, hhi_lt, ?_⟩
  calc (p3 + p1 / P + p2 / P + mid / P) * 2 ^ 128 + (p0 % P + mid % P * P) = (p3 + p1 / P + p2 / P + mid / P) * (P * P) + (p0 % P + mid % P * P) := by rw [← hP2]
    _ = p3 * (P * P) + (p1 / P * P) * P + (p2 / P * P) * P + (mid / P * P + mid % P) * P + p0 % P := by simp only [Nat.add_mul, Nat.mul_assoc]; ac_rfl
    _ = p3 * (P * P) + (p1 / P * P) * P + (p2 / P * P) * P + (p0 / P + p1 % P + p2 % P) * P + p0 % P := by rw [Nat.div_add_mod' mid P]
    _ = p3 * (P * P) + (p1 / P * P + p1 % P) * P + (p2 / P * P + p2 % P) * P + (p0 / P * P + p0 % P) := by simp only [Nat.add_mul, Nat.mul_assoc]; ac_rfl
    _ = p3 * (P * P) + p1 * P + p2 * P + p0 := by rw [Nat.div_add_mod' p1 P, Nat.div_add_mod' p2 P, Nat.div_add_mod' p0 P]
    _ = (a / P * P + a % P) * (b / P * P + b % P) := by simp only [p0, p1, p2, p3, Nat.add_mul, Nat.mul_add, Nat.mul_assoc]; ac_rfl
    _ = a * b := by rw [Nat.div_add_mod' a P, Nat.div_add_mod' b P]

private theorem to_scaled_u128_spec (q : DecimalQuantity) (multiplier : Std.U128) :
    DecimalQuantity.to_scaled_u128 q multiplier ⦃ r =>
      let exact := (q.mantissa.val * multiplier.val) / 10 ^ q.scale.val
      (exact ≤ U128.max ∧ ∃ n : Std.U128, r = .Ok n ∧ n.val = exact) ∨ (U128.max < exact ∧ r = .Err .Overflow) ⦄ := by
  unfold DecimalQuantity.to_scaled_u128
  by_cases hm0 : q.mantissa = 0#u128
  · simp only [hm0, ↓reduceIte, WP.spec_ok]; left; exact ⟨by simp, 0#u128, rfl, by simp⟩
  · simp only [hm0, ↓reduceIte]
    by_cases hmult0 : multiplier = 0#u128
    · simp only [hmult0, ↓reduceIte, WP.spec_ok]; left; exact ⟨by simp, 0#u128, rfl, by simp⟩
    · simp only [hmult0, ↓reduceIte]
      obtain ⟨hp0, hp1, hp2, hp3, hmid, hlo_lt, hhi_lt, hprod_eq⟩ := mul_wide_exact q.mantissa.val multiplier.val q.mantissa.hBounds multiplier.hBounds
      step as ⟨a_lo, ha_lo⟩; step as ⟨a_hi, ha_hi⟩; step as ⟨b_lo, hb_lo⟩; step as ⟨b_hi, hb_hi⟩; have : a_lo.val * b_lo.val ≤ U128.max := (by rw [ha_lo, hb_lo, u128_max_nat]; scalar_tac)
      step as ⟨p0, hp0_eq⟩; have : a_lo.val * b_hi.val ≤ U128.max := (by rw [ha_lo, hb_hi, u128_max_nat]; scalar_tac); step as ⟨p1, hp1_eq⟩; have : a_hi.val * b_lo.val ≤ U128.max := (by rw [ha_hi, hb_lo, u128_max_nat]; scalar_tac)
      step as ⟨p2, hp2_eq⟩; have : a_hi.val * b_hi.val ≤ U128.max := (by rw [ha_hi, hb_hi, u128_max_nat]; scalar_tac); step as ⟨p3, hp3_eq⟩; step as ⟨i, hi_eq⟩; step as ⟨i1, hi1_eq⟩
      have : i.val + i1.val ≤ U128.max := (by rw [hi_eq, hi1_eq, hp0_eq, hp1_eq, ha_lo, hb_lo, hb_hi, u128_max_nat]; scalar_tac); step as ⟨i2, hi2_eq⟩; step as ⟨i3, hi3_eq⟩
      have : i2.val + i3.val ≤ U128.max := (by rw [hi2_eq, hi_eq, hi1_eq, hi3_eq, hp0_eq, hp1_eq, hp2_eq, ha_lo, ha_hi, hb_lo, hb_hi, u128_max_nat]; scalar_tac); step as ⟨mid, hmid_eq⟩; step as ⟨i4, hi4_eq⟩; step as ⟨i5, hi5_eq⟩
      have : i5.val * 18446744073709551616 ≤ U128.max := (by rw [hi5_eq, hmid_eq, hi2_eq, hi_eq, hi1_eq, hi3_eq, hp0_eq, hp1_eq, hp2_eq, ha_lo, ha_hi, hb_lo, hb_hi, u128_max_nat]; scalar_tac); step as ⟨i6, hi6_eq⟩
      have : i4.val + i6.val ≤ U128.max := (by rw [hi4_eq, hi6_eq, hi5_eq, hmid_eq, hi2_eq, hi_eq, hi1_eq, hi3_eq, hp0_eq, hp1_eq, hp2_eq, ha_lo, ha_hi, hb_lo, hb_hi, u128_max_nat]; scalar_tac); step as ⟨lo, hlo_eq⟩; step as ⟨i7, hi7_eq⟩
      have : p3.val + i7.val ≤ U128.max := (by rw [hp3_eq, hi7_eq, hp1_eq, ha_lo, ha_hi, hb_hi, u128_max_nat]; scalar_tac); step as ⟨i8, hi8_eq⟩; step as ⟨i9, hi9_eq⟩
      have : i8.val + i9.val ≤ U128.max := (by rw [hi8_eq, hp3_eq, hi7_eq, hi9_eq, hp1_eq, hp2_eq, ha_lo, ha_hi, hb_lo, hb_hi, u128_max_nat]; scalar_tac); step as ⟨i10, hi10_eq⟩; step as ⟨i11, hi11_eq⟩
      have : i10.val + i11.val ≤ U128.max := (by rw [hi10_eq, hi8_eq, hp3_eq, hi7_eq, hi9_eq, hi11_eq, hmid_eq, hi2_eq, hi_eq, hi1_eq, hi3_eq, hp0_eq, hp1_eq, hp2_eq, ha_lo, ha_hi, hb_lo, hb_hi, u128_max_nat]; scalar_tac); step as ⟨hi, hhi_eq⟩
      have hwide : hi.val * 2 ^ 128 + lo.val = q.mantissa.val * multiplier.val := (by rw [hhi_eq, hi10_eq, hi8_eq, hp3_eq, hi7_eq, hi9_eq, hi11_eq, hlo_eq, hi4_eq, hi6_eq, hi5_eq, hmid_eq, hi2_eq, hi_eq, hi1_eq, hi3_eq, hp0_eq, hp1_eq, hp2_eq, ha_lo, ha_hi, hb_lo, hb_hi]; exact hprod_eq)
      refine WP.spec_bind (to_scaled_loop_spec q.scale.val lo hi q.scale rfl) (fun r hloop => ?_)
      rcases r with ⟨lo1, hi1⟩; dsimp only at hloop; rw [hwide] at hloop
      change (if hi1 = 0#u128 then ok (core.result.Result.Ok lo1) else ok (core.result.Result.Err UnitError.Overflow)) ⦃ _ => _ ⦄
      by_cases hhi0 : hi1 = 0#u128
      · simp only [hhi0, ↓reduceIte, WP.spec_ok]; have h0 : hi1.val = 0 := (by rw [hhi0]; rfl); rw [h0, Nat.zero_mul, Nat.zero_add] at hloop; left; exact ⟨by scalar_tac, lo1, rfl, hloop⟩
      · simp only [hhi0, ↓reduceIte, WP.spec_ok]; right; refine ⟨?_, trivial⟩
        have : 2 ^ 128 ≤ hi1.val * 2 ^ 128 := Nat.le_trans (Nat.le_of_eq (Nat.one_mul _).symm) (Nat.mul_le_mul_right _ (by scalar_tac))
        rw [← hloop, u128_max_nat]; scalar_tac

/-- Integer quantities (`scale = 0`) convert to `mantissa * multiplier` when in range. -/
theorem integer_converts_exactly (q : DecimalQuantity) (multiplier : Std.U128) (hscale : q.scale = 0#u8) (hfit : q.mantissa.val * multiplier.val ≤ U128.max) :
    DecimalQuantity.to_scaled_u128 q multiplier ⦃ r => ∃ n : Std.U128, r = .Ok n ∧ n.val = q.mantissa.val * multiplier.val ⦄ := by
  refine WP.spec_mono (to_scaled_u128_spec q multiplier) (fun _ hr => ?_); have hs0 : q.scale.val = 0 := by rw [hscale]; rfl
  simp only [hs0, Nat.pow_zero, Nat.div_one] at hr; exact hr.elim (fun ⟨_, n, hok, hval⟩ => ⟨n, hok, hval⟩) (fun ⟨hgt, _⟩ => absurd hfit (Nat.not_le_of_gt hgt))
/-- Fractional quantities truncate toward zero to `floor(mantissa * multiplier / 10^scale)`. -/
theorem fraction_truncates_toward_zero (q : DecimalQuantity) (multiplier : Std.U128) (hfit : (q.mantissa.val * multiplier.val) / 10 ^ q.scale.val ≤ U128.max) :
    DecimalQuantity.to_scaled_u128 q multiplier ⦃ r => ∃ n : Std.U128, r = .Ok n ∧ n.val = (q.mantissa.val * multiplier.val) / 10 ^ q.scale.val ⦄ :=
  WP.spec_mono (to_scaled_u128_spec q multiplier) (fun _ hr => hr.elim (fun ⟨_, n, hok, hval⟩ => ⟨n, hok, hval⟩) (fun ⟨hgt, _⟩ => absurd hfit (Nat.not_le_of_gt hgt)))
/-- Every successful conversion is strictly within one target unit of the exact rational value. -/
theorem fraction_within_one_unit (q : DecimalQuantity) (multiplier : Std.U128) (n : Std.U128) (hok : DecimalQuantity.to_scaled_u128 q multiplier = ok (.Ok n)) :
    n.val * 10 ^ q.scale.val ≤ q.mantissa.val * multiplier.val ∧ q.mantissa.val * multiplier.val < (n.val + 1) * 10 ^ q.scale.val := by
  have hspec := to_scaled_u128_spec q multiplier; rw [hok, WP.spec_ok] at hspec; rcases hspec with ⟨_, m, hmeq, hval⟩ | ⟨_, herr⟩
  · injection hmeq with hnm; subst hnm; rw [hval]; have := Nat.div_add_mod' (q.mantissa.val * multiplier.val) (10 ^ q.scale.val); have := Nat.mod_lt (q.mantissa.val * multiplier.val) (Nat.pow_pos (n := q.scale.val) (by decide : 0 < 10)); refine ⟨Nat.div_mul_le_self _ _, ?_⟩; rw [Nat.succ_mul]; scalar_tac
  · cases herr
/-- Conversion terminates and returns `Overflow` iff the exact truncated value exceeds `u128::MAX`. -/
theorem overflow_iff_exceeds_range (q : DecimalQuantity) (multiplier : Std.U128) :
    DecimalQuantity.to_scaled_u128 q multiplier ⦃ r => r = .Err .Overflow ↔ U128.max < (q.mantissa.val * multiplier.val) / 10 ^ q.scale.val ⦄ := by
  refine WP.spec_mono (to_scaled_u128_spec q multiplier) (fun _ hr => ?_)
  rcases hr with ⟨hle, _, rfl, _⟩ | ⟨hgt, rfl⟩
  · exact ⟨fun h => (by cases h), fun hgt => absurd hle (Nat.not_le_of_gt hgt)⟩
  · exact ⟨fun _ => hgt, fun _ => rfl⟩
/-- Zero mantissa or zero multiplier always converts to exact zero in any unit and scale. -/
theorem zero_is_zero (q : DecimalQuantity) (multiplier : Std.U128) (hzero : q.mantissa = 0#u128 ∨ multiplier = 0#u128) : DecimalQuantity.to_scaled_u128 q multiplier = ok (.Ok 0#u128) := by
  unfold DecimalQuantity.to_scaled_u128; rcases hzero with hm | hmult
  · simp [hm]
  · by_cases hm : q.mantissa = 0#u128 <;> simp [hm, hmult]
/-- Any negative duration quantity is rejected with `UnitError.NegativeValue` (design OD-10). -/
theorem negative_duration_rejected (q : DecimalQuantity) (unit : DurationUnit) (hneg : q.negative = true) : DecimalQuantity.to_unsigned_duration_nanos q unit = ok (.Err .NegativeValue) := by
  unfold DecimalQuantity.to_unsigned_duration_nanos; simp [hneg]

end fraktor_config_kernel_domain

/-
Proofs about `LookoutRound` (`crates/actor/kernel-domain/src/executor/lookout_round.rs`, #3321).

| what a round promises | theorem |
|---|---|
| it starts with the base time that it was made with | `new_keeps_the_base` |
| each holder adds the base time, up to the largest `u64` | `millis_spec` |
| the conversion of the count loses nothing | `the_count_is_kept` |
| nobody holds: no time | `no_holder_takes_no_time` |
| the lookout alone: the base time | `one_holder_takes_the_base` |
| with a holder it never lasts less than the base time | `a_held_round_lasts_the_base_at_least` |
| one more holder never makes it shorter | `more_holders_never_shorten_a_round` |
| past the limit it stays at the largest `u64` | `a_round_beyond_the_limit_lasts_the_longest_time` |

They hold for every `u64` base and every `usize` count, on targets of 32 and of 64 bits.
-/
import LookoutRound.Funs
import LookoutRound.Spec

namespace LookoutRound.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain LookoutRound.Spec

abbrev Round := executor.lookout_round.LookoutRound

/- Informal: `usize` has 32 or 64 bits, so each of its values is below `2 ^ 64`. -/
theorem the_count_is_kept (holders : Usize) : (UScalar.cast .U64 holders).val = holders.val := by
  have hbound := holders.hBounds
  simp only [UScalar.cast_val_eq, UScalarTy.U64_numBits_eq]
  apply Nat.mod_eq_of_lt
  apply Nat.lt_of_lt_of_le hbound
  apply Nat.pow_le_pow_right (by decide)
  cases System.Platform.numBits_eq <;> simp_all

private theorem longest_eq : longest 64 = U64.max := by
  simp [longest, U64.max_eq]

/- Informal: adding `base` once for each holder is a product. -/
private theorem full_round_eq (base holders : Nat) : fullRound base holders = base * holders := by
  induction holders with
  | zero => rfl
  | succ holders ih => rw [fullRound, ih, Nat.mul_succ]

/- Informal: the product fits and is the time, or it does not and `u64::MAX` is the smaller one. -/
private theorem millis_val (s : Round) (holders : Usize) :
    executor.lookout_round.LookoutRound.millis s holders ⦃ m =>
      m.val = min (longest 64) (fullRound s.base_millis.val holders.val) ⦄ := by
  have hmul := U64.checked_mul_bv_spec s.base_millis (UScalar.cast .U64 holders)
  rw [the_count_is_kept] at hmul
  rw [full_round_eq, longest_eq]
  unfold executor.lookout_round.LookoutRound.millis
  simp only [lift, bind_ok]
  split
  · rename_i hnone
    rw [hnone] at hmul
    rw [Nat.min_eq_left (Nat.le_of_lt hmul)]
    simp [core.num.U64.MAX, U64.rMax, U64.max, U64.numBits, UScalarTy.numBits]
  · rename_i hsome
    rw [hsome] at hmul
    rw [Nat.min_eq_right hmul.1]
    simpa only [WP.spec_ok] using hmul.2.1

/- Informal: `new` stores its argument. -/
theorem new_keeps_the_base (base : U64) :
    executor.lookout_round.LookoutRound.new base ⦃ s => s.base_millis = base ⦄ := by
  simp [executor.lookout_round.LookoutRound.new]

/- Informal: the smaller one of two numbers is the first or the second, whichever is not above. -/
theorem millis_spec (s : Round) (holders : Usize) :
    executor.lookout_round.LookoutRound.millis s holders ⦃ m =>
      Lasts 64 s.base_millis.val holders.val m.val ⦄ := by
  apply WP.spec_mono (millis_val s holders)
  intro m hm
  exact ⟨fun h => hm.trans (Nat.min_eq_right h), fun h => hm.trans (Nat.min_eq_left (Nat.le_of_lt h))⟩

/- Informal: a sum of nothing is zero. -/
theorem no_holder_takes_no_time (s : Round) (holders : Usize) (h : holders.val = 0) :
    executor.lookout_round.LookoutRound.millis s holders ⦃ m => m.val = 0 ⦄ := by
  apply WP.spec_mono (millis_val s holders)
  intro m hm
  simpa [h, fullRound] using hm

private theorem base_le_longest (s : Round) : s.base_millis.val ≤ longest 64 := by
  unfold longest
  scalar_tac

/- Informal: a base time is a `u64` itself, so the limit does not touch it. -/
theorem one_holder_takes_the_base (s : Round) (holders : Usize) (h : holders.val = 1) :
    executor.lookout_round.LookoutRound.millis s holders ⦃ m => m = s.base_millis ⦄ := by
  apply WP.spec_mono (millis_val s holders)
  intro m hm
  rw [h, full_round_eq, Nat.mul_one, Nat.min_eq_right (base_le_longest s)] at hm
  exact UScalar.eq_of_val_eq hm

/- Informal: with one holder or more the product is not below the base, and neither is the limit. So
a lookout that holds on to itself never spins. -/
theorem a_held_round_lasts_the_base_at_least (s : Round) (holders : Usize) (h : 0 < holders.val) :
    executor.lookout_round.LookoutRound.millis s holders ⦃ m => s.base_millis.val ≤ m.val ⦄ := by
  apply WP.spec_mono (millis_val s holders)
  intro m hm
  rw [hm, full_round_eq]
  exact Nat.le_min.mpr ⟨base_le_longest s, Nat.le_mul_of_pos_right _ h⟩

/- Informal: the product grows with the count, and the limit is the same for both. -/
theorem more_holders_never_shorten_a_round (s : Round) (few many : Usize)
    (h : few.val ≤ many.val) :
    executor.lookout_round.LookoutRound.millis s few ⦃ short =>
      executor.lookout_round.LookoutRound.millis s many ⦃ long => short.val ≤ long.val ⦄ ⦄ := by
  apply WP.spec_mono (millis_val s few)
  intro short hshort
  apply WP.spec_mono (millis_val s many)
  intro long hlong
  rw [hshort, hlong, full_round_eq, full_round_eq]
  exact Nat.le_min.mpr
    ⟨Nat.min_le_left _ _, Nat.le_trans (Nat.min_le_right _ _) (Nat.mul_le_mul_left _ h)⟩

/- Informal: the second half of `millis_spec`, with the limit named as `u64::MAX`. -/
theorem a_round_beyond_the_limit_lasts_the_longest_time (s : Round) (holders : Usize)
    (h : U64.max < s.base_millis.val * holders.val) :
    executor.lookout_round.LookoutRound.millis s holders ⦃ m => m.val = U64.max ⦄ := by
  apply WP.spec_mono (millis_val s holders)
  intro m hv
  rw [hv, full_round_eq, longest_eq]
  exact Nat.min_eq_left (Nat.le_of_lt h)

end LookoutRound.Proofs

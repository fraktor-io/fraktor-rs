import Mathlib.Tactic.NormNum
import Mathlib.Tactic.Positivity
import ExtensionSchedulerChoice.Funs
import ExtensionSchedulerChoice.Spec

/-! Proofs about `SchedulerChoice::decide`
(`crates/actor/kernel-domain/src/extension/scheduler_choice.rs`, #3274) against the Spec translated
from `crates/actor/kernel/specs/boundary/extension_scheduler_boundary.qnt`:

| `extension_scheduler_boundary.qnt` | theorem |
|---|---|
| `extensionFor`, and its use in `start` | `decide_refines` |
| `startEnds`, `tooCoarse` stays false | `a_coarser_system_makes_the_scheduler_a_dedicated_one` |
| `startEnds`, `needless` stays false | `a_dedicated_scheduler_means_that_the_system_is_coarser` |
| `SystemTick`: `Same` | `the_same_frequency_chooses_the_system` |
| `mutantStartDelegatesToACoarseScheduler` | `refutes_mutant_delegates_to_a_coarse_scheduler` |
| `mutantStartDedicatesBesideAFineScheduler` | `refutes_mutant_dedicates_beside_a_fine_scheduler` |

Both frequencies are any 64 bits, so no theorem leaves out an input. -/

namespace ExtensionSchedulerChoice.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open BackoffFactorRange.Spec ExtensionSchedulerChoice.Spec
open extension.scheduler_choice

/-! ## The order of the numbers and the order of their bits -/

private abbrev scaled (e f : Nat) : Nat := (if e = 0 then f else 2 ^ 52 + f) * 2 ^ max e 1

/- Informal: with the same exponent the fraction decides. A larger exponent at least doubles the
scale, and its leading one then outweighs every significand of the smaller exponent. -/
private theorem scaled_lt (e f g h : Nat) (hf : f < 2 ^ 52)
    (hlt : e * 2 ^ 52 + f < g * 2 ^ 52 + h) (hh : h < 2 ^ 52) : scaled e f < scaled g h := by
  unfold scaled
  by_cases heq : e = g
  · subst heq
    refine Nat.mul_lt_mul_of_pos_right ?_ (Nat.two_pow_pos _)
    split <;> scalar_tac
  · have hg : ¬g = 0 := by scalar_tac
    have hmax : max g 1 = g := by scalar_tac
    simp only [hg, ite_false, hmax]
    by_cases h0 : e = 0
    · subst h0
      have hpow : 2 ^ 1 ≤ 2 ^ g := Nat.pow_le_pow_right (by decide) (by scalar_tac)
      calc (if 0 = 0 then f else 2 ^ 52 + f) * 2 ^ max 0 1 = f * 2 ^ 1 := by simp
        _ < 2 ^ 52 * 2 ^ 1 := Nat.mul_lt_mul_of_pos_right hf (by decide)
        _ ≤ (2 ^ 52 + h) * 2 ^ g := Nat.mul_le_mul (Nat.le_add_right _ _) hpow
    · have hmaxe : max e 1 = e := by scalar_tac
      have hpow : 2 ^ (e + 1) ≤ 2 ^ g := Nat.pow_le_pow_right (by decide) (by scalar_tac)
      simp only [h0, ite_false, hmaxe]
      calc (2 ^ 52 + f) * 2 ^ e < (2 ^ 52 * 2) * 2 ^ e :=
            Nat.mul_lt_mul_of_pos_right (by scalar_tac) (Nat.two_pow_pos _)
        _ = 2 ^ 52 * 2 ^ (e + 1) := by rw [Nat.mul_assoc, pow_succ' 2 e]
        _ ≤ (2 ^ 52 + h) * 2 ^ g := Nat.mul_le_mul (Nat.le_add_right _ _) hpow

private theorem scaled_lt_iff (e f g h : Nat) (hf : f < 2 ^ 52) (hh : h < 2 ^ 52) :
    scaled e f < scaled g h ↔ e * 2 ^ 52 + f < g * 2 ^ 52 + h := by
  refine ⟨fun hlt => ?_, fun hlt => scaled_lt e f g h hf hlt hh⟩
  rcases Nat.lt_trichotomy (e * 2 ^ 52 + f) (g * 2 ^ 52 + h) with hless | heq | hmore
  · exact hless
  · have he : e = g := by scalar_tac
    have hfh : f = h := by scalar_tac
    subst he hfh
    exact absurd hlt (Nat.lt_irrefl _)
  · exact absurd hlt (Nat.lt_asymm (scaled_lt g h e f hh hmore hf))

private theorem scaled_pos_iff (e f : Nat) (hf : f < 2 ^ 52) :
    0 < scaled e f ↔ 0 < e * 2 ^ 52 + f := by
  have := scaled_lt_iff 0 0 e f (by decide) hf
  simpa [scaled] using this

private theorem magnitude_lt (n m : Nat) :
    ((n : ℚ) / 2 ^ 1075 < (m : ℚ) / 2 ^ 1075) ↔ n < m := by
  rw [div_lt_div_iff_of_pos_right (by positivity)]
  exact Nat.cast_lt

private theorem magnitude_nonneg (n : Nat) : (0 : ℚ) ≤ (n : ℚ) / 2 ^ 1075 := by positivity

private theorem magnitude_pos (n : Nat) : ((0 : ℚ) < (n : ℚ) / 2 ^ 1075) ↔ 0 < n := by
  rw [div_pos_iff_of_pos_right (by positivity)]
  exact Nat.cast_pos

private theorem neg_magnitude_lt (n m : Nat) :
    (-((n : ℚ) / 2 ^ 1075) < (m : ℚ) / 2 ^ 1075) ↔ 0 < n ∨ 0 < m := by
  rw [← magnitude_pos n, ← magnitude_pos m]
  have hn := magnitude_nonneg n
  have hm := magnitude_nonneg m
  constructor
  · intro h
    by_contra hnone
    rw [not_or, not_lt, not_lt] at hnone
    exact absurd h (not_lt.mpr (hnone.2.trans (neg_nonneg.mpr hnone.1)))
  · rintro (h | h)
    · exact (neg_neg_of_pos h).trans_le hm
    · exact (neg_nonpos.mpr hn).trans_lt h

/-- What the sign `s` and the magnitude bits `m` of two numbers say about their order. -/
private def SignedBelow (s m t n : Nat) : Prop :=
  m ≤ 0x7FF0000000000000 ∧ n ≤ 0x7FF0000000000000 ∧
    if s = 0 then t = 0 ∧ m < n else if t = 0 then 0 < m ∨ 0 < n else n < m

set_option exponentiation.threshold 1100 in
private theorem below_iff_signed (a b : Nat) (ha : a < 2 ^ 64) (hb : b < 2 ^ 64) :
    IsBelow (Double.ofBits a) (Double.ofBits b) ↔
      SignedBelow (a / 2 ^ 63) (a % 2 ^ 63) (b / 2 ^ 63) (b % 2 ^ 63) := by
  have hs : a / 2 ^ 63 % 2 = a / 2 ^ 63 := by scalar_tac
  have ht : b / 2 ^ 63 % 2 = b / 2 ^ 63 := by scalar_tac
  have hs2 : a / 2 ^ 63 < 2 := by scalar_tac
  have ht2 : b / 2 ^ 63 < 2 := by scalar_tac
  have hm : a % 2 ^ 63 = a / 2 ^ 52 % 2 ^ 11 * 2 ^ 52 + a % 2 ^ 52 := by scalar_tac
  have hn : b % 2 ^ 63 = b / 2 ^ 52 % 2 ^ 11 * 2 ^ 52 + b % 2 ^ 52 := by scalar_tac
  have he : a / 2 ^ 52 % 2 ^ 11 < 2 ^ 11 := Nat.mod_lt _ (by decide)
  have hg : b / 2 ^ 52 % 2 ^ 11 < 2 ^ 11 := Nat.mod_lt _ (by decide)
  have hf : a % 2 ^ 52 < 2 ^ 52 := Nat.mod_lt _ (by decide)
  have hh : b % 2 ^ 52 < 2 ^ 52 := Nat.mod_lt _ (by decide)
  unfold Double.ofBits SignedBelow
  rw [hs, ht, hm, hn]
  clear hs ht hm hn
  generalize a / 2 ^ 63 = s at *
  generalize b / 2 ^ 63 = t at *
  generalize a / 2 ^ 52 % 2 ^ 11 = e at *
  generalize b / 2 ^ 52 % 2 ^ 11 = g at *
  generalize a % 2 ^ 52 = f at *
  generalize b % 2 ^ 52 = h at *
  have hlt := magnitude_lt (scaled e f) (scaled g h)
  have hgt := magnitude_lt (scaled g h) (scaled e f)
  have hneg := neg_magnitude_lt (scaled e f) (scaled g h)
  have hpos := neg_magnitude_lt (scaled g h) (scaled e f)
  rw [scaled_lt_iff e f g h hf hh] at hlt
  rw [scaled_lt_iff g h e f hh hf] at hgt
  rw [scaled_pos_iff e f hf, scaled_pos_iff g h hh] at hneg
  have hnever : ¬((scaled e f : ℚ) / 2 ^ 1075 < -((scaled g h : ℚ) / 2 ^ 1075)) :=
    not_lt.mpr ((neg_nonpos.mpr (magnitude_nonneg _)).trans (magnitude_nonneg _))
  have hs01 : s = 0 ∨ s = 1 := by scalar_tac
  have ht01 : t = 0 ∨ t = 1 := by scalar_tac
  by_cases hinf : e = 2047 <;> by_cases hinf' : g = 2047
  · subst hinf hinf'
    by_cases hf0 : f = 0 <;> by_cases hh0 : h = 0 <;>
      rcases hs01 with rfl | rfl <;> rcases ht01 with rfl | rfl <;>
      simp [IsBelow, hf0, hh0]
  · subst hinf
    by_cases hf0 : f = 0 <;>
      rcases hs01 with rfl | rfl <;> rcases ht01 with rfl | rfl <;>
      simp [IsBelow, hf0, hinf'] <;> scalar_tac
  · subst hinf'
    by_cases hh0 : h = 0 <;>
      rcases hs01 with rfl | rfl <;> rcases ht01 with rfl | rfl <;>
      simp [IsBelow, hh0, hinf] <;> scalar_tac
  · have hme : e * 2 ^ 52 + f ≤ 0x7FF0000000000000 := by scalar_tac
    have hng : g * 2 ^ 52 + h ≤ 0x7FF0000000000000 := by scalar_tac
    simp only [hinf, hinf', ite_false, IsBelow, hme, hng, true_and]
    rcases hs01 with rfl | rfl <;> rcases ht01 with rfl | rfl <;>
      simp only [show ¬(0 = 1) by decide, show ¬(1 = 0) by decide, ite_true, ite_false, true_and,
        false_and, iff_false, neg_lt_neg_iff]
    · exact hlt
    · exact hnever
    · exact hneg
    · exact hgt

/-! ## The choice -/

private theorem magnitude_eq (bits : Std.U64) :
    ∃ m : Std.U64, SchedulerChoice.magnitude bits = ok m ∧ m.val = bits.val % 2 ^ 63 := by
  unfold SchedulerChoice.magnitude SIGN_BIT
  split
  · exact ⟨bits, rfl, by scalar_tac⟩
  · have h := U64.sub_spec (x := bits) (y := 9223372036854775808#u64) (by scalar_tac)
    cases hsub : bits - 9223372036854775808#u64 with
    | ret m =>
      rw [hsub] at h
      have hval := (WP.spec_ok m).mp h
      exact ⟨m, rfl, by scalar_tac⟩
    | div =>
      rw [hsub] at h
      exact absurd h (by simp)
    | vis effect rest =>
      rw [hsub] at h
      exact absurd h (by simp)

private theorem is_below_eq (one other : Std.U64) :
    ∃ r, SchedulerChoice.is_below one other = ok r ∧
      (r = true ↔ IsBelow (Double.ofBits one.val) (Double.ofBits other.val)) := by
  obtain ⟨m, hm, hmval⟩ := magnitude_eq one
  obtain ⟨n, hn, hnval⟩ := magnitude_eq other
  rw [below_iff_signed _ _ one.hBounds other.hBounds, ← hmval, ← hnval]
  unfold SchedulerChoice.is_below SignedBelow SIGN_BIT INFINITY_BITS
  rw [hm, hn]
  simp only [bind_ok]
  split_ifs <;> refine ⟨_, rfl, ?_⟩ <;> try rw [decide_eq_true_eq]
  all_goals scalar_tac

/-- The model's name of a choice. -/
def toSpec : SchedulerChoice → Extension
  | .System => .delegates
  | .Dedicated => .dedicated

/-- `decide` always returns, and chooses as the model does. -/
theorem decide_refines (maxFrequency needed : Std.U64) :
    ∃ choice, SchedulerChoice.decide maxFrequency needed = ok choice ∧
      toSpec choice = extensionFor (Double.ofBits maxFrequency.val) (Double.ofBits needed.val) := by
  obtain ⟨r, hr, hiff⟩ := is_below_eq maxFrequency needed
  unfold SchedulerChoice.decide extensionFor IsCoarser
  rw [hr]
  cases r with
  | true => exact ⟨.Dedicated, by simp, by rw [ite_eq_left (hiff.mp rfl)]; rfl⟩
  | false =>
    have hnot := fun h => Bool.false_ne_true (hiff.mpr h)
    exact ⟨.System, by simp, by rw [ite_eq_right hnot]; rfl⟩

private theorem dedicated_iff (maxFrequency needed : Std.U64) :
    SchedulerChoice.decide maxFrequency needed = ok .Dedicated ↔
      IsCoarser (Double.ofBits maxFrequency.val) (Double.ofBits needed.val) := by
  obtain ⟨choice, hchoice, hspec⟩ := decide_refines maxFrequency needed
  rw [hchoice]
  unfold extensionFor at hspec
  split at hspec <;> rename_i h <;> cases choice <;> simp_all [toSpec]

/-- An extension never uses a scheduler that ticks too seldom for it. -/
theorem a_coarser_system_makes_the_scheduler_a_dedicated_one (maxFrequency needed : Std.U64)
    (h : IsCoarser (Double.ofBits maxFrequency.val) (Double.ofBits needed.val)) :
    SchedulerChoice.decide maxFrequency needed = ok .Dedicated :=
  (dedicated_iff _ _).mpr h

/-- No second scheduler starts where the one of the system would do. -/
theorem a_dedicated_scheduler_means_that_the_system_is_coarser (maxFrequency needed : Std.U64)
    (h : SchedulerChoice.decide maxFrequency needed = ok .Dedicated) :
    IsCoarser (Double.ofBits maxFrequency.val) (Double.ofBits needed.val) :=
  (dedicated_iff _ _).mp h

/-! ## The numbers next to the bound -/

private theorem not_below_itself (number : Double) : ¬IsBelow number number := by
  cases number <;> simp [IsBelow]

/-- The very frequency that the extension needs is enough, also when it is no number. -/
theorem the_same_frequency_chooses_the_system (frequency : Std.U64) :
    SchedulerChoice.decide frequency frequency = ok .System := by
  obtain ⟨choice, hchoice, hspec⟩ := decide_refines frequency frequency
  rw [extensionFor, IsCoarser, ite_eq_right (not_below_itself _)] at hspec
  cases choice <;> simp_all [toSpec]

/-- A NaN on either side chooses the scheduler of the system. -/
theorem not_a_number_chooses_the_system (maxFrequency needed : Std.U64)
    (h : Double.ofBits maxFrequency.val = .nan ∨ Double.ofBits needed.val = .nan) :
    SchedulerChoice.decide maxFrequency needed = ok .System := by
  have hnot : ¬IsBelow (Double.ofBits maxFrequency.val) (Double.ofBits needed.val) := by
    rcases h with h | h <;> rw [h] <;> cases Double.ofBits _ <;> simp [IsBelow]
  obtain ⟨choice, hchoice, hspec⟩ := decide_refines maxFrequency needed
  rw [extensionFor, IsCoarser, ite_eq_right hnot] at hspec
  cases choice <;> simp_all [toSpec]

/-! ## Negative controls -/

theorem refutes_mutant_delegates_to_a_coarse_scheduler :
    ¬∀ a < 2 ^ 64, ∀ b < 2 ^ 64, mutantDelegatesToACoarseScheduler a b =
      extensionFor (Double.ofBits a) (Double.ofBits b) := by
  intro h
  have hlt : IsBelow (Double.ofBits 0) (Double.ofBits 1) := by
    rw [below_iff_signed _ _ (by decide) (by decide)]
    simp [SignedBelow]
  have := h 0 (by decide) 1 (by decide)
  rw [extensionFor, IsCoarser, ite_eq_left hlt] at this
  exact absurd this (by decide)

theorem refutes_mutant_dedicates_beside_a_fine_scheduler :
    ¬∀ a < 2 ^ 64, ∀ b < 2 ^ 64, mutantDedicatesBesideAFineScheduler a b =
      extensionFor (Double.ofBits a) (Double.ofBits b) := by
  intro h
  have := h 1 (by decide) 1 (by decide)
  rw [extensionFor, IsCoarser, ite_eq_right (not_below_itself _)] at this
  exact absurd this (by decide)

end ExtensionSchedulerChoice.Proofs

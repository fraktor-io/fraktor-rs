import RestartHistory.Funs
import ScheduledClock.Spec

/-! Proofs about the rules of `ScheduledClock` (`crates/actor/domain/src/timing/`), against the Spec
translated from `crates/actor/kernel/specs/boundary/scheduled_clock_boundary.qnt`:

| `scheduled_clock_boundary.qnt` | theorem |
|---|---|
| `timeAfterUpdate` | `time_after_update_refines` |
| `timeNeverGoesBack` | `an_update_never_goes_back` |
| `anUpdateCatchesUp` | `an_update_catches_up` |
| `isReached` | `is_reached_refines` |
| `timeStaysNearTheUpdate` | `a_call_stays_near_the_update` |
| `MAX_INCREMENT` | `between_updates_refines` |
| `mutantTimeGoesBack` | `refutes_mutant_takes_the_real_time` |

The theorems hold for every `i64`, also where a difference wraps around. -/

namespace ScheduledClock.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain ScheduledClock.Spec
open timing.max_increment timing.time_after_update

private theorem ahead_self (time : Int) : ahead time time = 0 := by
  simp [ahead]

private theorem ahead_bounds (later earlier : Int) :
    -(2 ^ 63) ≤ ahead later earlier ∧ ahead later earlier < 2 ^ 63 := by
  have hlow := Int.le_bmod (x := later - earlier) (m := 2 ^ 64) (by decide)
  have hhigh := Int.bmod_lt (x := later - earlier) (m := 2 ^ 64) (by decide)
  unfold ahead
  constructor <;> scalar_tac

private theorem bmod_of_long (x : Int) (hlow : -(2 ^ 63) ≤ x) (hhigh : x < 2 ^ 63) :
    Int.bmod x (2 ^ 64) = x :=
  Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)

/- Informal: `wrapping_sub` is `ahead`, and the branches are the same. -/
theorem time_after_update_refines (current now : I64) :
    time_after_update current now ⦃ r => r.val = timeAfterUpdate current.val now.val ⦄ := by
  unfold time_after_update timeAfterUpdate
  simp only [lift, bind_ok]
  have h := core.num.I64.wrapping_sub_val_eq now current
  split
  · have hge : 0 ≤ ahead now.val current.val := by unfold ahead; scalar_tac
    simp [hge]
  · have hlt : ¬0 ≤ ahead now.val current.val := by unfold ahead; scalar_tac
    simp [hlt]

/- Informal: the update gives the real time only when that is not behind, and the old time is not
behind itself. -/
theorem an_update_never_goes_back (current now : I64) :
    time_after_update current now ⦃ r => 0 ≤ ahead r.val current.val ⦄ := by
  apply WP.spec_mono (time_after_update_refines current now)
  intro r hr
  rw [hr]
  unfold timeAfterUpdate
  split
  · assumption
  · rw [ahead_self]

/- Informal: when the old time stays, the real time is behind it by some `d > 0`, so the old time is
`d` ahead. The exception is `d = 2 ^ 63`, half a turn, where each time is behind the other. -/
theorem an_update_catches_up (current now : I64) :
    time_after_update current now ⦃ r =>
      0 ≤ ahead r.val now.val ∨ ahead now.val current.val = -(2 ^ 63) ⦄ := by
  apply WP.spec_mono (time_after_update_refines current now)
  intro r hr
  rw [hr]
  unfold timeAfterUpdate
  split
  · exact Or.inl (by rw [ahead_self])
  · rename_i hbehind
    have hturn : ahead current.val now.val = Int.bmod (0 - ahead now.val current.val) (2 ^ 64) := by
      unfold ahead
      rw [Int.sub_bmod_bmod]
      congr 1
      ring
    have ⟨hlow, hhigh⟩ := ahead_bounds now.val current.val
    generalize ahead now.val current.val = d at *
    by_cases hhalf : d = -(2 ^ 63)
    · exact Or.inr hhalf
    · left
      rw [hturn, bmod_of_long _ (by scalar_tac) (by scalar_tac)]
      scalar_tac

theorem is_reached_refines (self : MaxIncrement) (time updatedTime : I64) :
    MaxIncrement.is_reached self time updatedTime ⦃ r =>
      r = true ↔ IsReached self.val time.val updatedTime.val ⦄ := by
  unfold MaxIncrement.is_reached IsReached ahead
  simp only [lift, bind_ok, WP.spec_ok, decide_eq_true_eq]
  rw [← core.num.I64.wrapping_sub_val_eq]
  exact IScalar.le_equiv _ _

/- Informal: below the limit the difference is less than the greatest `i64`, so one more nanosecond
makes it one more and does not wrap around. -/
theorem a_call_stays_near_the_update (self : MaxIncrement) (time updatedTime : I64) :
    MaxIncrement.is_reached self time updatedTime ⦃ r =>
      r = false → ahead (next time.val) updatedTime.val = ahead time.val updatedTime.val + 1 ∧
        ahead (next time.val) updatedTime.val ≤ self.val ⦄ := by
  apply WP.spec_mono (is_reached_refines self time updatedTime)
  intro r hr hbelow
  have hlt : ahead time.val updatedTime.val < self.val := by
    apply Int.not_le.mp
    intro hreached
    rw [hr.mpr hreached] at hbelow
    exact Bool.noConfusion hbelow
  have hone : ahead (next time.val) updatedTime.val =
      Int.bmod (ahead time.val updatedTime.val + 1) (2 ^ 64) := by
    unfold ahead next
    rw [Int.bmod_sub_bmod, Int.bmod_add_bmod]
    congr 1
    ring
  have ⟨hlow, _⟩ := ahead_bounds time.val updatedTime.val
  rw [hone, bmod_of_long _ (by scalar_tac) (by scalar_tac)]
  exact ⟨rfl, hlt⟩

theorem between_updates_refines (interval : I64) :
    MaxIncrement.between_updates interval ⦃ r => r.val = maxIncrement interval.val ⦄ := by
  unfold MaxIncrement.between_updates maxIncrement
  simp only [MaxIncrement.MARGIN]
  split
  · step*
    scalar_tac
  · simp only [WP.spec_ok]
    scalar_tac

/-- Negative control: an update that takes any real time goes back. -/
theorem refutes_mutant_takes_the_real_time :
    ¬∀ current now, 0 ≤ ahead (mutantTakesTheRealTime current now) current := by
  intro h
  exact absurd (h 1 0) (by decide)

/-- Negative control: an update that compares the numbers goes back when the time has turned. -/
theorem refutes_mutant_compares_the_numbers :
    ¬∀ current now : I64, 0 ≤ ahead (mutantComparesTheNumbers current.val now.val) current.val := by
  intro h
  exact absurd (h (IScalar.ofInt (-(2 ^ 63)) (by decide)) (IScalar.ofInt (2 ^ 63 - 1) (by decide))) (by decide)

end ScheduledClock.Proofs

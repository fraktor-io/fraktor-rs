import HeavyQueueGuard
import TimerFloor.Generated

/-! Properties of the floor of the executor's timer deadlines in
`crates/fraktor-actor-kernel/src/kernel/executor/timer_floor.rs` (#2322).

Source of specification (Quint): `crates/fraktor-actor/specs/executor_timer_deadline.qnt`,
`floorCoversTheShortTimer`: the floor is never later than an indexed deadline, so a look at
or after the deadline finds the timer.

The executor keeps the floor as the bound of a deadline in nanoseconds, `u64::MAX` meaning no
timer, and looks for due timers only when the bound of the clock has reached it. The proofs
show that the bound never reads as "no timer", that it keeps the order of instants, and so that
a floor at or before the bound of a deadline is reached by any clock at or after the deadline. -/

namespace TimerFloor.Spec

/-- The bound of an instant of `n` nanoseconds: `n` below `u64::MAX`, else just below it. -/
def bound (n : Nat) : Nat := if n < 2 ^ 64 - 1 then n else 2 ^ 64 - 2

theorem bound_lt_none (n : Nat) : bound n < 2 ^ 64 - 1 := by
  unfold bound
  split <;> scalar_tac

theorem bound_mono {a b : Nat} (h : a ≤ b) : bound a ≤ bound b := by
  unfold bound
  split <;> split <;> scalar_tac

/-- No due timer is hidden: a floor at or before the bound of a deadline is reached by the
bound of any clock at or after that deadline. -/
theorem reached_after_deadline {floor deadline now : Nat}
    (hfloor : floor ≤ bound deadline) (hdue : deadline ≤ now) : floor ≤ bound now :=
  Nat.le_trans hfloor (bound_mono hdue)

end TimerFloor.Spec

namespace TimerFloor.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel

theorem bound_spec (nanos : Std.U128) :
    kernel.executor.timer_floor.TimerFloor.bound nanos ⦃ r => r.val = TimerFloor.Spec.bound nanos.val ⦄ := by
  unfold kernel.executor.timer_floor.TimerFloor.bound kernel.executor.timer_floor.TimerFloor.NONE
    TimerFloor.Spec.bound
  simp only [lift, bind_ok]
  have hmax : (core.num.U64.MAX).val = 2 ^ 64 - 1 := by simp [core.num.U64.MAX]; decide
  have hc : (UScalar.cast .U128 core.num.U64.MAX).val = 2 ^ 64 - 1 := by
    simp only [UScalar.cast_val_eq]
    rw [hmax]
    decide
  split
  · rename_i hlt
    have hn : nanos.val < 2 ^ 64 - 1 := by scalar_tac
    simp only [WP.spec_ok, UScalar.cast_val_eq, hn, ↓reduceIte]
    simp only [UScalarTy.numBits]
    scalar_tac
  · rename_i hge
    have hn : ¬ nanos.val < 2 ^ 64 - 1 := by scalar_tac
    simp only [hn, ↓reduceIte]
    step*

theorem reaches_spec (floor now : Std.U64) :
    kernel.executor.timer_floor.TimerFloor.reaches floor now ⦃ r => r = decide (floor.val ≤ now.val) ⦄ := by
  unfold kernel.executor.timer_floor.TimerFloor.reaches
  simp only [WP.spec_ok]
  by_cases h : floor.val ≤ now.val <;> simp [h]

end TimerFloor.Proofs

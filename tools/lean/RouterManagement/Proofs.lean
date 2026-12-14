import HeavyQueueGuard
/-
Proofs about `effective_pool_size_change`
(`crates/fraktor-actor-kernel-domain/src/routing/effective_pool_size_change.rs`, #145), against
the Spec translated from `crates/fraktor-actor/specs/router_management.qnt`:

| `router_management.qnt`                          | theorem                                         |
|--------------------------------------------------|-------------------------------------------------|
| `effectiveChange(current, change)`               | `effective_pool_size_change_refines`            |
| `keepsOneRoutee`                                 | `effective_pool_size_change_keeps_one_routee`   |
| `emptyPoolZeroChangeTest`, `emptyPoolNegativeChangeTest` | `empty_pool_gains_one_routee`           |
-/
import RestartHistory.Funs
import RouterManagement.Spec

namespace RouterManagement.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

/-! ## Helper lemmas on `I32` wrapping arithmetic -/

private theorem bmod_i32_eq (x : Int)
    (hmin : IScalar.min .I32 ≤ x) (hmax : x ≤ IScalar.max .I32) :
    Int.bmod x (2 ^ 32) = x := by
  have h1 : IScalar.min .I32 = -(2 ^ 31 : Int) := by simp [I32.min_eq]
  have h2 : IScalar.max .I32 = (2 ^ 31 : Int) - 1 := by simp [I32.max_eq]
  rw [Int.bmod_eq_of_le] <;> scalar_tac

/- Informal: when the mathematical sum lies in `[I32.min, I32.max]`, `I32.wrapping_add` is exact. -/
private theorem i32_wrapping_add_eq (a b : Std.I32)
    (hmin : IScalar.min .I32 ≤ a.val + b.val) (hmax : a.val + b.val ≤ IScalar.max .I32) :
    (core.num.I32.wrapping_add a b).val = a.val + b.val := by
  rw [core.num.I32.wrapping_add_val_eq]
  exact bmod_i32_eq (a.val + b.val) hmin hmax

/- Informal: when the mathematical difference lies in `[I32.min, I32.max]`, `I32.wrapping_sub` is
exact. -/
private theorem i32_wrapping_sub_eq (a b : Std.I32)
    (hmin : IScalar.min .I32 ≤ a.val - b.val) (hmax : a.val - b.val ≤ IScalar.max .I32) :
    (core.num.I32.wrapping_sub a b).val = a.val - b.val := by
  rw [core.num.I32.wrapping_sub_val_eq]
  exact bmod_i32_eq (a.val - b.val) hmin hmax

/- Informal: the target size is `1` or the wrapped sum when that is at least `1`, so it lies in
`[1, I32.max]`. With `0 ≤ current` the difference `target - current` lies in
`[1 - I32.max, I32.max]`, so the final `wrapping_sub` is exact and `current + r = target ≥ 1`. -/
private theorem target_minus_current_exact (target current : Std.I32)
    (htarget : 1 ≤ target.val) (hcur : 0 ≤ current.val) :
    (core.num.I32.wrapping_sub target current).val = target.val - current.val := by
  apply i32_wrapping_sub_eq <;> scalar_tac

/-! ## `effective_pool_size_change` -/

/- Informal: when `current + change` stays in the `i32` range, `wrapping_add` returns the exact sum.
If it is below `1`, the code returns `1 - current` and the spec `max 1 sum - current` is
`1 - current`; otherwise both return `sum - current = change`. -/
theorem effective_pool_size_change_refines (current change : Std.I32)
    (hcur : 0 ≤ current.val)
    (hmin : IScalar.min .I32 ≤ current.val + change.val)
    (hmax : current.val + change.val ≤ IScalar.max .I32) :
    routing.effective_pool_size_change.effective_pool_size_change current change ⦃ r =>
      r.val = RouterManagement.Spec.effectiveChange current.val change.val ⦄ := by
  unfold routing.effective_pool_size_change.effective_pool_size_change
  unfold RouterManagement.Spec.effectiveChange
  have hsum : (core.num.I32.wrapping_add current change).val = current.val + change.val :=
    i32_wrapping_add_eq current change hmin hmax
  simp only [lift, bind_ok]
  split
  · rename_i hlt
    simp only [bind_ok, WP.spec_ok]
    have hlt' : current.val + change.val < 1 := by scalar_tac
    rw [target_minus_current_exact 1#i32 current (by scalar_tac) hcur]
    have hm : max 1 (current.val + change.val) = 1 := max_eq_left (by scalar_tac)
    rw [hm]
    scalar_tac
  · rename_i hge
    simp only [bind_ok, WP.spec_ok]
    have hge' : 1 ≤ current.val + change.val := by scalar_tac
    rw [target_minus_current_exact (core.num.I32.wrapping_add current change) current
      (by scalar_tac) hcur]
    have hm : max 1 (current.val + change.val) = current.val + change.val := max_eq_right hge'
    rw [hm, hsum]

/- Informal: for every `change`, including those whose sum with `current` wraps as Pekko's `Int`
does, the target size lies in `[1, I32.max]`, so the result `r` satisfies `current + r = target`
and the pool keeps at least one routee. -/
theorem effective_pool_size_change_keeps_one_routee (current change : Std.I32)
    (hcur : 0 ≤ current.val) :
    routing.effective_pool_size_change.effective_pool_size_change current change ⦃ r =>
      RouterManagement.Spec.KeepsOneRoutee current.val r.val ⦄ := by
  unfold routing.effective_pool_size_change.effective_pool_size_change
  unfold RouterManagement.Spec.KeepsOneRoutee
  simp only [lift, bind_ok]
  split
  · simp only [bind_ok, WP.spec_ok]
    rw [target_minus_current_exact 1#i32 current (by scalar_tac) hcur]
    scalar_tac
  · rename_i hge
    simp only [bind_ok, WP.spec_ok]
    rw [target_minus_current_exact (core.num.I32.wrapping_add current change) current
      (by scalar_tac) hcur]
    scalar_tac

/- Informal: an empty pool and a zero or negative change keep the sum `change` in range; the spec
gives `max 1 change - 0 = 1`, so the pool gains exactly one routee. -/
theorem empty_pool_gains_one_routee (change : Std.I32) (hchange : change.val ≤ 0) :
    routing.effective_pool_size_change.effective_pool_size_change 0#i32 change ⦃ r =>
      r.val = 1 ⦄ := by
  apply WP.spec_mono (effective_pool_size_change_refines 0#i32 change (by simp) (by scalar_tac)
    (by scalar_tac))
  intro r hr
  rw [hr]
  unfold RouterManagement.Spec.effectiveChange
  have hm : max 1 ((0#i32 : Std.I32).val + change.val) = 1 := max_eq_left (by scalar_tac)
  rw [hm]
  simp

end RouterManagement.Proofs

import HeavyQueueGuard
/-
Proofs about `ResizerBounds`
(`crates/fraktor-actor-kernel-domain/src/routing/resizer_bounds.rs`, #1771), against the
Spec translated from `crates/fraktor-actor/specs/resizable_pool.qnt`:

| `resizable_pool.qnt`               | theorem                                   |
|------------------------------------|-------------------------------------------|
| `isTimeForResize(counter)`         | `is_time_for_resize_refines`              |
| initial resize at `counter = 0`    | `initial_resize_fires_at_zero`            |
| `clamp(proposed)`                  | `clamp_size_refines`                      |
| `clamp` stays in `[lower, upper]`  | `clamp_size_within_bounds`                |
| `capacity` bound correction        | `clamp_delta_refines`                     |
| `startsAtLowerBound`               | `starts_at_lower_bound`                   |
| `withinUpperBound`                 | `within_upper_bound`                      |
| #1771 `sectionInstances = 1 -> lb` | `section_initial_size_reaches_lower_bound`|
-/
import RestartHistory.Funs
import ResizerBounds.Spec

namespace ResizerBounds.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

/-! ## Helper lemmas on `bound_as_int` and `I32` wrapping arithmetic -/

private theorem bmod_i32_eq (x : Int)
    (hmin : IScalar.min .I32 ≤ x) (hmax : x ≤ IScalar.max .I32) :
    Int.bmod x (2 ^ 32) = x := by
  have h1 : IScalar.min .I32 = -(2 ^ 31 : Int) := by simp [I32.min_eq]
  have h2 : IScalar.max .I32 = (2 ^ 31 : Int) - 1 := by simp [I32.max_eq]
  rw [Int.bmod_eq_of_le] <;> scalar_tac

/- Informal: when a `u32` bound is at most `i32::MAX`, `bound_as_int` returns it unchanged as
an `i32` with the same integer value. -/
@[step]
theorem bound_as_int_of_le_max (b : Std.U32) (hb : (b.val : Int) ≤ IScalar.max .I32) :
    routing.resizer_bounds.bound_as_int b ⦃ r => r.val = (b.val : Int) ⦄ := by
  unfold routing.resizer_bounds.bound_as_int
  simp only [lift, bind_ok]
  have hcast : (IScalar.hcast .U32 core.num.I32.MAX).val = (IScalar.max .I32).toNat := by
    rw [IScalar.hcast_val_eq]
    have hm : (core.num.I32.MAX).val = 2147483647 := by
      simp [core.num.I32.MAX]; decide
    have hmax : IScalar.max .I32 = 2147483647 := by simp [I32.max_eq]
    rw [hm, hmax]
    decide
  split
  · exfalso
    scalar_tac
  · simp only [WP.spec_ok]
    rw [UScalar.hcast_val_eq]
    exact bmod_i32_eq (b.val : Int) (by scalar_tac) hb

/- Informal: when the mathematical sum `a.val + b.val` lies in `[I32.min, I32.max]`,
`I32.wrapping_add a b` equals that exact integer sum. -/
private theorem i32_wrapping_add_eq (a b : Std.I32)
    (hmin : IScalar.min .I32 ≤ a.val + b.val) (hmax : a.val + b.val ≤ IScalar.max .I32) :
    (core.num.I32.wrapping_add a b).val = a.val + b.val := by
  rw [core.num.I32.wrapping_add_val_eq]
  exact bmod_i32_eq (a.val + b.val) hmin hmax

/- Informal: when the mathematical difference `a.val - b.val` lies in `[I32.min, I32.max]`,
`I32.wrapping_sub a b` equals that exact integer difference. -/
private theorem i32_wrapping_sub_eq (a b : Std.I32)
    (hmin : IScalar.min .I32 ≤ a.val - b.val) (hmax : a.val - b.val ≤ IScalar.max .I32) :
    (core.num.I32.wrapping_sub a b).val = a.val - b.val := by
  rw [core.num.I32.wrapping_sub_val_eq]
  exact bmod_i32_eq (a.val - b.val) hmin hmax

/-! ## Schedule judgment: `is_time_for_resize` -/

/- Informal: `UScalar.cast .U64` preserves the natural value of `messages_per_resize`. When it
is zero, both the code and spec return `false`; otherwise the unsigned remainder is exact and
testing `rem = 0` matches `Spec.isTimeForResize`. -/
theorem is_time_for_resize_refines (self : routing.resizer_bounds.ResizerBounds)
    (counter : Std.U64) :
    routing.resizer_bounds.ResizerBounds.is_time_for_resize self counter ⦃ r =>
      r = ResizerBounds.Spec.isTimeForResize self.messages_per_resize.val counter.val ⦄ := by
  unfold routing.resizer_bounds.ResizerBounds.is_time_for_resize ResizerBounds.Spec.isTimeForResize
  simp only [lift, bind_ok]
  have hc : (UScalar.cast .U64 self.messages_per_resize).val = self.messages_per_resize.val := by
    simp [UScalar.cast_val_eq]
    scalar_tac
  split
  · rename_i h0
    simp only [WP.spec_ok]
    have hm : self.messages_per_resize.val = 0 := by scalar_tac
    simp [hm]
  · rename_i hne
    have hm : self.messages_per_resize.val ≠ 0 := by scalar_tac
    step with UScalar.rem_spec as ⟨rem, hrem⟩
    simp only [hm, ↓reduceIte]
    rw [decide_eq_decide]
    constructor
    · intro h
      have : rem.val = 0 := by
        have := congrArg UScalar.val h
        scalar_tac
      scalar_tac
    · intro h
      apply UScalar.eq_of_val_eq
      scalar_tac

/- Informal: when `messages_per_resize > 0`, counter 0 is always a multiple of
`messages_per_resize`, so the initial resize fires. -/
theorem initial_resize_fires_at_zero (self : routing.resizer_bounds.ResizerBounds)
    (hpos : 0 < self.messages_per_resize.val) :
    routing.resizer_bounds.ResizerBounds.is_time_for_resize self 0#u64 ⦃ r => r = true ⦄ := by
  apply WP.spec_mono (is_time_for_resize_refines self 0#u64)
  intro r hr
  rw [hr]
  unfold ResizerBounds.Spec.isTimeForResize
  have hm : self.messages_per_resize.val ≠ 0 := by scalar_tac
  have hz : (0#u64).val = 0 := by scalar_tac
  simp [hm, hz]

/-! ## Size clamping: `clamp_size` -/

/- Informal: both bounds fit in `i32`, so `bound_as_int` returns their exact values and the
three-way comparison in `clamp_size` matches `Spec.clamp`. -/
theorem clamp_size_refines (self : routing.resizer_bounds.ResizerBounds) (proposed : Std.I32)
    (hl : (self.lower_bound.val : Int) ≤ IScalar.max .I32)
    (hu : (self.upper_bound.val : Int) ≤ IScalar.max .I32) :
    routing.resizer_bounds.ResizerBounds.clamp_size self proposed ⦃ r =>
      r.val = ResizerBounds.Spec.clamp self.lower_bound.val self.upper_bound.val proposed.val ⦄ := by
  unfold routing.resizer_bounds.ResizerBounds.clamp_size ResizerBounds.Spec.clamp
  step as ⟨lo, hlo⟩
  step as ⟨hi, hhi⟩
  split
  · simp only [WP.spec_ok]
    have hlt : proposed.val < (self.lower_bound.val : Int) := by scalar_tac
    simp [hlt, hlo]
  · split
    · simp only [WP.spec_ok]
      have h1 : ¬ (proposed.val < (self.lower_bound.val : Int)) := by scalar_tac
      have h2 : proposed.val > (self.upper_bound.val : Int) := by scalar_tac
      simp [h1, h2, hhi]
    · simp only [WP.spec_ok]
      have h1 : ¬ (proposed.val < (self.lower_bound.val : Int)) := by scalar_tac
      have h2 : ¬ (proposed.val > (self.upper_bound.val : Int)) := by scalar_tac
      simp [h1, h2]

/- Informal: whenever `lower_bound ≤ upper_bound`, `clamp_size` lands inside
`[lower_bound, upper_bound]`. -/
theorem clamp_size_within_bounds (self : routing.resizer_bounds.ResizerBounds) (proposed : Std.I32)
    (hle : self.lower_bound.val ≤ self.upper_bound.val)
    (hu : (self.upper_bound.val : Int) ≤ IScalar.max .I32) :
    routing.resizer_bounds.ResizerBounds.clamp_size self proposed ⦃ r =>
      (self.lower_bound.val : Int) ≤ r.val ∧ r.val ≤ (self.upper_bound.val : Int) ⦄ := by
  have hl : (self.lower_bound.val : Int) ≤ IScalar.max .I32 := by scalar_tac
  apply WP.spec_mono (clamp_size_refines self proposed hl hu)
  intro r hr
  rw [hr]
  unfold ResizerBounds.Spec.clamp
  split_ifs <;> constructor <;> scalar_tac

/-! ## Delta clamping: `clamp_delta` and #1771 initial section size -/

/- Informal: when `current_size`, `delta`, and the adjusted result stay within `i32` bounds,
each `wrapping_add`/`wrapping_sub` is exact, so `clamp_delta` returns
`Spec.clampedDelta lower upper current delta = Spec.clamp lower upper (current + delta) - current`. -/
theorem clamp_delta_refines (self : routing.resizer_bounds.ResizerBounds)
    (current delta : Std.I32)
    (hl : (self.lower_bound.val : Int) ≤ IScalar.max .I32)
    (hu : (self.upper_bound.val : Int) ≤ IScalar.max .I32)
    (hcur : 0 ≤ current.val)
    (hprop_min : IScalar.min .I32 ≤ current.val + delta.val)
    (hprop_max : current.val + delta.val ≤ IScalar.max .I32)
    (hdiff_lo_min : IScalar.min .I32 ≤ (self.lower_bound.val : Int) - (current.val + delta.val))
    (hdiff_lo_max : (self.lower_bound.val : Int) - (current.val + delta.val) ≤ IScalar.max .I32)
    (hdiff_hi_min : IScalar.min .I32 ≤ (current.val + delta.val) - (self.upper_bound.val : Int))
    (hdiff_hi_max : (current.val + delta.val) - (self.upper_bound.val : Int) ≤ IScalar.max .I32) :
    routing.resizer_bounds.ResizerBounds.clamp_delta self current delta ⦃ r =>
      r.val = ResizerBounds.Spec.clampedDelta self.lower_bound.val self.upper_bound.val current.val delta.val ⦄ := by
  unfold routing.resizer_bounds.ResizerBounds.clamp_delta
  unfold ResizerBounds.Spec.clampedDelta ResizerBounds.Spec.clamp
  simp only [lift, bind_ok]
  have hpv : (core.num.I32.wrapping_add current delta).val = current.val + delta.val :=
    i32_wrapping_add_eq current delta hprop_min hprop_max
  step as ⟨lo, hlo⟩
  step as ⟨hi, hhi⟩
  split
  · simp only [WP.spec_ok]
    have hsub : (core.num.I32.wrapping_sub lo (core.num.I32.wrapping_add current delta)).val =
        (self.lower_bound.val : Int) - (current.val + delta.val) := by
      rw [i32_wrapping_sub_eq lo (core.num.I32.wrapping_add current delta)]
      · scalar_tac
      · scalar_tac
      · scalar_tac
    have hadd : (core.num.I32.wrapping_add delta
        (core.num.I32.wrapping_sub lo (core.num.I32.wrapping_add current delta))).val =
        (self.lower_bound.val : Int) - current.val := by
      rw [i32_wrapping_add_eq delta (core.num.I32.wrapping_sub lo (core.num.I32.wrapping_add current delta))]
      · scalar_tac
      · scalar_tac
      · scalar_tac
    have hcond : current.val + delta.val < (self.lower_bound.val : Int) := by scalar_tac
    simp [hcond, hadd]
  · split
    · simp only [WP.spec_ok]
      have hsub1 : (core.num.I32.wrapping_sub (core.num.I32.wrapping_add current delta) hi).val =
          (current.val + delta.val) - (self.upper_bound.val : Int) := by
        rw [i32_wrapping_sub_eq (core.num.I32.wrapping_add current delta) hi]
        · scalar_tac
        · scalar_tac
        · scalar_tac
      have hsub2 : (core.num.I32.wrapping_sub delta
          (core.num.I32.wrapping_sub (core.num.I32.wrapping_add current delta) hi)).val =
          (self.upper_bound.val : Int) - current.val := by
        rw [i32_wrapping_sub_eq delta (core.num.I32.wrapping_sub (core.num.I32.wrapping_add current delta) hi)]
        · scalar_tac
        · scalar_tac
        · scalar_tac
      have h1 : ¬ (current.val + delta.val < (self.lower_bound.val : Int)) := by scalar_tac
      have h2 : current.val + delta.val > (self.upper_bound.val : Int) := by scalar_tac
      simp [h1, h2, hsub2]
    · simp only [WP.spec_ok]
      have h1 : ¬ (current.val + delta.val < (self.lower_bound.val : Int)) := by scalar_tac
      have h2 : ¬ (current.val + delta.val > (self.upper_bound.val : Int)) := by scalar_tac
      simp [h1, h2]

/- Informal: `StartsAtLowerBound` and `WithinUpperBound` follow directly from `clamp_delta_refines`
whenever `lower_bound ≤ upper_bound`. -/
theorem starts_at_lower_bound (self : routing.resizer_bounds.ResizerBounds)
    (current delta : Std.I32)
    (hle : self.lower_bound.val ≤ self.upper_bound.val)
    (hu : (self.upper_bound.val : Int) ≤ IScalar.max .I32)
    (hcur : 0 ≤ current.val)
    (hprop_min : IScalar.min .I32 ≤ current.val + delta.val)
    (hprop_max : current.val + delta.val ≤ IScalar.max .I32)
    (hdiff_lo_min : IScalar.min .I32 ≤ (self.lower_bound.val : Int) - (current.val + delta.val))
    (hdiff_lo_max : (self.lower_bound.val : Int) - (current.val + delta.val) ≤ IScalar.max .I32)
    (hdiff_hi_min : IScalar.min .I32 ≤ (current.val + delta.val) - (self.upper_bound.val : Int))
    (hdiff_hi_max : (current.val + delta.val) - (self.upper_bound.val : Int) ≤ IScalar.max .I32) :
    routing.resizer_bounds.ResizerBounds.clamp_delta self current delta ⦃ r =>
      ResizerBounds.Spec.StartsAtLowerBound self.lower_bound.val current.val r.val ⦄ := by
  have hl : (self.lower_bound.val : Int) ≤ IScalar.max .I32 := by scalar_tac
  apply WP.spec_mono (clamp_delta_refines self current delta hl hu hcur hprop_min hprop_max
    hdiff_lo_min hdiff_lo_max hdiff_hi_min hdiff_hi_max)
  intro r hr
  unfold ResizerBounds.Spec.StartsAtLowerBound
  rw [hr]
  unfold ResizerBounds.Spec.clampedDelta ResizerBounds.Spec.clamp
  split_ifs <;> scalar_tac

theorem within_upper_bound (self : routing.resizer_bounds.ResizerBounds)
    (current delta : Std.I32)
    (hle : self.lower_bound.val ≤ self.upper_bound.val)
    (hu : (self.upper_bound.val : Int) ≤ IScalar.max .I32)
    (hcur : 0 ≤ current.val)
    (hprop_min : IScalar.min .I32 ≤ current.val + delta.val)
    (hprop_max : current.val + delta.val ≤ IScalar.max .I32)
    (hdiff_lo_min : IScalar.min .I32 ≤ (self.lower_bound.val : Int) - (current.val + delta.val))
    (hdiff_lo_max : (self.lower_bound.val : Int) - (current.val + delta.val) ≤ IScalar.max .I32)
    (hdiff_hi_min : IScalar.min .I32 ≤ (current.val + delta.val) - (self.upper_bound.val : Int))
    (hdiff_hi_max : (current.val + delta.val) - (self.upper_bound.val : Int) ≤ IScalar.max .I32) :
    routing.resizer_bounds.ResizerBounds.clamp_delta self current delta ⦃ r =>
      ResizerBounds.Spec.WithinUpperBound self.upper_bound.val current.val r.val ⦄ := by
  have hl : (self.lower_bound.val : Int) ≤ IScalar.max .I32 := by scalar_tac
  apply WP.spec_mono (clamp_delta_refines self current delta hl hu hcur hprop_min hprop_max
    hdiff_lo_min hdiff_lo_max hdiff_hi_min hdiff_hi_max)
  intro r hr
  unfold ResizerBounds.Spec.WithinUpperBound
  rw [hr]
  unfold ResizerBounds.Spec.clampedDelta ResizerBounds.Spec.clamp
  split_ifs <;> scalar_tac

/- Informal (#1771): for a deployment section whose `nr-of-instances` defaults to 1 and whose
`resizer` has `1 ≤ lower_bound ≤ upper_bound ≤ i32::MAX`, the initial resize with zero
pressure delta (`delta = 0`) returns `lower_bound - 1`, so `1 + delta' = lower_bound`. -/
theorem section_initial_size_reaches_lower_bound (self : routing.resizer_bounds.ResizerBounds)
    (hlo : 1 ≤ self.lower_bound.val)
    (hle : self.lower_bound.val ≤ self.upper_bound.val)
    (hu : (self.upper_bound.val : Int) ≤ IScalar.max .I32) :
    routing.resizer_bounds.ResizerBounds.clamp_delta self 1#i32 0#i32 ⦃ r =>
      ResizerBounds.Spec.sectionInstances + r.val = (self.lower_bound.val : Int) ⦄ := by
  have hl : (self.lower_bound.val : Int) ≤ IScalar.max .I32 := by scalar_tac
  apply WP.spec_mono (clamp_delta_refines self 1#i32 0#i32 hl hu
    (by scalar_tac) (by scalar_tac) (by scalar_tac)
    (by scalar_tac) (by scalar_tac) (by scalar_tac) (by scalar_tac))
  intro r hr
  rw [hr]
  unfold ResizerBounds.Spec.sectionInstances ResizerBounds.Spec.clampedDelta ResizerBounds.Spec.clamp
  split_ifs <;> scalar_tac

end ResizerBounds.Proofs

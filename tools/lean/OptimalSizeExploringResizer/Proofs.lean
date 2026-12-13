import HeavyQueueGuard
/-
Proofs about `OptimalResizerPolicy`
(`crates/fraktor-actor-kernel-domain/src/routing/optimal_resizer_policy.rs`, #1693),
against the Spec translated from `crates/fraktor-actor/specs/optimal_size_exploring_resizer.qnt`:

| `optimal_size_exploring_resizer.qnt` | theorem                                         |
|--------------------------------------|-------------------------------------------------|
| `isTimeForResize`                    | `is_time_for_resize_refines`                    |
| `streakStartPreserved`               | `next_underutilization_streak_preserves_start`  |
| streak clears when full              | `next_underutilization_streak_clears_when_full` |
| highest utilization monotone         | `next_underutilization_streak_monotone_highest` |
| `perfLogOnlyAfterConsecutiveFull`    | `should_record_performance_refines`             |
| `shouldDownsize`                     | `should_downsize_refines`                       |
| `downsizeNeverGrows`                 | `downsize_delta_never_grows`                    |
| `optimizeMovesHalfStep`              | `optimize_movement_refines`                     |
| explore step nonzero                 | `explore_delta_nonzero`                         |
| branch priority: downsize first      | `select_action_prioritizes_downsize`            |
| branch priority: no change on empty  | `select_action_no_change_when_empty_or_streak`  |
| `withinBounds`                       | `clamp_size_within_bounds`                      |
-/
import RestartHistory.Funs
import ResizerBounds.Proofs
import OptimalSizeExploringResizer.Spec

namespace OptimalSizeExploringResizer.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

/-! ## Schedule judgment: `is_time_for_resize` -/

/- Informal: when `check_time_nanos` is `none`, both code and spec return `true`; when `some last`,
the code checks `now_nanos > last` and then `now_nanos - last > action_interval_nanos`, which cannot
underflow under `now_nanos > last` and matches `Spec.isTimeForResize`. -/
theorem is_time_for_resize_refines
    (self : routing.optimal_resizer_policy.OptimalResizerPolicy)
    (check_time : Option Std.U64) (now : Std.U64) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.is_time_for_resize self check_time now ⦃ r =>
      r = OptimalSizeExploringResizer.Spec.isTimeForResize
        self.action_interval_nanos.val (check_time.map (·.val)) now.val ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.is_time_for_resize
  unfold OptimalSizeExploringResizer.Spec.isTimeForResize
  cases check_time with
  | none =>
    simp [WP.spec_ok]
  | some last =>
    simp only [Option.map_some]
    split
    · step as ⟨i, hi⟩
      by_cases h : now.val - last.val > self.action_interval_nanos.val
      · have hgt : i > self.action_interval_nanos := by scalar_tac
        have hlt : now.val > last.val := by scalar_tac
        simp [h, hgt, hlt]
      · have hngt : ¬ (i > self.action_interval_nanos) := by scalar_tac
        simp [h, hngt]
    · simp only [WP.spec_ok]
      have hnot : ¬ (now.val > last.val ∧ now.val - last.val > self.action_interval_nanos.val) := by
        scalar_tac
      simp [hnot]

/-! ## Underutilization streak transitions -/

/- Informal: when `utilized = current_size`, the pool is fully utilized and the streak clears to `none`. -/
theorem next_underutilization_streak_clears_when_full
    (prev : Option routing.underutilization_snapshot.UnderutilizationSnapshot)
    (now : Std.U64) (utilized current_size : Std.U32)
    (hfull : utilized = current_size) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.next_underutilization_streak
      prev now utilized current_size ⦃ r => r = none ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.next_underutilization_streak
  simp [hfull, WP.spec_ok]

/- Informal: when already in a streak `some prev` and still underutilized (`utilized ≠ current_size`),
the returned streak preserves `prev.start_nanos` (`streakStartPreserved`). -/
theorem next_underutilization_streak_preserves_start
    (prev : routing.underutilization_snapshot.UnderutilizationSnapshot)
    (now : Std.U64) (utilized current_size : Std.U32)
    (hunder : utilized ≠ current_size) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.next_underutilization_streak
      (some prev) now utilized current_size ⦃ r =>
        ∃ next, r = some next ∧ next.start_nanos = prev.start_nanos ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.next_underutilization_streak
  simp only [hunder, ↓reduceIte]
  unfold routing.underutilization_snapshot.UnderutilizationSnapshot.impl.highest_utilization
  unfold routing.underutilization_snapshot.UnderutilizationSnapshot.impl.start_nanos
  unfold routing.underutilization_snapshot.UnderutilizationSnapshot.new
  simp only [bind_ok]
  split <;> simp [WP.spec_ok]

/- Informal: when already in a streak `some prev` and still underutilized, `highest_utilization`
never decreases (`prev.highest_utilization ≤ next.highest_utilization` and `utilized ≤ next.highest_utilization`). -/
theorem next_underutilization_streak_monotone_highest
    (prev : routing.underutilization_snapshot.UnderutilizationSnapshot)
    (now : Std.U64) (utilized current_size : Std.U32)
    (hunder : utilized ≠ current_size) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.next_underutilization_streak
      (some prev) now utilized current_size ⦃ r =>
        ∃ next, r = some next ∧
          prev.highest_utilization.val ≤ next.highest_utilization.val ∧
          utilized.val ≤ next.highest_utilization.val ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.next_underutilization_streak
  simp only [hunder, ↓reduceIte]
  unfold routing.underutilization_snapshot.UnderutilizationSnapshot.impl.highest_utilization
  unfold routing.underutilization_snapshot.UnderutilizationSnapshot.impl.start_nanos
  unfold routing.underutilization_snapshot.UnderutilizationSnapshot.new
  simp only [bind_ok]
  split
  · simp only [bind_ok, WP.spec_ok]
    refine ⟨_, rfl, ?_, ?_⟩ <;> scalar_tac
  · simp only [bind_ok, WP.spec_ok]
    refine ⟨_, rfl, ?_, ?_⟩ <;> scalar_tac

/-! ## Performance recording guard: `should_record_performance` -/

/- Informal: `should_record_performance` returns `true` iff `fully_utilized`, `!had_streak`,
`has_check_time`, and `processed` is `some count` with `count > 0` (`perfLogOnlyAfterConsecutiveFull`). -/
theorem should_record_performance_refines
    (fully_utilized had_streak has_check_time : Bool)
    (processed : Option Std.U64) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.should_record_performance
      fully_utilized had_streak has_check_time processed ⦃ r =>
        r = OptimalSizeExploringResizer.Spec.CanRecordPerformance
          fully_utilized had_streak has_check_time (processed.map (·.val)) ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.should_record_performance
  unfold OptimalSizeExploringResizer.Spec.CanRecordPerformance
  cases fully_utilized <;> cases had_streak <;> cases has_check_time <;> cases processed
  all_goals simp [WP.spec_ok]

/-! ## Downsize judgment: `should_downsize` and `downsize_delta` -/

/- Informal: `should_downsize` matches `Spec.shouldDownsize` on the streak's start timestamp. -/
@[step]
theorem should_downsize_refines
    (self : routing.optimal_resizer_policy.OptimalResizerPolicy)
    (streak : Option routing.underutilization_snapshot.UnderutilizationSnapshot)
    (now : Std.U64) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.should_downsize self streak now ⦃ r =>
      r = OptimalSizeExploringResizer.Spec.shouldDownsize
        self.downsize_after_nanos.val (streak.map (·.start_nanos.val)) now.val ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.should_downsize
  unfold OptimalSizeExploringResizer.Spec.shouldDownsize
  cases streak with
  | none =>
    simp [WP.spec_ok]
  | some s =>
    unfold routing.underutilization_snapshot.UnderutilizationSnapshot.impl.start_nanos
    simp only [bind_ok, Option.map_some]
    split
    · step as ⟨i, hi⟩
      by_cases h : now.val - s.start_nanos.val > self.downsize_after_nanos.val
      · have hgt : i > self.downsize_after_nanos := by scalar_tac
        have hlt : now.val > s.start_nanos.val := by scalar_tac
        simp [h, hgt, hlt]
      · have hngt : ¬ (i > self.downsize_after_nanos) := by scalar_tac
        simp [h, hngt]
    · simp only [WP.spec_ok]
      have hnot : ¬ (now.val > s.start_nanos.val ∧ now.val - s.start_nanos.val > self.downsize_after_nanos.val) := by
        scalar_tac
      simp [hnot]

/- Informal: when `downsize_to - current_size` stays in `I32` range, `downsize_delta` matches
`Spec.downsizeDelta` and is never positive (`downsizeNeverGrows`). -/
theorem downsize_delta_never_grows (current_size downsize_to : Std.I32)
    (hmin : IScalar.min .I32 ≤ downsize_to.val - current_size.val) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.downsize_delta current_size downsize_to ⦃ r =>
      r.val = OptimalSizeExploringResizer.Spec.downsizeDelta current_size.val downsize_to.val ∧
      OptimalSizeExploringResizer.Spec.DownsizeNeverGrows r.val ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.downsize_delta
  unfold OptimalSizeExploringResizer.Spec.downsizeDelta
  unfold OptimalSizeExploringResizer.Spec.DownsizeNeverGrows
  split
  · step
    refine ⟨?_, ?_⟩
    · simp [*]
      scalar_tac
    · scalar_tac
  · simp only [WP.spec_ok]
    refine ⟨?_, ?_⟩
    · have hge : ¬ (downsize_to.val < current_size.val) := by scalar_tac
      simp [hge]
    · scalar_tac

/-! ## Optimization half-step: `optimize_movement` -/

/- Informal: for pool sizes in `[0, I32.max]`, `optimal_size - current_size` lies in
`[-I32.max, I32.max]`, and `(diff / 2) + (diff % 2)` stays inside `I32` even at `diff = I32.max`
(`1073741823 + 1 = 1073741824`), matching `Spec.optimizeMovement` (`optimizeMovesHalfStep`). -/
theorem optimize_movement_refines (current_size optimal_size : Std.I32)
    (hc0 : 0 ≤ current_size.val) (ho0 : 0 ≤ optimal_size.val) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.optimize_movement current_size optimal_size ⦃ r =>
      OptimalSizeExploringResizer.Spec.OptimizeMovesHalfStep current_size.val optimal_size.val r.val ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.optimize_movement
  unfold OptimalSizeExploringResizer.Spec.OptimizeMovesHalfStep
  unfold OptimalSizeExploringResizer.Spec.optimizeMovement
  step as ⟨diff, hdiff⟩
  step as ⟨q, hq⟩
  step as ⟨rem, hrem⟩
  have hmul : 2 * (diff.val.tdiv 2) + diff.val.tmod 2 = diff.val := Int.mul_tdiv_add_tmod diff.val 2
  have hrem_hi : diff.val.tmod 2 < 2 := Int.tmod_lt_of_pos diff.val (by decide)
  have hrem_lo : -2 < diff.val.tmod 2 := by
    have h := Int.tmod_lt_of_pos (-diff.val) (by decide : (0 : Int) < 2)
    rw [Int.neg_tmod] at h
    scalar_tac
  step as ⟨sum, hsum⟩
  rw [hsum, hq, hrem, hdiff]

/-! ## Exploration step: `explore_delta` -/

/- Informal: `explore_delta` always produces a non-zero step (magnitude at least 1),
with negative sign when `scale_down` is true and positive otherwise. -/
theorem explore_delta_nonzero (sampled_step : Std.I32) (scale_down : Bool)
    (hmax : sampled_step.val ≤ IScalar.max .I32) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.explore_delta sampled_step scale_down ⦃ r =>
      r.val ≠ 0 ∧ (if scale_down then r.val < 0 else r.val > 0) ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.explore_delta
  split
  · cases scale_down
    · simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      constructor <;> scalar_tac
    · simp only [bind_ok, ↓reduceIte]
      step
      constructor <;> scalar_tac
  · cases scale_down
    · simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      constructor <;> scalar_tac
    · simp only [bind_ok, ↓reduceIte]
      step
      constructor <;> scalar_tac

/-! ## Branch priority: `select_action` -/

/- Informal: when `shouldDownsize` holds, `select_action` always returns `Downsize`. -/
theorem select_action_prioritizes_downsize
    (self : routing.optimal_resizer_policy.OptimalResizerPolicy)
    (streak : Option routing.underutilization_snapshot.UnderutilizationSnapshot)
    (now : Std.U64) (perf_log_empty stop_exploring choose_explore : Bool)
    (hdue : OptimalSizeExploringResizer.Spec.shouldDownsize
      self.downsize_after_nanos.val (streak.map (·.start_nanos.val)) now.val = true) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.select_action
      self streak now perf_log_empty stop_exploring choose_explore ⦃ r =>
        r = routing.optimal_resizer_action.OptimalResizerAction.Downsize ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.select_action
  step as ⟨b, hb⟩
  simp [hb, hdue, WP.spec_ok]

/- Informal: when not due to downsize and `perf_log_empty` is true, `select_action` returns `NoChange`. -/
theorem select_action_no_change_when_empty_or_streak
    (self : routing.optimal_resizer_policy.OptimalResizerPolicy)
    (streak : Option routing.underutilization_snapshot.UnderutilizationSnapshot)
    (now : Std.U64) (stop_exploring choose_explore : Bool)
    (hnotdue : OptimalSizeExploringResizer.Spec.shouldDownsize
      self.downsize_after_nanos.val (streak.map (·.start_nanos.val)) now.val = false) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.select_action
      self streak now true stop_exploring choose_explore ⦃ r =>
        r = routing.optimal_resizer_action.OptimalResizerAction.NoChange ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.select_action
  step as ⟨b, hb⟩
  simp [hb, hnotdue, WP.spec_ok]

/-! ## Bounds clamping: `clamp_size` -/

/- Informal: `OptimalResizerPolicy.clamp_size` delegates to `ResizerBounds.clamp_size`, so
whenever `lower_bound ≤ upper_bound ≤ i32::MAX`, the clamped size stays in `[lower_bound, upper_bound]`
(`withinBounds`). -/
theorem clamp_size_within_bounds
    (self : routing.optimal_resizer_policy.OptimalResizerPolicy)
    (proposed : Std.I32)
    (hle : self.lower_bound.val ≤ self.upper_bound.val)
    (hmax : (self.upper_bound.val : Int) ≤ IScalar.max .I32) :
    routing.optimal_resizer_policy.OptimalResizerPolicy.clamp_size self proposed ⦃ r =>
      OptimalSizeExploringResizer.Spec.WithinBounds
        (self.lower_bound.val : Int) (self.upper_bound.val : Int) r.val ⦄ := by
  unfold routing.optimal_resizer_policy.OptimalResizerPolicy.clamp_size
  unfold routing.resizer_bounds.ResizerBounds.new
  unfold OptimalSizeExploringResizer.Spec.WithinBounds
  simp only [bind_ok]
  exact ResizerBounds.Proofs.clamp_size_within_bounds
    { lower_bound := self.lower_bound, upper_bound := self.upper_bound, messages_per_resize := 1#u32 }
    proposed hle hmax

end OptimalSizeExploringResizer.Proofs

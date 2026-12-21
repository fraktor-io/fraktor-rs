-- SPDX-License-Identifier: Apache-2.0
import MqConcurrency.Funs

open Aeneas Aeneas.Std Result
namespace mq_concurrency_domain

open action config_error decision policy_config

/-- Total specification of `compute_desired`: never panics, fails closed (`none`) iff configuration
bounds are invalid, clamps valid results to `[min_concurrency, max_concurrency]`, and returns
`min_concurrency` when zero `fraktor-mq` runners are online. -/
theorem compute_desired_spec (online slots min_c max_c : U32) :
    compute_desired online slots min_c max_c ⦃ r =>
      match r with
      | none => slots = 0#u32 ∨ min_c = 0#u32 ∨ max_c.val < min_c.val
      | some d =>
        1 ≤ slots.val ∧ 1 ≤ min_c.val ∧ min_c.val ≤ max_c.val ∧
        min_c.val ≤ d.val ∧ d.val ≤ max_c.val ∧
        (online = 0#u32 → d = min_c) ⦄ := by
  unfold compute_desired
  split
  · rename_i hs
    rw [WP.spec_ok]; dsimp only
    exact Or.inl hs
  · split
    · rename_i _ hm
      rw [WP.spec_ok]; dsimp only
      exact Or.inr (Or.inl hm)
    · split
      · rename_i _ _ hgt
        rw [WP.spec_ok]; dsimp only
        exact Or.inr (Or.inr (by scalar_tac))
      · rename_i hs hm hngt
        step as ⟨raw, hraw⟩
        split
        · rename_i hlt
          rw [WP.spec_ok]; dsimp only
          refine ⟨by scalar_tac, by scalar_tac, by scalar_tac, le_refl _, by scalar_tac, fun _ => rfl⟩
        · split
          · rename_i hnlt hgt
            rw [WP.spec_ok]; dsimp only
            refine ⟨by scalar_tac, by scalar_tac, by scalar_tac, by scalar_tac, le_refl _, fun h0 => ?_⟩
            subst h0
            simp at hraw
            scalar_tac
          · rename_i hnlt hngt2
            rw [WP.spec_ok]; dsimp only
            refine ⟨by scalar_tac, by scalar_tac, by scalar_tac, by scalar_tac, by scalar_tac, fun h0 => ?_⟩
            subst h0
            simp at hraw
            scalar_tac

/-- `desired` always stays within `[min_concurrency, max_concurrency]` for valid bounds. -/
theorem compute_desired_in_bounds
    (online slots min_c max_c : U32)
    (hslots : 1 ≤ slots.val)
    (hmin : 1 ≤ min_c.val)
    (horder : min_c.val ≤ max_c.val) :
    compute_desired online slots min_c max_c ⦃ r =>
      ∃ d, r = some d ∧ min_c.val ≤ d.val ∧ d.val ≤ max_c.val ⦄ := by
  refine WP.spec_mono (compute_desired_spec online slots min_c max_c) ?_
  intro r hr
  cases r with
  | none =>
    rcases hr with hs | hm | hgt <;> scalar_tac
  | some d =>
    exact ⟨d, rfl, hr.2.2.2.1, hr.2.2.2.2.1⟩

/-- When `online_mq_runners == 0`, `desired` clamps to `min_concurrency` (never `0`). -/
theorem compute_desired_zero_runners
    (slots min_c max_c : U32)
    (hslots : 1 ≤ slots.val)
    (hmin : 1 ≤ min_c.val)
    (horder : min_c.val ≤ max_c.val) :
    compute_desired 0#u32 slots min_c max_c ⦃ r => r = some min_c ⦄ := by
  refine WP.spec_mono (compute_desired_spec 0#u32 slots min_c max_c) ?_
  intro r hr
  cases r with
  | none =>
    rcases hr with hs | hm | hgt <;> scalar_tac
  | some d =>
    rw [hr.2.2.2.2.2 rfl]

/-- Scale-down immediacy: whenever `desired < current`, `decide_hysteresis` emits
`Action.ScaleDown desired` immediately on the first step and resets `next_up_streak` to `0`. -/
theorem scale_down_immediate
    (current desired up_streak threshold : U32)
    (hthresh : 1 ≤ threshold.val)
    (hdown : desired.val < current.val) :
    decide_hysteresis current desired up_streak threshold =
      ok (some { desired, action := .ScaleDown desired, next_up_streak := 0#u32 }) := by
  unfold decide_hysteresis
  have hth_ne : ¬ (threshold = 0#u32) := by scalar_tac
  have hlt : desired < current := by scalar_tac
  simp only [hth_ne, hlt, ↓reduceIte]

/-- Idempotency: whenever `desired == current`, `decide_hysteresis` emits `Action.NoOp`
(no ruleset mutation) and resets `next_up_streak` to `0`. -/
theorem steady_noop
    (current desired up_streak threshold : U32)
    (hthresh : 1 ≤ threshold.val)
    (heq : desired = current) :
    decide_hysteresis current desired up_streak threshold =
      ok (some { desired, action := .NoOp, next_up_streak := 0#u32 }) := by
  subst heq
  unfold decide_hysteresis
  have hth_ne : ¬ (threshold = 0#u32) := by scalar_tac
  simp [hth_ne]

/-- Scale-up damping: whenever `desired > current` and `up_streak + 1 < scale_up_threshold`,
`decide_hysteresis` emits `Action.HoldForScaleUp` (no mutation) and increments `next_up_streak`
by `1`. -/
theorem scale_up_damped
    (current desired up_streak threshold : U32)
    (hthresh : 1 ≤ threshold.val)
    (hup : current.val < desired.val)
    (hdamp : up_streak.val + 1 < threshold.val) :
    decide_hysteresis current desired up_streak threshold ⦃ r =>
      ∃ next, r = some { desired, action := .HoldForScaleUp next, next_up_streak := next } ∧
        next.val = up_streak.val + 1 ∧
        Action.mutates_ruleset (.HoldForScaleUp next) = ok false ⦄ := by
  unfold decide_hysteresis
  have hmax : (core.num.U32.MAX).val = 2 ^ 32 - 1 := by simp [core.num.U32.MAX]; decide
  have hth_ne : ¬ (threshold = 0#u32) := by scalar_tac
  have hnot_lt : ¬ (desired < current) := by scalar_tac
  have hnot_eq : ¬ (desired = current) := by scalar_tac
  have hnot_max : ¬ (up_streak = core.num.U32.MAX) := by scalar_tac
  simp only [hth_ne, hnot_lt, hnot_eq, hnot_max, ↓reduceIte]
  step as ⟨candidate, hcand⟩
  have hnot_ge : ¬ (candidate >= threshold) := by scalar_tac
  simp only [hnot_ge, ↓reduceIte]
  rw [WP.spec_ok]; dsimp only
  exact ⟨candidate, rfl, by scalar_tac, rfl⟩

/-- Scale-up trigger: whenever `desired > current` and `up_streak + 1 ≥ scale_up_threshold`,
`decide_hysteresis` emits `Action.ScaleUp target` stepping smoothly by `+1` (`target = current + 1`)
with `current < target ≤ desired` and `next_up_streak = 0`. -/
theorem scale_up_fires
    (current desired up_streak threshold : U32)
    (hthresh : 1 ≤ threshold.val)
    (hup : current.val < desired.val)
    (hready : threshold.val ≤ up_streak.val + 1) :
    decide_hysteresis current desired up_streak threshold ⦃ r =>
      ∃ target, r = some { desired, action := .ScaleUp target, next_up_streak := 0#u32 } ∧
        target.val = current.val + 1 ∧ current.val < target.val ∧ target.val ≤ desired.val ⦄ := by
  unfold decide_hysteresis
  have hmax : (core.num.U32.MAX).val = 2 ^ 32 - 1 := by simp [core.num.U32.MAX]; decide
  have hth_ne : ¬ (threshold = 0#u32) := by scalar_tac
  have hnot_lt : ¬ (desired < current) := by scalar_tac
  have hnot_eq : ¬ (desired = current) := by scalar_tac
  simp only [hth_ne, hnot_lt, hnot_eq, ↓reduceIte]
  split
  · simp only [bind_ok]
    have hge : core.num.U32.MAX >= threshold := by scalar_tac
    simp only [hge, ↓reduceIte]
    step as ⟨target, htarget⟩
    exact ⟨target, rfl, by scalar_tac, by scalar_tac, by scalar_tac⟩
  · rename_i hnot_max
    step as ⟨candidate, hcand⟩
    have hge : candidate >= threshold := by scalar_tac
    simp only [hge, ↓reduceIte]
    step as ⟨target, htarget⟩
    exact ⟨target, rfl, by scalar_tac, by scalar_tac, by scalar_tac⟩

/-- Total specification of `decide_hysteresis`: never overflows or panics, fails closed on zero
threshold, and satisfies all asymmetric hysteresis invariants on every emitted decision. -/
theorem decide_hysteresis_spec (current desired up_streak threshold : U32) :
    decide_hysteresis current desired up_streak threshold ⦃ r =>
      match r with
      | none => threshold = 0#u32
      | some dec =>
        1 ≤ threshold.val ∧ dec.desired = desired ∧
        (∀ target, dec.action = .ScaleUp target →
          current.val < target.val ∧ target.val ≤ desired.val ∧
          target.val = current.val + 1 ∧ dec.next_up_streak = 0#u32) ∧
        (∀ target, dec.action = .ScaleDown target →
          target = desired ∧ desired.val < current.val ∧ dec.next_up_streak = 0#u32) ∧
        (dec.action = .NoOp → desired = current ∧ dec.next_up_streak = 0#u32) ⦄ := by
  unfold decide_hysteresis
  split
  · rename_i hth
    rw [WP.spec_ok]; dsimp only
    exact hth
  · split
    · rename_i hth hlt
      rw [WP.spec_ok]; dsimp only
      refine ⟨by scalar_tac, rfl, fun _ h => by cases h, ?_, fun h => by cases h⟩
      intro target h
      cases h
      exact ⟨rfl, by scalar_tac, rfl⟩
    · split
      · rename_i hth _ heq
        rw [WP.spec_ok]; dsimp only
        refine ⟨by scalar_tac, rfl, fun _ h => by cases h, fun _ h => by cases h, ?_⟩
        intro _
        exact ⟨heq, rfl⟩
      · rename_i hth hnlt hneq
        have hmax : (core.num.U32.MAX).val = 2 ^ 32 - 1 := by simp [core.num.U32.MAX]; decide
        split
        · simp only [bind_ok]
          split
          · step as ⟨target, htarget⟩
            refine ⟨by scalar_tac, rfl, ?_, fun _ h => by cases h, fun h => by cases h⟩
            intro t h
            cases h
            exact ⟨by scalar_tac, by scalar_tac, by scalar_tac, rfl⟩
          · rw [WP.spec_ok]; dsimp only
            exact ⟨by scalar_tac, rfl, fun _ h => by cases h, fun _ h => by cases h, fun h => by cases h⟩
        · rename_i hnot_max
          step as ⟨candidate, hcand⟩
          split
          · step as ⟨target, htarget⟩
            refine ⟨by scalar_tac, rfl, ?_, fun _ h => by cases h, fun h => by cases h⟩
            intro t h
            cases h
            exact ⟨by scalar_tac, by scalar_tac, by scalar_tac, rfl⟩
          · rw [WP.spec_ok]; dsimp only
            exact ⟨by scalar_tac, rfl, fun _ h => by cases h, fun _ h => by cases h, fun h => by cases h⟩

/-- End-to-end scale-up safety on `evaluate`: whenever `Action.ScaleUp target` fires,
`current < target ≤ desired ≤ max_concurrency` and `next_up_streak = 0`. -/
theorem evaluate_scale_up_safe
    (config : PolicyConfig) (online current up_streak : U32) :
    evaluate config online current up_streak ⦃ r =>
      ∀ dec target, r = some dec → dec.action = .ScaleUp target →
        current.val < target.val ∧ target.val ≤ dec.desired.val ∧
          dec.desired.val ≤ config.max_concurrency.val ∧
          dec.next_up_streak = 0#u32 ⦄ := by
  unfold evaluate
  step with compute_desired_spec online config.slots_per_entry config.min_concurrency config.max_concurrency as ⟨o, ho⟩
  cases o with
  | none =>
    rw [WP.spec_ok]
    rfl; dsimp only
    intro _ _ h
    cases h
  | some desired =>
    refine WP.spec_mono (decide_hysteresis_spec current desired up_streak config.scale_up_threshold) ?_
    intro r hr dec target hsome hact
    subst hsome
    have ⟨_, hdeq, hscale, _, _⟩ := hr
    have ⟨hgt, hle, _, hstreak⟩ := hscale target hact
    rw [hdeq]
    exact ⟨hgt, hle, ho.2.2.2.2.1, hstreak⟩

/-- Fail-closed: `evaluate` returns `none` whenever any configuration invariant is violated. -/
theorem evaluate_invalid_config_none
    (config : PolicyConfig) (online current up_streak : U32)
    (hinvalid : config.slots_per_entry = 0#u32 ∨ config.min_concurrency = 0#u32 ∨
      config.max_concurrency.val < config.min_concurrency.val ∨ config.scale_up_threshold = 0#u32) :
    evaluate config online current up_streak ⦃ r => r = none ⦄ := by
  unfold evaluate
  step with compute_desired_spec online config.slots_per_entry config.min_concurrency config.max_concurrency as ⟨o, ho⟩
  cases o with
  | none =>
    rw [WP.spec_ok]
    rfl
  | some desired =>
    refine WP.spec_mono (decide_hysteresis_spec current desired up_streak config.scale_up_threshold) ?_
    intro r hr
    cases r with
    | none => rfl
    | some dec =>
      have ⟨hs_ok, hm_ok, hord_ok, _, _, _⟩ := ho
      have ⟨hth_ok, _, _, _, _⟩ := hr
      rcases hinvalid with hs | hm | hgt | hth <;> scalar_tac

/-- `NoOp` and `HoldForScaleUp` never mutate the ruleset and carry no target concurrency. -/
theorem non_mutating_actions_preserve_ruleset (streak : U32) :
    Action.mutates_ruleset .NoOp = ok false ∧
    Action.target .NoOp = ok none ∧
    Action.mutates_ruleset (.HoldForScaleUp streak) = ok false ∧
    Action.target (.HoldForScaleUp streak) = ok none :=
  ⟨rfl, rfl, rfl, rfl⟩

/-- `ScaleDown` and `ScaleUp` mutate the ruleset and expose their exact target concurrency. -/
theorem mutating_actions_target (target : U32) :
    Action.mutates_ruleset (.ScaleDown target) = ok true ∧
    Action.target (.ScaleDown target) = ok (some target) ∧
    Action.mutates_ruleset (.ScaleUp target) = ok true ∧
    Action.target (.ScaleUp target) = ok (some target) :=
  ⟨rfl, rfl, rfl, rfl⟩

/-- Non-scheduled runs (such as `workflow_dispatch`) never fire `ScaleUp` and hold `prev_streak`. -/
theorem schedule_gate_holds_scale_up (desired target next prev_streak : U32) :
    Decision.apply_schedule_gate
      { desired, action := .ScaleUp target, next_up_streak := next } prev_streak false =
      ok { desired, action := .HoldForScaleUp prev_streak, next_up_streak := prev_streak } := rfl

/-- Non-scheduled runs never advance a pending `HoldForScaleUp` streak. -/
theorem schedule_gate_holds_streak (desired s next prev_streak : U32) :
    Decision.apply_schedule_gate
      { desired, action := .HoldForScaleUp s, next_up_streak := next } prev_streak false =
      ok { desired, action := .HoldForScaleUp prev_streak, next_up_streak := prev_streak } := rfl

/-- Non-scheduled runs still allow immediate safety `ScaleDown`. -/
theorem schedule_gate_preserves_scale_down (desired target next prev_streak : U32) :
    Decision.apply_schedule_gate
      { desired, action := .ScaleDown target, next_up_streak := next } prev_streak false =
      ok { desired, action := .ScaleDown target, next_up_streak := next } := rfl

/-- Non-scheduled runs preserve `NoOp`. -/
theorem schedule_gate_preserves_noop (desired next prev_streak : U32) :
    Decision.apply_schedule_gate
      { desired, action := .NoOp, next_up_streak := next } prev_streak false =
      ok { desired, action := .NoOp, next_up_streak := next } := rfl

/-- Scheduled runs pass decisions through unchanged. -/
theorem schedule_gate_scheduled_identity (dec : Decision) (prev_streak : U32) :
    Decision.apply_schedule_gate dec prev_streak true = ok dec := rfl

/-- `PolicyConfig.validate` succeeds iff every bound invariant holds. -/
theorem policy_config_validate_ok_iff (cfg : PolicyConfig) :
    PolicyConfig.validate cfg = ok (core.result.Result.Ok cfg) ↔
      1 ≤ cfg.slots_per_entry.val ∧
      1 ≤ cfg.min_concurrency.val ∧
      cfg.min_concurrency.val ≤ cfg.max_concurrency.val ∧
      1 ≤ cfg.scale_up_threshold.val := by
  unfold PolicyConfig.validate
  constructor
  · intro h
    split at h
    · simp at h
    · split at h
      · simp at h
      · split at h
        · simp at h
        · split at h
          · simp at h
          · exact ⟨by scalar_tac, by scalar_tac, by scalar_tac, by scalar_tac⟩
  · rintro ⟨hs, hm, hord, hth⟩
    have hs_ne : ¬ (cfg.slots_per_entry = 0#u32) := by scalar_tac
    have hm_ne : ¬ (cfg.min_concurrency = 0#u32) := by scalar_tac
    have hnot_gt : ¬ (cfg.min_concurrency > cfg.max_concurrency) := by scalar_tac
    have hth_ne : ¬ (cfg.scale_up_threshold = 0#u32) := by scalar_tac
    simp only [hs_ne, hm_ne, hnot_gt, hth_ne, ↓reduceIte]

/-- `PolicyConfig.new` delegates directly to `PolicyConfig.validate`. -/
theorem policy_config_new_eq_validate (slots min_c max_c threshold : U32) :
    PolicyConfig.new slots min_c max_c threshold =
      PolicyConfig.validate {
        slots_per_entry := slots,
        min_concurrency := min_c,
        max_concurrency := max_c,
        scale_up_threshold := threshold
      } := rfl

end mq_concurrency_domain

-- SPDX-License-Identifier: Apache-2.0
import MqConcurrency.Funs

open Aeneas Aeneas.Std Result
namespace mq_concurrency_domain

open action config_error cycle decision policy_config runner_count

private theorem min_concurrency_floor_val : MIN_CONCURRENCY_FLOOR.val = 2 := by
  simp [MIN_CONCURRENCY_FLOOR]

/-- Total specification of `compute_desired`: never panics, fails closed (`none`) iff configuration
bounds are invalid (including `min_concurrency < 2`), clamps valid results to
`[min_concurrency, max_concurrency]` (hence always `>= 2`), and returns `min_concurrency` when zero
`fraktor-mq` runners are online. -/
theorem compute_desired_spec (online slots min_c max_c : U32) :
    compute_desired online slots min_c max_c ⦃ r =>
      match r with
      | none => slots = 0#u32 ∨ min_c.val < 2 ∨ max_c.val < min_c.val
      | some d =>
        1 ≤ slots.val ∧ 2 ≤ min_c.val ∧ min_c.val ≤ max_c.val ∧
        min_c.val ≤ d.val ∧ d.val ≤ max_c.val ∧
        (online = 0#u32 → d = min_c) ⦄ := by
  have hfloor := min_concurrency_floor_val
  unfold compute_desired
  split
  · rename_i hs
    rw [WP.spec_ok]; dsimp only
    exact Or.inl hs
  · split
    · rename_i _ hm
      rw [WP.spec_ok]; dsimp only
      exact Or.inr (Or.inl (by scalar_tac))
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

/-- `desired` always stays within `[min_concurrency, max_concurrency]` (and `>= 2`) for valid bounds. -/
theorem compute_desired_in_bounds
    (online slots min_c max_c : U32)
    (hslots : 1 ≤ slots.val)
    (hmin : 2 ≤ min_c.val)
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

/-- When `online_mq_runners == 0`, `desired` clamps to `min_concurrency` (`>= 2`, never `0` or `1`). -/
theorem compute_desired_zero_runners
    (slots min_c max_c : U32)
    (hslots : 1 ≤ slots.val)
    (hmin : 2 ≤ min_c.val)
    (horder : min_c.val ≤ max_c.val) :
    compute_desired 0#u32 slots min_c max_c ⦃ r => r = some min_c ⦄ := by
  refine WP.spec_mono (compute_desired_spec 0#u32 slots min_c max_c) ?_
  intro r hr
  cases r with
  | none =>
    rcases hr with hs | hm | hgt <;> scalar_tac
  | some d =>
    rw [hr.2.2.2.2.2 rfl]

/-- Scheduled runs are always eligible to advance scale-up hysteresis. -/
theorem can_advance_scale_up_scheduled (elapsed cooldown : U32) :
    can_advance_scale_up true elapsed cooldown = ok true := rfl

/-- Zero cooldown fails closed for non-scheduled runs. -/
theorem can_advance_scale_up_zero_cooldown (elapsed : U32) :
    can_advance_scale_up false elapsed 0#u32 = ok false := rfl

/-- Non-scheduled runs before the cooldown elapses cannot advance scale-up hysteresis. -/
theorem can_advance_scale_up_before_cooldown
    (elapsed cooldown : U32)
    (hlt : elapsed.val < cooldown.val) :
    can_advance_scale_up false elapsed cooldown = ok false := by
  unfold can_advance_scale_up
  have hcd : ¬ (cooldown = 0#u32) := by scalar_tac
  have hge : ¬ (elapsed >= cooldown) := by scalar_tac
  simp [hcd, hge]

/-- Non-scheduled runs once a positive cooldown has elapsed are eligible to advance scale-up. -/
theorem can_advance_scale_up_after_cooldown
    (elapsed cooldown : U32)
    (hpos : 1 ≤ cooldown.val)
    (hge : cooldown.val ≤ elapsed.val) :
    can_advance_scale_up false elapsed cooldown = ok true := by
  unfold can_advance_scale_up
  have hcd : ¬ (cooldown = 0#u32) := by scalar_tac
  have hcmp : elapsed >= cooldown := by scalar_tac
  simp [hcd, hcmp]

/-- A settled count that is too low (`desired < current`) drops straight to `desired` in one step
and resets `next_up_streak` to `0`, whatever streak is pending. `evaluate_cycle` decides when a
count is settled (#2494). -/
theorem scale_down_to_desired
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
  rw [WP.spec_ok]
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
      refine ⟨by scalar_tac, rfl, (fun _ h => nomatch h), ?_, (fun h => nomatch h)⟩
      intro target h
      cases h
      exact ⟨rfl, by scalar_tac, rfl⟩
    · split
      · rename_i hth _ heq
        rw [WP.spec_ok]; dsimp only
        refine ⟨by scalar_tac, rfl, (fun _ h => nomatch h), (fun _ h => nomatch h), ?_⟩
        intro _
        exact ⟨heq, rfl⟩
      · rename_i hth hnlt hneq
        have hmax : (core.num.U32.MAX).val = 2 ^ 32 - 1 := by simp [core.num.U32.MAX]; decide
        split
        · simp only [bind_ok]
          split
          · step as ⟨target, htarget⟩
            refine ⟨by scalar_tac, ?_, (fun _ h => nomatch h), (fun h => nomatch h)⟩
            intro t h
            cases h
            exact ⟨by scalar_tac, by scalar_tac, by scalar_tac⟩
          · rw [WP.spec_ok]; dsimp only
            exact ⟨by scalar_tac, rfl, (fun _ h => nomatch h), (fun _ h => nomatch h), (fun h => nomatch h)⟩
        · rename_i hnot_max
          step as ⟨candidate, hcand⟩
          split
          · step as ⟨target, htarget⟩
            refine ⟨by scalar_tac, ?_, (fun _ h => nomatch h), (fun h => nomatch h)⟩
            intro t h
            cases h
            exact ⟨by scalar_tac, by scalar_tac, by scalar_tac⟩
          · rw [WP.spec_ok]; dsimp only
            exact ⟨by scalar_tac, rfl, (fun _ h => nomatch h), (fun _ h => nomatch h), (fun h => nomatch h)⟩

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

/-- Fail-closed: `evaluate` returns `none` whenever any configuration invariant is violated
(including `min_concurrency < 2`). -/
theorem evaluate_invalid_config_none
    (config : PolicyConfig) (online current up_streak : U32)
    (hinvalid : config.slots_per_entry = 0#u32 ∨ config.min_concurrency.val < 2 ∨
      config.max_concurrency.val < config.min_concurrency.val ∨ config.scale_up_threshold = 0#u32) :
    evaluate config online current up_streak ⦃ r => r = none ⦄ := by
  unfold evaluate
  step with compute_desired_spec online config.slots_per_entry config.min_concurrency config.max_concurrency as ⟨o, ho⟩
  cases o with
  | none =>
    rw [WP.spec_ok]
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

/-- Gated runs (`allow_scale_up = false`) never fire `ScaleUp` and hold `prev_streak`. -/
theorem scale_up_gate_holds_scale_up (desired target next prev_streak : U32) :
    Decision.apply_scale_up_gate
      { desired, action := .ScaleUp target, next_up_streak := next } prev_streak false =
      ok { desired, action := .HoldForScaleUp prev_streak, next_up_streak := prev_streak } := rfl

/-- Gated runs never advance a pending `HoldForScaleUp` streak. -/
theorem scale_up_gate_holds_streak (desired s next prev_streak : U32) :
    Decision.apply_scale_up_gate
      { desired, action := .HoldForScaleUp s, next_up_streak := next } prev_streak false =
      ok { desired, action := .HoldForScaleUp prev_streak, next_up_streak := prev_streak } := rfl

/-- Gated runs still allow `ScaleDown`. -/
theorem scale_up_gate_preserves_scale_down (desired target next prev_streak : U32) :
    Decision.apply_scale_up_gate
      { desired, action := .ScaleDown target, next_up_streak := next } prev_streak false =
      ok { desired, action := .ScaleDown target, next_up_streak := next } := rfl

/-- Gated runs preserve `NoOp`. -/
theorem scale_up_gate_preserves_noop (desired next prev_streak : U32) :
    Decision.apply_scale_up_gate
      { desired, action := .NoOp, next_up_streak := next } prev_streak false =
      ok { desired, action := .NoOp, next_up_streak := next } := rfl

/-- Eligible runs (`allow_scale_up = true`) pass decisions through unchanged. -/
theorem scale_up_gate_allowed_identity (dec : Decision) (prev_streak : U32) :
    Decision.apply_scale_up_gate dec prev_streak true = ok dec := rfl

/-- Total specification of `evaluate`: never panics, and whenever it returns `some dec`,
`dec.desired` is clamped to `[min_concurrency, max_concurrency]` (hence `>= 2`) and `dec` satisfies
the full asymmetric hysteresis contract across all three capacity regimes (`<`, `=`, `>`). -/
theorem evaluate_spec
    (config : PolicyConfig) (online current up_streak : U32) :
    evaluate config online current up_streak ⦃ r =>
      ∀ dec, r = some dec →
        1 ≤ config.scale_up_threshold.val ∧
        2 ≤ config.min_concurrency.val ∧
        config.min_concurrency.val ≤ dec.desired.val ∧
        dec.desired.val ≤ config.max_concurrency.val ∧
        (dec.desired.val < current.val →
          dec = { desired := dec.desired, action := .ScaleDown dec.desired, next_up_streak := 0#u32 }) ∧
        (dec.desired = current →
          dec = { desired := dec.desired, action := .NoOp, next_up_streak := 0#u32 }) ∧
        (current.val < dec.desired.val →
          (∃ target, dec = { desired := dec.desired, action := .ScaleUp target, next_up_streak := 0#u32 }) ∨
          (∃ next, dec = { desired := dec.desired, action := .HoldForScaleUp next, next_up_streak := next })) ⦄ := by
  unfold evaluate
  step with compute_desired_spec online config.slots_per_entry config.min_concurrency config.max_concurrency as ⟨o, ho⟩
  cases o with
  | none =>
    rw [WP.spec_ok]
    intro _ h
    cases h
  | some desired =>
    dsimp only at ho ⊢
    by_cases hth0 : config.scale_up_threshold = 0#u32
    · refine WP.spec_mono (decide_hysteresis_spec current desired up_streak config.scale_up_threshold) ?_
      intro r hr dec hsome
      subst hsome
      have ⟨hth1, _, _, _, _⟩ := hr
      scalar_tac
    · have hth1 : 1 ≤ config.scale_up_threshold.val := by scalar_tac
      by_cases hdown : desired.val < current.val
      · rw [scale_down_to_desired current desired up_streak config.scale_up_threshold hth1 hdown, WP.spec_ok]
        intro dec hsome
        cases hsome
        refine ⟨hth1, ho.2.1, ho.2.2.2.1, ho.2.2.2.2.1, fun _ => rfl, ?_, ?_⟩
        · intro heq
          subst heq
          scalar_tac
        · intro hup
          scalar_tac
      · by_cases heq : desired = current
        · rw [steady_noop current desired up_streak config.scale_up_threshold hth1 heq, WP.spec_ok]
          intro dec hsome
          cases hsome
          refine ⟨hth1, ho.2.1, ho.2.2.2.1, ho.2.2.2.2.1, ?_, fun _ => rfl, ?_⟩
          · intro hlt
            subst heq
            scalar_tac
          · intro hup
            subst heq
            scalar_tac
        · have hup : current.val < desired.val := by scalar_tac
          by_cases hdamp : up_streak.val + 1 < config.scale_up_threshold.val
          · refine WP.spec_mono (scale_up_damped current desired up_streak config.scale_up_threshold hth1 hup hdamp) ?_
            intro r ⟨next, hr, _, _⟩ dec hsome
            rw [hr] at hsome
            cases hsome
            refine ⟨hth1, ho.2.1, ho.2.2.2.1, ho.2.2.2.2.1, ?_, ?_, fun _ => Or.inr ⟨next, rfl⟩⟩
            · intro hlt
              scalar_tac
            · intro hdeq
              subst hdeq
              scalar_tac
          · have hready : config.scale_up_threshold.val ≤ up_streak.val + 1 := by scalar_tac
            refine WP.spec_mono (scale_up_fires current desired up_streak config.scale_up_threshold hth1 hup hready) ?_
            intro r ⟨target, hr, _, _, _⟩ dec hsome
            rw [hr] at hsome
            cases hsome
            refine ⟨hth1, ho.2.1, ho.2.2.2.1, ho.2.2.2.2.1, ?_, ?_, fun _ => Or.inl ⟨target, rfl⟩⟩
            · intro hlt
              scalar_tac
            · intro hdeq
              subst hdeq
              scalar_tac

/-- Gated runs (`allow_scale_up = false`) never emit `Action.ScaleUp`, hold `prev_streak` whenever
the raw action was `ScaleUp` or `HoldForScaleUp`, and preserve `ScaleDown` and `NoOp` unchanged. -/
theorem scale_up_gate_blocked_spec (dec : Decision) (prev_streak : U32) :
    Decision.apply_scale_up_gate dec prev_streak false ⦃ d =>
      d.desired = dec.desired ∧
      (∀ target, d.action ≠ .ScaleUp target) ∧
      (∀ target, dec.action = .ScaleUp target →
        d = { desired := dec.desired, action := .HoldForScaleUp prev_streak, next_up_streak := prev_streak }) ∧
      (∀ s, dec.action = .HoldForScaleUp s →
        d = { desired := dec.desired, action := .HoldForScaleUp prev_streak, next_up_streak := prev_streak }) ∧
      (∀ target, dec.action = .ScaleDown target → d = dec) ∧
      (dec.action = .NoOp → d = dec) ⦄ := by
  rcases dec with ⟨desired, action, next⟩
  cases action with
  | ScaleDown target =>
    rw [scale_up_gate_preserves_scale_down, WP.spec_ok]
    dsimp only
    exact ⟨rfl, (fun _ h => nomatch h), (fun _ h => nomatch h), (fun _ h => nomatch h), (fun _ _ => rfl), (fun h => nomatch h)⟩
  | ScaleUp target =>
    rw [scale_up_gate_holds_scale_up, WP.spec_ok]
    dsimp only
    exact ⟨rfl, (fun _ h => nomatch h), (fun _ _ => rfl), (fun _ h => nomatch h), (fun _ h => nomatch h), (fun h => nomatch h)⟩
  | HoldForScaleUp s =>
    rw [scale_up_gate_holds_streak, WP.spec_ok]
    dsimp only
    exact ⟨rfl, (fun _ h => nomatch h), (fun _ h => nomatch h), (fun _ _ => rfl), (fun _ h => nomatch h), (fun h => nomatch h)⟩
  | NoOp =>
    rw [scale_up_gate_preserves_noop, WP.spec_ok]
    dsimp only
    exact ⟨rfl, (fun _ h => nomatch h), (fun _ h => nomatch h), (fun _ h => nomatch h), (fun _ h => nomatch h), (fun _ => rfl)⟩

/-- Scheduled runs (`is_scheduled = true`) pass every `evaluate` result through unchanged. -/
theorem evaluate_with_schedule_scheduled_eq
    (config : PolicyConfig) (online current up_streak elapsed cooldown : U32) (o : Option Decision)
    (heval : evaluate config online current up_streak = ok o) :
    evaluate_with_schedule config online current up_streak true elapsed cooldown = ok o := by
  unfold evaluate_with_schedule
  rw [can_advance_scale_up_scheduled, bind_ok, heval, bind_ok]
  cases o with
  | none => rfl
  | some dec =>
    simp only [scale_up_gate_allowed_identity, bind_ok]

/-- Cooled-down non-scheduled runs (`1 ≤ cooldown ≤ elapsed`) pass every `evaluate` result through
unchanged so scale-up progresses even when `schedule` ticks are delayed or dropped (#2176). -/
theorem evaluate_with_schedule_cooled_down_eq
    (config : PolicyConfig) (online current up_streak elapsed cooldown : U32) (o : Option Decision)
    (hpos : 1 ≤ cooldown.val)
    (hge : cooldown.val ≤ elapsed.val)
    (heval : evaluate config online current up_streak = ok o) :
    evaluate_with_schedule config online current up_streak false elapsed cooldown = ok o := by
  unfold evaluate_with_schedule
  rw [can_advance_scale_up_after_cooldown elapsed cooldown hpos hge, bind_ok, heval, bind_ok]
  cases o with
  | none => rfl
  | some dec =>
    simp only [scale_up_gate_allowed_identity, bind_ok]

/-- End-to-end rapid-burst safety (#2118, #2176): any non-scheduled `evaluate_with_schedule` run
before the cooldown elapses (`elapsed < cooldown`) never emits `Action.ScaleUp`, holds `up_streak`
unchanged without mutating the ruleset whenever `current < desired`, and emits
`Action.ScaleDown desired` (with `desired >= 2`, resetting `next_up_streak` to `0`) whenever
`desired < current`. -/
theorem evaluate_with_schedule_burst_spec
    (config : PolicyConfig) (online current up_streak elapsed cooldown : U32)
    (hlt : elapsed.val < cooldown.val) :
    evaluate_with_schedule config online current up_streak false elapsed cooldown ⦃ r =>
      ∀ dec, r = some dec →
        2 ≤ dec.desired.val ∧
        (∀ target, dec.action ≠ .ScaleUp target) ∧
        (current.val < dec.desired.val →
          dec = { desired := dec.desired, action := .HoldForScaleUp up_streak, next_up_streak := up_streak } ∧
          Action.mutates_ruleset dec.action = ok false) ∧
        (dec.desired.val < current.val →
          dec = { desired := dec.desired, action := .ScaleDown dec.desired, next_up_streak := 0#u32 } ∧
          Action.mutates_ruleset dec.action = ok true) ⦄ := by
  unfold evaluate_with_schedule
  rw [can_advance_scale_up_before_cooldown elapsed cooldown hlt, bind_ok]
  step with evaluate_spec config online current up_streak as ⟨o, ho⟩
  cases o with
  | none =>
    dsimp only
    rw [WP.spec_ok]
    intro _ h
    cases h
  | some raw =>
    dsimp only
    have ⟨_, hmin2, hmin_le, _, hdown_raw, _, hup_raw⟩ := ho raw rfl
    have hdes2 : 2 ≤ raw.desired.val := Nat.le_trans hmin2 hmin_le
    rcases raw with ⟨desired, action, next⟩
    cases action with
    | ScaleDown target =>
      simp only [scale_up_gate_preserves_scale_down, bind_ok, WP.spec_ok]
      intro dec hsome
      cases hsome
      refine ⟨hdes2, (fun _ h => nomatch h), ?_, ?_⟩
      · intro hup
        rcases hup_raw hup with ⟨_, h⟩ | ⟨_, h⟩ <;> cases h
      · intro hdown
        exact ⟨hdown_raw hdown, rfl⟩
    | ScaleUp target =>
      simp only [scale_up_gate_holds_scale_up, bind_ok, WP.spec_ok]
      intro dec hsome
      cases hsome
      refine ⟨hdes2, (fun _ h => nomatch h), (fun _ => ⟨rfl, rfl⟩), ?_⟩
      · intro hdown
        cases hdown_raw hdown
    | HoldForScaleUp s =>
      simp only [scale_up_gate_holds_streak, bind_ok, WP.spec_ok]
      intro dec hsome
      cases hsome
      refine ⟨hdes2, (fun _ h => nomatch h), (fun _ => ⟨rfl, rfl⟩), ?_⟩
      · intro hdown
        cases hdown_raw hdown
    | NoOp =>
      simp only [scale_up_gate_preserves_noop, bind_ok, WP.spec_ok]
      intro dec hsome
      cases hsome
      refine ⟨hdes2, (fun _ h => nomatch h), ?_, ?_⟩
      · intro hup
        rcases hup_raw hup with ⟨_, h⟩ | ⟨_, h⟩ <;> cases h
      · intro hdown
        cases hdown_raw hdown

/-- Iterated streak state across `n` consecutive cooldown-blocked event-driven ticks (#2118, #2176). -/
def non_scheduled_burst_streak
    (raw_steps : Nat → Decision) (initial_streak : U32) : Nat → Result U32
  | 0 => ok initial_streak
  | n + 1 => do
    let s ← non_scheduled_burst_streak raw_steps initial_streak n
    let d ← Decision.apply_scale_up_gate (raw_steps n) s false
    ok d.next_up_streak

/-- Burst-invariance (#2118, #2176): applying any number `n` of consecutive cooldown-blocked
`Decision.apply_scale_up_gate` steps while `current < desired` (raw action is `ScaleUp` or
`HoldForScaleUp`) leaves the persisted `up_streak` identically equal to `initial_streak`. -/
theorem non_scheduled_burst_preserves_streak
    (raw_steps : Nat → Decision) (initial_streak : U32)
    (hup : ∀ k, (∃ target, (raw_steps k).action = .ScaleUp target) ∨
      (∃ s, (raw_steps k).action = .HoldForScaleUp s)) :
    ∀ n, non_scheduled_burst_streak raw_steps initial_streak n = ok initial_streak := by
  intro n
  induction n with
  | zero => rfl
  | succ k ih =>
    unfold non_scheduled_burst_streak
    rw [ih, bind_ok]
    rcases hup k with ⟨target, hact⟩ | ⟨s, hact⟩
    · cases hdec : raw_steps k with
      | mk desired action next =>
        rw [hdec] at hact
        dsimp only at hact
        subst hact
        simp only [scale_up_gate_holds_scale_up, bind_ok]
    · cases hdec : raw_steps k with
      | mk desired action next =>
        rw [hdec] at hact
        dsimp only at hact
        subst hact
        simp only [scale_up_gate_holds_streak, bind_ok]

/-- The highest count of a cycle is never below an earlier one or the new one, and it is one of
them (#2494). -/
theorem recounted_keeps_the_highest_count (count : RunnerCount) (online elapsed : U32) :
    ∃ peak, RunnerCount.recounted count online elapsed = ok (.Recounted peak elapsed) ∧
      ∃ before, RunnerCount.peak_online count = ok before ∧
        before.val ≤ peak.val ∧ online.val ≤ peak.val ∧ (peak = before ∨ peak = online) := by
  obtain ⟨before, hbefore⟩ : ∃ before, RunnerCount.peak_online count = ok before := by
    cases count <;> exact ⟨_, rfl⟩
  unfold RunnerCount.recounted
  rw [hbefore, bind_ok]
  by_cases hgt : online > before
  · refine ⟨online, by simp [hgt], before, rfl, by scalar_tac, le_refl _, Or.inr rfl⟩
  · refine ⟨before, by simp [hgt], before, rfl, le_refl _, by scalar_tac, Or.inl rfl⟩

/-- More runners never mean a lower `desired`. With `recounted_keeps_the_highest_count`, one count
that is enough makes the highest count of the cycle enough. -/
theorem compute_desired_mono
    (online peak slots min_c max_c d : U32)
    (hle : online.val ≤ peak.val)
    (hd : compute_desired online slots min_c max_c = ok (some d)) :
    ∃ dpeak, compute_desired peak slots min_c max_c = ok (some dpeak) ∧ d.val ≤ dpeak.val := by
  unfold compute_desired at hd ⊢
  by_cases hs : slots = 0#u32
  · simp [hs] at hd
  by_cases hm : min_c < MIN_CONCURRENCY_FLOOR
  · simp [hs, hm] at hd
  by_cases ho : min_c > max_c
  · simp [hs, hm, ho] at hd
  have hpos : slots.val ≠ 0 := by scalar_tac
  obtain ⟨raw, hraw, hrawv⟩ := UScalar.div_spec online hpos
  obtain ⟨rawp, hrawp, hrawpv⟩ := UScalar.div_spec peak hpos
  have hdiv : raw.val ≤ rawp.val := by
    rw [hrawv, hrawpv]
    exact Nat.div_le_div_right hle
  simp only [hs, hm, ho, hraw, hrawp, bind_ok, ↓reduceIte] at hd ⊢
  by_cases hlow : rawp < min_c
  · have hlow' : raw < min_c := by scalar_tac
    simp only [hlow', ↓reduceIte, ok.injEq, Option.some.injEq] at hd
    exact ⟨min_c, by simp only [hlow, ↓reduceIte], by rw [hd]⟩
  · by_cases hhigh : rawp > max_c
    · refine ⟨max_c, by simp only [hlow, hhigh, ↓reduceIte], ?_⟩
      split at hd
      · simp only [ok.injEq, Option.some.injEq] at hd
        subst hd
        scalar_tac
      · split at hd <;> simp only [ok.injEq, Option.some.injEq] at hd <;> subst hd <;> scalar_tac
    · refine ⟨rawp, by simp only [hlow, hhigh, ↓reduceIte], ?_⟩
      split at hd
      · simp only [ok.injEq, Option.some.injEq] at hd
        subst hd
        scalar_tac
      · split at hd <;> simp only [ok.injEq, Option.some.injEq] at hd <;> subst hd <;> scalar_tac

private theorem recount_window_val : RECOUNT_WINDOW_SECS.val = 180 := by
  simp [RECOUNT_WINDOW_SECS]

/-- `evaluate` on a count whose `desired` is known. -/
private theorem evaluate_of_desired
    (config : PolicyConfig) (online current up_streak desired : U32)
    (hd : compute_desired online config.slots_per_entry config.min_concurrency config.max_concurrency =
      ok (some desired)) :
    evaluate config online current up_streak =
      decide_hysteresis current desired up_streak config.scale_up_threshold := by
  unfold evaluate
  rw [hd, bind_ok]

/-- A `ScaleDown` on counts that do not span the window asks for another count. Every other
decision, and a `ScaleDown` after the window, ends the cycle unchanged (#2494). -/
theorem confirm_scale_down_cases (desired target streak next : U32) (passed : Bool) :
    Decision.confirm_scale_down { desired, action := .ScaleDown target, next_up_streak := next } false =
      ok .Recount ∧
    Decision.confirm_scale_down { desired, action := .ScaleDown target, next_up_streak := next } true =
      ok (.Decided { desired, action := .ScaleDown target, next_up_streak := next }) ∧
    Decision.confirm_scale_down { desired, action := .ScaleUp target, next_up_streak := next } passed =
      ok (.Decided { desired, action := .ScaleUp target, next_up_streak := next }) ∧
    Decision.confirm_scale_down { desired, action := .HoldForScaleUp streak, next_up_streak := next } passed =
      ok (.Decided { desired, action := .HoldForScaleUp streak, next_up_streak := next }) ∧
    Decision.confirm_scale_down { desired, action := .NoOp, next_up_streak := next } passed =
      ok (.Decided { desired, action := .NoOp, next_up_streak := next }) :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- A first count that is too low never lowers the concurrency. It asks for another count (#2494). -/
theorem first_low_count_recounts
    (config : PolicyConfig) (online current up_streak elapsed cooldown desired : U32) (scheduled : Bool)
    (hthresh : 1 ≤ config.scale_up_threshold.val)
    (hd : compute_desired online config.slots_per_entry config.min_concurrency config.max_concurrency =
      ok (some desired))
    (hdown : desired.val < current.val) :
    evaluate_cycle config (.First online) current up_streak scheduled elapsed cooldown =
      ok (some .Recount) := by
  have hcan : ∃ b, can_advance_scale_up scheduled elapsed cooldown = ok b := by
    unfold can_advance_scale_up
    split
    · exact ⟨_, rfl⟩
    · split <;> exact ⟨_, rfl⟩
  obtain ⟨b, hb⟩ := hcan
  unfold evaluate_cycle evaluate_with_schedule
  simp only [hb, bind_ok, evaluate_of_desired config online current up_streak desired hd,
    scale_down_to_desired current desired up_streak config.scale_up_threshold hthresh hdown]
  cases b
  · simp only [scale_up_gate_preserves_scale_down, bind_ok, Decision.confirm_scale_down,
      Bool.false_eq_true, ↓reduceIte]
  · simp only [scale_up_gate_allowed_identity, bind_ok, Decision.confirm_scale_down,
      Bool.false_eq_true, ↓reduceIte]

/-- Before the window has passed, a shortage never lowers the concurrency (#2494). -/
theorem shortage_before_the_window_recounts
    (config : PolicyConfig) (peak waited current up_streak elapsed cooldown desired : U32) (scheduled : Bool)
    (hthresh : 1 ≤ config.scale_up_threshold.val)
    (hd : compute_desired peak config.slots_per_entry config.min_concurrency config.max_concurrency =
      ok (some desired))
    (hdown : desired.val < current.val)
    (hearly : waited.val < 180) :
    evaluate_cycle config (.Recounted peak waited) current up_streak scheduled elapsed cooldown =
      ok (some .Recount) := by
  have hw := recount_window_val
  have hnot : ¬ (waited >= RECOUNT_WINDOW_SECS) := by scalar_tac
  unfold evaluate_cycle
  simp only [evaluate_of_desired config peak current up_streak desired hd,
    scale_down_to_desired current desired up_streak config.scale_up_threshold hthresh hdown, bind_ok,
    scale_up_gate_preserves_scale_down, hnot, decide_false, Decision.confirm_scale_down,
    Bool.false_eq_true, ↓reduceIte]

/-- A shortage that is still there at 180 seconds always lowers the concurrency, straight to the
value for the highest count, and resets the streak (#2494). -/
theorem lasting_shortage_lowers
    (config : PolicyConfig) (peak waited current up_streak elapsed cooldown desired : U32) (scheduled : Bool)
    (hthresh : 1 ≤ config.scale_up_threshold.val)
    (hd : compute_desired peak config.slots_per_entry config.min_concurrency config.max_concurrency =
      ok (some desired))
    (hdown : desired.val < current.val)
    (hlate : 180 ≤ waited.val) :
    evaluate_cycle config (.Recounted peak waited) current up_streak scheduled elapsed cooldown =
      ok (some (.Decided { desired, action := .ScaleDown desired, next_up_streak := 0#u32 })) := by
  have hw := recount_window_val
  have hge : waited >= RECOUNT_WINDOW_SECS := by scalar_tac
  unfold evaluate_cycle
  simp only [evaluate_of_desired config peak current up_streak desired hd,
    scale_down_to_desired current desired up_streak config.scale_up_threshold hthresh hdown, bind_ok,
    scale_up_gate_preserves_scale_down, hge, decide_true, Decision.confirm_scale_down, ↓reduceIte]

/-- A cycle that counted again and found enough runners ends without a ruleset write, at any time:
it neither lowers nor raises, and it never advances the streak (#2494). -/
theorem enough_runners_after_a_recount_keep
    (config : PolicyConfig) (peak waited current up_streak elapsed cooldown desired : U32) (scheduled : Bool)
    (hd : compute_desired peak config.slots_per_entry config.min_concurrency config.max_concurrency =
      ok (some desired))
    (henough : current.val ≤ desired.val) :
    evaluate_cycle config (.Recounted peak waited) current up_streak scheduled elapsed cooldown ⦃ r =>
      ∀ c, r = some c → ∃ dec, c = .Decided dec ∧
        Action.mutates_ruleset dec.action = ok false ∧ dec.next_up_streak.val ≤ up_streak.val ⦄ := by
  unfold evaluate_cycle
  simp only [evaluate_of_desired config peak current up_streak desired hd]
  step with decide_hysteresis_spec current desired up_streak config.scale_up_threshold as ⟨o, ho⟩
  cases o with
  | none =>
    dsimp only
    rw [WP.spec_ok]
    intro _ h
    cases h
  | some dec =>
    rcases dec with ⟨dd, action, next⟩
    dsimp only at ho ⊢
    cases action with
    | ScaleDown target =>
      have ⟨_, hlt, _⟩ := ho.2.2.2.1 target rfl
      scalar_tac
    | ScaleUp target =>
      simp only [scale_up_gate_holds_scale_up, bind_ok, Decision.confirm_scale_down, WP.spec_ok]
      intro c hsome
      cases hsome
      exact ⟨_, rfl, rfl, le_refl _⟩
    | HoldForScaleUp s =>
      simp only [scale_up_gate_holds_streak, bind_ok, Decision.confirm_scale_down, WP.spec_ok]
      intro c hsome
      cases hsome
      exact ⟨_, rfl, rfl, le_refl _⟩
    | NoOp =>
      have ⟨_, hnext⟩ := ho.2.2.2.2 rfl
      simp only [scale_up_gate_preserves_noop, bind_ok, Decision.confirm_scale_down, WP.spec_ok]
      intro c hsome
      cases hsome
      refine ⟨_, rfl, rfl, ?_⟩
      dsimp only
      rw [hnext]
      scalar_tac

/-- A first count that is enough decides exactly as `evaluate_with_schedule` does, so counting
again changes neither the raise nor the steady state (#2494). -/
theorem first_count_that_is_enough_decides_as_before
    (config : PolicyConfig) (online current up_streak elapsed cooldown : U32) (scheduled : Bool)
    (dec : Decision)
    (hsched : evaluate_with_schedule config online current up_streak scheduled elapsed cooldown = ok (some dec))
    (hkeeps : ∀ target, dec.action ≠ .ScaleDown target) :
    evaluate_cycle config (.First online) current up_streak scheduled elapsed cooldown =
      ok (some (.Decided dec)) := by
  unfold evaluate_cycle
  simp only [hsched, bind_ok]
  rcases dec with ⟨dd, action, next⟩
  cases action with
  | ScaleDown target => exact absurd rfl (hkeeps target)
  | ScaleUp target => simp only [Decision.confirm_scale_down, bind_ok]
  | HoldForScaleUp s => simp only [Decision.confirm_scale_down, bind_ok]
  | NoOp => simp only [Decision.confirm_scale_down, bind_ok]

/-- `PolicyConfig.validate` succeeds iff every bound invariant holds (including `min_concurrency >= 2`). -/
theorem policy_config_validate_ok_iff (cfg : PolicyConfig) :
    PolicyConfig.validate cfg = ok (core.result.Result.Ok cfg) ↔
      1 ≤ cfg.slots_per_entry.val ∧
      2 ≤ cfg.min_concurrency.val ∧
      cfg.min_concurrency.val ≤ cfg.max_concurrency.val ∧
      1 ≤ cfg.scale_up_threshold.val := by
  have hfloor := min_concurrency_floor_val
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
    have hm_ge : ¬ (cfg.min_concurrency < MIN_CONCURRENCY_FLOOR) := by scalar_tac
    have hnot_gt : ¬ (cfg.min_concurrency > cfg.max_concurrency) := by scalar_tac
    have hth_ne : ¬ (cfg.scale_up_threshold = 0#u32) := by scalar_tac
    simp only [hs_ne, hm_ge, hnot_gt, hth_ne, ↓reduceIte]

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

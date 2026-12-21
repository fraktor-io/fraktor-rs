-- SPDX-License-Identifier: Apache-2.0
import RetryBackoff.Funs

open Aeneas Aeneas.Std Result

namespace retry_backoff_domain

/-- Pure mathematical specification of one bounded exponential backoff step. -/
def nextStepSpec (curr cap mult : Nat) : Nat :=
  let c := min curr cap
  if mult ≤ 1 then c else min (c * mult) cap

/-- Pure mathematical specification of iterating `nextStepSpec` `k` times from `d`. -/
def iterDelay (cap mult : Nat) : Nat → Nat → Nat
  | 0, d => d
  | k + 1, d => iterDelay cap mult k (nextStepSpec d cap mult)

/-- Pure mathematical specification of `delay_for_attempt`. -/
def delaySpec (init cap mult attempt : Nat) : Nat :=
  iterDelay cap mult attempt (min init cap)

private theorem nextStepSpec_le_cap (curr cap mult : Nat) :
    nextStepSpec curr cap mult ≤ cap := by
  unfold nextStepSpec
  dsimp only
  split
  · exact Nat.min_le_right curr cap
  · exact Nat.min_le_right _ cap

private theorem nextStepSpec_ge_self (curr cap mult : Nat) (h : curr ≤ cap) :
    curr ≤ nextStepSpec curr cap mult := by
  unfold nextStepSpec
  dsimp only
  rw [Nat.min_eq_left h]
  split
  · exact Nat.le_refl curr
  · rename_i hgt
    have hm : 1 ≤ mult := by scalar_tac
    have hmul : curr ≤ curr * mult := by
      calc curr = curr * 1 := (Nat.mul_one curr).symm
        _ ≤ curr * mult := Nat.mul_le_mul_left curr hm
    exact Nat.le_min.mpr ⟨hmul, h⟩

private theorem nextStepSpec_cap (cap mult : Nat) :
    nextStepSpec cap cap mult = cap :=
  Nat.le_antisymm (nextStepSpec_le_cap cap cap mult) (nextStepSpec_ge_self cap cap mult (Nat.le_refl cap))

private theorem nextStepSpec_zero (cap mult : Nat) :
    nextStepSpec 0 cap mult = 0 := by
  unfold nextStepSpec
  dsimp only
  simp

private theorem nextStepSpec_le_one (curr cap mult : Nat) (hm : mult ≤ 1) (h : curr ≤ cap) :
    nextStepSpec curr cap mult = curr := by
  unfold nextStepSpec
  dsimp only
  rw [Nat.min_eq_left h]
  simp [hm]

private theorem iterDelay_fixed (cap mult : Nat) :
    ∀ (k d : Nat), nextStepSpec d cap mult = d → iterDelay cap mult k d = d
  | 0, _, _ => rfl
  | k + 1, d, hfix => by
    simp only [iterDelay, hfix]
    exact iterDelay_fixed cap mult k d hfix

private theorem iterDelay_add (cap mult : Nat) :
    ∀ (a b d : Nat), iterDelay cap mult (a + b) d = iterDelay cap mult b (iterDelay cap mult a d)
  | 0, b, d => by simp [iterDelay]
  | a + 1, b, d => by
    have h : a + 1 + b = (a + b) + 1 := by scalar_tac
    rw [h]
    simp only [iterDelay]
    exact iterDelay_add cap mult a b (nextStepSpec d cap mult)

private theorem iterDelay_succ_right (cap mult k d : Nat) :
    iterDelay cap mult (k + 1) d = nextStepSpec (iterDelay cap mult k d) cap mult := by
  rw [iterDelay_add cap mult k 1 d]
  rfl

private theorem iterDelay_le_cap (cap mult : Nat) :
    ∀ (k d : Nat), d ≤ cap → iterDelay cap mult k d ≤ cap
  | 0, _, hd => hd
  | k + 1, d, _ => by
    simp only [iterDelay]
    exact iterDelay_le_cap cap mult k (nextStepSpec d cap mult) (nextStepSpec_le_cap d cap mult)

private theorem iterDelay_ge_start (cap mult : Nat) :
    ∀ (k d : Nat), d ≤ cap → d ≤ iterDelay cap mult k d
  | 0, d, _ => Nat.le_refl d
  | k + 1, d, hd => by
    simp only [iterDelay]
    have h1 : d ≤ nextStepSpec d cap mult := nextStepSpec_ge_self d cap mult hd
    have h2 : nextStepSpec d cap mult ≤ iterDelay cap mult k (nextStepSpec d cap mult) :=
      iterDelay_ge_start cap mult k (nextStepSpec d cap mult) (nextStepSpec_le_cap d cap mult)
    exact Nat.le_trans h1 h2

private theorem delaySpec_le_cap (init cap mult attempt : Nat) :
    delaySpec init cap mult attempt ≤ cap :=
  iterDelay_le_cap cap mult attempt (min init cap) (Nat.min_le_right init cap)

private theorem delaySpec_ge_init (init cap mult attempt : Nat) (h : init ≤ cap) :
    init ≤ delaySpec init cap mult attempt := by
  unfold delaySpec
  rw [Nat.min_eq_left h]
  exact iterDelay_ge_start cap mult attempt init h

private theorem delaySpec_monotone (init cap mult attempt : Nat) :
    delaySpec init cap mult attempt ≤ delaySpec init cap mult (attempt + 1) := by
  unfold delaySpec
  rw [iterDelay_succ_right]
  exact nextStepSpec_ge_self _ cap mult (iterDelay_le_cap cap mult attempt (min init cap) (Nat.min_le_right init cap))

/-- `clamp_delay` returns the minimum of `delay_ms` and `max_delay_ms`. -/
theorem clamp_delay_spec (delay_ms max_delay_ms : U64) :
    clamp_delay delay_ms max_delay_ms ⦃ r => r.val = min delay_ms.val max_delay_ms.val ⦄ := by
  unfold clamp_delay
  split
  · rename_i hlt
    simp only [WP.spec_ok]
    exact (Nat.min_eq_left (by scalar_tac)).symm
  · rename_i hge
    simp only [WP.spec_ok]
    exact (Nat.min_eq_right (by scalar_tac)).symm

/-- `cap_to_remaining` returns `delay_ms` when `remaining_ms` is `none`, or its minimum with the
remaining budget when `some rem`. -/
theorem cap_to_remaining_spec (delay_ms : U64) (remaining_ms : Option U64) :
    cap_to_remaining delay_ms remaining_ms ⦃ r =>
      r.val = match remaining_ms with
        | none => delay_ms.val
        | some rem => min delay_ms.val rem.val ⦄ := by
  unfold cap_to_remaining
  cases remaining_ms with
  | none => simp only [WP.spec_ok]
  | some rem => exact clamp_delay_spec delay_ms rem

/-- `next_step_delay` refines `nextStepSpec` without arithmetic overflow for all `U64`/`U32` inputs. -/
theorem next_step_delay_spec (current_ms max_delay_ms : U64) (multiplier : U32) :
    next_step_delay current_ms max_delay_ms multiplier
      ⦃ r => r.val = nextStepSpec current_ms.val max_delay_ms.val multiplier.val ⦄ := by
  unfold next_step_delay
  step with clamp_delay_spec as ⟨clamped, hclamped⟩
  split
  · rename_i hm
    have hm' : multiplier.val ≤ 1 := by scalar_tac
    simp only [WP.spec_ok, nextStepSpec, hm', ↓reduceIte, hclamped]
  · rename_i hm
    have hm' : ¬ (multiplier.val ≤ 1) := by scalar_tac
    simp only [lift, bind_ok]
    have hfactor : (UScalar.cast .U64 multiplier).val = multiplier.val :=
      UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
    have hpos : 0 < (UScalar.cast .U64 multiplier).val := by
      rw [hfactor]; scalar_tac
    step as ⟨threshold, hthreshold⟩
    split
    · rename_i hgt
      simp only [WP.spec_ok, nextStepSpec, hm', ↓reduceIte]
      have hlt : max_delay_ms.val / (UScalar.cast .U64 multiplier).val < clamped.val := by
        rw [← hthreshold]; scalar_tac
      have hover : max_delay_ms.val < clamped.val * (UScalar.cast .U64 multiplier).val :=
        (Nat.div_lt_iff_lt_mul hpos).mp hlt
      rw [hclamped, hfactor] at hover
      exact (Nat.min_eq_right (Nat.le_of_lt hover)).symm
    · rename_i hle
      have hle' : clamped.val ≤ max_delay_ms.val / (UScalar.cast .U64 multiplier).val := by
        rw [← hthreshold]; scalar_tac
      have hfit : clamped.val * (UScalar.cast .U64 multiplier).val ≤ max_delay_ms.val :=
        (Nat.le_div_iff_mul_le hpos).mp hle'
      have hbound : clamped.val * (UScalar.cast .U64 multiplier).val ≤ U64.max :=
        Nat.le_trans hfit (by scalar_tac)
      step as ⟨prod, hprod⟩
      simp only [nextStepSpec, hm', ↓reduceIte]
      rw [hprod, hclamped, hfactor]
      rw [hclamped, hfactor] at hfit
      exact (Nat.min_eq_left hfit).symm

/-- `next_step_delay` never exceeds `max_delay_ms`. -/
theorem next_step_delay_bounded (current_ms max_delay_ms : U64) (multiplier : U32) :
    next_step_delay current_ms max_delay_ms multiplier ⦃ r => r.val ≤ max_delay_ms.val ⦄ := by
  refine WP.spec_mono (next_step_delay_spec current_ms max_delay_ms multiplier) ?_
  intro r hr
  rw [hr]
  exact nextStepSpec_le_cap current_ms.val max_delay_ms.val multiplier.val

/-- `next_step_delay` is monotonically non-decreasing whenever `current_ms ≤ max_delay_ms`. -/
theorem next_step_delay_monotone (current_ms max_delay_ms : U64) (multiplier : U32)
    (h : current_ms.val ≤ max_delay_ms.val) :
    next_step_delay current_ms max_delay_ms multiplier ⦃ r => current_ms.val ≤ r.val ⦄ := by
  refine WP.spec_mono (next_step_delay_spec current_ms max_delay_ms multiplier) ?_
  intro r hr
  rw [hr]
  exact nextStepSpec_ge_self current_ms.val max_delay_ms.val multiplier.val h

/-- Strict doubling below cap: when `multiplier == 2` and `2 * d ≤ max_delay_ms`, `next_step_delay`
returns exactly `2 * d`. -/
theorem next_step_delay_strict_doubling (d max_delay_ms : U64)
    (h : 2 * d.val ≤ max_delay_ms.val) :
    next_step_delay d max_delay_ms 2#u32 ⦃ r => r.val = 2 * d.val ⦄ := by
  refine WP.spec_mono (next_step_delay_spec d max_delay_ms 2#u32) ?_
  intro r hr
  rw [hr]
  unfold nextStepSpec
  dsimp only
  have hle : d.val ≤ max_delay_ms.val := by scalar_tac
  rw [Nat.min_eq_left hle]
  have hnot : ¬ ((2#u32).val ≤ 1) := by decide
  simp only [hnot, ↓reduceIte]
  have h2 : (2#u32).val = 2 := by decide
  rw [h2, Nat.mul_comm d.val 2]
  exact Nat.min_eq_left h

private theorem delay_for_attempt_loop_spec (max_delay_ms : U64) (multiplier attempt : U32)
    (delay : U64) (step : U32) (hstep : step.val ≤ attempt.val) (hle : delay.val ≤ max_delay_ms.val) :
    delay_for_attempt_loop max_delay_ms multiplier attempt delay step
      ⦃ r => r.val = iterDelay max_delay_ms.val multiplier.val (attempt.val - step.val) delay.val ⦄ := by
  unfold delay_for_attempt_loop
  refine loop.spec_decr_nat
    (fun s : U64 × U32 => attempt.val - s.2.val)
    (fun s => s.2.val ≤ attempt.val ∧ s.1.val ≤ max_delay_ms.val ∧
      iterDelay max_delay_ms.val multiplier.val (attempt.val - s.2.val) s.1.val =
        iterDelay max_delay_ms.val multiplier.val (attempt.val - step.val) delay.val)
    _ _ _ ?_ ⟨hstep, hle, rfl⟩
  rintro ⟨d, s⟩ ⟨hs, hd, heq⟩
  dsimp only at hs hd heq
  unfold delay_for_attempt_loop.body
  dsimp only
  split
  · rename_i hlt
    split
    · step with next_step_delay_spec as ⟨d1, hd1⟩
      step as ⟨s1, hs1⟩
      refine ⟨by scalar_tac, ?_, ?_, by scalar_tac⟩
      · rw [hd1]; exact nextStepSpec_le_cap d.val max_delay_ms.val multiplier.val
      · have hsub : attempt.val - s.val = (attempt.val - s1.val) + 1 := by scalar_tac
        rw [← heq, hsub]
        simp only [iterDelay, hd1]
    · rename_i hdge
      simp only [WP.spec_ok]
      have hdeq : d.val = max_delay_ms.val := by scalar_tac
      rw [← heq, hdeq, iterDelay_fixed max_delay_ms.val multiplier.val _ _ (nextStepSpec_cap _ _)]
  · rename_i hge
    simp only [WP.spec_ok]
    have hzero : attempt.val - s.val = 0 := by scalar_tac
    rw [← heq, hzero]
    rfl

/-- `delay_for_attempt` refines `delaySpec` for every `initial_delay_ms`, `max_delay_ms`,
`multiplier`, and `attempt` (including `U32.max`) without overflow or divergence. -/
theorem delay_for_attempt_spec (initial_delay_ms max_delay_ms : U64) (multiplier attempt : U32) :
    delay_for_attempt initial_delay_ms max_delay_ms multiplier attempt
      ⦃ r => r.val = delaySpec initial_delay_ms.val max_delay_ms.val multiplier.val attempt.val ⦄ := by
  unfold delay_for_attempt
  step with clamp_delay_spec as ⟨delay, hdelay⟩
  have hle : delay.val ≤ max_delay_ms.val := by
    rw [hdelay]; exact Nat.min_le_right _ _
  split
  · rename_i hm
    simp only [WP.spec_ok, delaySpec]
    rw [← hdelay, iterDelay_fixed max_delay_ms.val multiplier.val _ _ (nextStepSpec_le_one _ _ _ (by scalar_tac) hle)]
  · split
    · rename_i hzero
      have hzv : delay.val = 0 := by scalar_tac
      simp only [WP.spec_ok, delaySpec]
      rw [← hdelay, hzv, iterDelay_fixed max_delay_ms.val multiplier.val _ _ (nextStepSpec_zero _ _)]
    · split
      · rename_i hge
        have hdeq : delay.val = max_delay_ms.val := by scalar_tac
        simp only [WP.spec_ok, delaySpec]
        rw [← hdelay, hdeq, iterDelay_fixed max_delay_ms.val multiplier.val _ _ (nextStepSpec_cap _ _)]
      · refine WP.spec_mono (delay_for_attempt_loop_spec max_delay_ms multiplier attempt delay 0#u32 (by scalar_tac) hle) ?_
        intro r hr
        have hzero : attempt.val - (0#u32).val = attempt.val := by scalar_tac
        rw [hr, hzero, hdelay]
        rfl

/-- `delay_for_attempt` is always bounded above by `max_delay_ms`. -/
theorem delay_for_attempt_bounded (initial_delay_ms max_delay_ms : U64) (multiplier attempt : U32) :
    delay_for_attempt initial_delay_ms max_delay_ms multiplier attempt
      ⦃ r => r.val ≤ max_delay_ms.val ⦄ := by
  refine WP.spec_mono (delay_for_attempt_spec initial_delay_ms max_delay_ms multiplier attempt) ?_
  intro r hr
  rw [hr]
  exact delaySpec_le_cap initial_delay_ms.val max_delay_ms.val multiplier.val attempt.val

/-- Lower bound: whenever `initial_delay_ms ≤ max_delay_ms`, every step delay is at least
`initial_delay_ms`. -/
theorem delay_for_attempt_lower_bound (initial_delay_ms max_delay_ms : U64)
    (multiplier attempt : U32) (h : initial_delay_ms.val ≤ max_delay_ms.val) :
    delay_for_attempt initial_delay_ms max_delay_ms multiplier attempt
      ⦃ r => initial_delay_ms.val ≤ r.val ⦄ := by
  refine WP.spec_mono (delay_for_attempt_spec initial_delay_ms max_delay_ms multiplier attempt) ?_
  intro r hr
  rw [hr]
  exact delaySpec_ge_init initial_delay_ms.val max_delay_ms.val multiplier.val attempt.val h

/-- Monotonicity: `delay_for_attempt(..., attempt) ≤ delay_for_attempt(..., attempt + 1)`. -/
theorem delay_for_attempt_monotone (initial_delay_ms max_delay_ms : U64)
    (multiplier attempt next_attempt : U32) (hnext : next_attempt.val = attempt.val + 1) :
    (do
      let d1 ← delay_for_attempt initial_delay_ms max_delay_ms multiplier attempt
      let d2 ← delay_for_attempt initial_delay_ms max_delay_ms multiplier next_attempt
      ok (d1, d2)) ⦃ p => p.1.val ≤ p.2.val ⦄ := by
  step with delay_for_attempt_spec as ⟨d1, hd1⟩
  step with delay_for_attempt_spec as ⟨d2, hd2⟩
  rw [hd1, hd2, hnext]
  exact delaySpec_monotone initial_delay_ms.val max_delay_ms.val multiplier.val attempt.val

/-- Every planned wait respects the single-step cap, optional remaining deadline, and optional
cumulative total wait cap without overflow. -/
theorem plan_step_wait_bounded (policy : BackoffPolicy) (attempt_index : U32)
    (current_delay_ms total_waited_ms : U64) (remaining_ms : Option U64) :
    plan_step_wait policy attempt_index current_delay_ms total_waited_ms remaining_ms
      ⦃ opt =>
        match opt with
        | none => True
        | some wait =>
          wait.val ≤ policy.max_delay_ms.val ∧
            (∀ rem, remaining_ms = some rem → wait.val ≤ rem.val) ∧
            (∀ cap, policy.max_total_wait_ms = some cap → total_waited_ms.val + wait.val ≤ cap.val) ⦄ := by
  unfold plan_step_wait
  split
  · split
    · simp only [WP.spec_ok]
    · step as ⟨limit, _⟩
      split
      · simp only [WP.spec_ok]
      · step with clamp_delay_spec as ⟨clamped, hclamped⟩
        cases policy.max_total_wait_ms with
        | none =>
          step with cap_to_remaining_spec as ⟨w, hw⟩
          refine ⟨?_, ?_, ?_⟩
          · cases remaining_ms with
            | none => rw [hw, hclamped]; exact Nat.min_le_right _ _
            | some rem =>
              rw [hw]
              exact Nat.le_trans (Nat.min_le_left _ _) (by rw [hclamped]; exact Nat.min_le_right _ _)
          · intro rem hrem
            subst hrem
            rw [hw]
            exact Nat.min_le_right _ _
          · intro cap hc; cases hc
        | some max_total =>
          dsimp only
          split
          · simp only [WP.spec_ok]
          · step as ⟨left, hleft⟩
            step with clamp_delay_spec as ⟨budgeted, hbudgeted⟩
            step with cap_to_remaining_spec as ⟨w, hw⟩
            have hw_le_budgeted : w.val ≤ budgeted.val := by
              cases remaining_ms with
              | none => simp [hw]
              | some rem => rw [hw]; exact Nat.min_le_left _ _
            have hbudgeted_le_clamped : budgeted.val ≤ clamped.val := by
              rw [hbudgeted]; exact Nat.min_le_left _ _
            have hclamped_le_max : clamped.val ≤ policy.max_delay_ms.val := by
              rw [hclamped]; exact Nat.min_le_right _ _
            refine ⟨?_, ?_, ?_⟩
            · exact Nat.le_trans hw_le_budgeted (Nat.le_trans hbudgeted_le_clamped hclamped_le_max)
            · intro rem hrem
              subst hrem
              rw [hw]
              exact Nat.min_le_right _ _
            · intro cap hc
              cases hc
              have hw_le_left : w.val ≤ left.val :=
                Nat.le_trans hw_le_budgeted (by rw [hbudgeted]; exact Nat.min_le_right _ _)
              scalar_tac
  · step with clamp_delay_spec as ⟨clamped, hclamped⟩
    cases policy.max_total_wait_ms with
    | none =>
      step with cap_to_remaining_spec as ⟨w, hw⟩
      refine ⟨?_, ?_, ?_⟩
      · cases remaining_ms with
        | none => rw [hw, hclamped]; exact Nat.min_le_right _ _
        | some rem =>
          rw [hw]
          exact Nat.le_trans (Nat.min_le_left _ _) (by rw [hclamped]; exact Nat.min_le_right _ _)
      · intro rem hrem
        subst hrem
        rw [hw]
        exact Nat.min_le_right _ _
      · intro cap hc; cases hc
    | some max_total =>
      dsimp only
      split
      · simp only [WP.spec_ok]
      · step as ⟨left, hleft⟩
        step with clamp_delay_spec as ⟨budgeted, hbudgeted⟩
        step with cap_to_remaining_spec as ⟨w, hw⟩
        have hw_le_budgeted : w.val ≤ budgeted.val := by
          cases remaining_ms with
          | none => simp [hw]
          | some rem => rw [hw]; exact Nat.min_le_left _ _
        have hbudgeted_le_clamped : budgeted.val ≤ clamped.val := by
          rw [hbudgeted]; exact Nat.min_le_left _ _
        have hclamped_le_max : clamped.val ≤ policy.max_delay_ms.val := by
          rw [hclamped]; exact Nat.min_le_right _ _
        refine ⟨?_, ?_, ?_⟩
        · exact Nat.le_trans hw_le_budgeted (Nat.le_trans hbudgeted_le_clamped hclamped_le_max)
        · intro rem hrem
          subst hrem
          rw [hw]
          exact Nat.min_le_right _ _
        · intro cap hc
          cases hc
          have hw_le_left : w.val ≤ left.val :=
            Nat.le_trans hw_le_budgeted (by rw [hbudgeted]; exact Nat.min_le_right _ _)
          scalar_tac

/-- `plan_wait` inherits all upper bounds (single-step cap, remaining deadline, and cumulative wait
cap) for any policy and attempt index. -/
theorem plan_wait_bounded (policy : BackoffPolicy) (attempt_index : U32)
    (total_waited_ms : U64) (remaining_ms : Option U64) :
    plan_wait policy attempt_index total_waited_ms remaining_ms
      ⦃ opt =>
        match opt with
        | none => True
        | some wait =>
          wait.val ≤ policy.max_delay_ms.val ∧
            (∀ rem, remaining_ms = some rem → wait.val ≤ rem.val) ∧
            (∀ cap, policy.max_total_wait_ms = some cap → total_waited_ms.val + wait.val ≤ cap.val) ⦄ := by
  unfold plan_wait
  step with delay_for_attempt_spec as ⟨step_delay, _⟩
  exact plan_step_wait_bounded policy attempt_index step_delay total_waited_ms remaining_ms

/-- When `max_attempts > 0` and the attempt budget is exhausted (`max_attempts ≤ 1` or
`attempt_index ≥ max_attempts - 1`), `plan_step_wait` stops by returning `none`. -/
theorem plan_step_wait_stops_at_attempt_cap (policy : BackoffPolicy) (attempt_index : U32)
    (current_delay_ms total_waited_ms : U64) (remaining_ms : Option U64)
    (hpos : 0 < policy.max_attempts.val)
    (hexhausted : policy.max_attempts.val ≤ 1 ∨ policy.max_attempts.val - 1 ≤ attempt_index.val) :
    plan_step_wait policy attempt_index current_delay_ms total_waited_ms remaining_ms
      ⦃ opt => opt = none ⦄ := by
  unfold plan_step_wait
  have hgt : policy.max_attempts > 0#u32 := by scalar_tac
  simp only [hgt, ↓reduceIte]
  split
  · simp only [WP.spec_ok]
  · rename_i hgt1
    step as ⟨limit, hlimit⟩
    have hge : attempt_index ≥ limit := by
      rcases hexhausted with hle1 | hge1
      · exfalso; scalar_tac
      · scalar_tac
    simp only [hge, ↓reduceIte, WP.spec_ok]

/-- When `max_total_wait_ms = some cap` and `total_waited_ms ≥ cap`, `plan_step_wait` stops by
returning `none`. -/
theorem plan_step_wait_stops_at_total_cap (policy : BackoffPolicy) (attempt_index : U32)
    (current_delay_ms total_waited_ms cap : U64) (remaining_ms : Option U64)
    (hcap : policy.max_total_wait_ms = some cap) (hexhausted : cap.val ≤ total_waited_ms.val) :
    plan_step_wait policy attempt_index current_delay_ms total_waited_ms remaining_ms
      ⦃ opt => opt = none ⦄ := by
  unfold plan_step_wait
  have hge : total_waited_ms ≥ cap := by scalar_tac
  split
  · split
    · simp only [WP.spec_ok]
    · step as ⟨limit, _⟩
      split
      · simp only [WP.spec_ok]
      · step with clamp_delay_spec as ⟨_, _⟩
        rw [hcap]
        simp only [hge, ↓reduceIte, WP.spec_ok]
  · step with clamp_delay_spec as ⟨_, _⟩
    rw [hcap]
    simp only [hge, ↓reduceIte, WP.spec_ok]

end retry_backoff_domain

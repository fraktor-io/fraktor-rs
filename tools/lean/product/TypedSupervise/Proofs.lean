import TypedSupervise.Generated

/-! Proofs of pure typed supervision decisions in
`crates/actor-typed/kernel/src/internal/supervision/supervisor_decision.rs`
(#2196, PR 4 of #2191).

Source of specification (Pekko v2.0.0 `Supervision.scala` and
`crates/actor-typed/kernel/specs/interface/typed_supervision_contract.qnt`):
* `decide_restart_on_start` (the first start, `handleExceptionOnStart`):
  - `Backoff` always prepares restart on start failure.
  - `Restart` with unlimited restarts (`none`) propagates immediately to prevent
    infinite start-failure restart loops (`Supervision.scala:305-311`).
  - `Restart` with `some limit` propagates when `count.saturating_add(1) >= limit`,
    otherwise prepares restart. The first start has no deadline yet, so the
    caller always passes `deadline_has_time_left = true`
    (`Supervision.scala:219-221`, `typed_supervision.qnt` `failOnStart`).
* `decide_restart_on_failure`:
  - When `max_restarts = some limit`, `deadline_has_time_left = true`, and
    `count >= limit`: `Backoff` stops with `FailStopped`, `Restart` propagates.
  - Otherwise signals `PreRestart` and prepares restart.
* `decide_restart_on_chained_start` (a start failure in a synchronous chain of
  `Restart` restarts): unlimited restarts propagate; a finite limit decides as
  `decide_restart_on_failure` with the window kept open.
* `update_restart_count`:
  - `Backoff` or active window increments saturatingly (`count.saturating_add(1)`).
  - `Restart` with expired window resets the count to `1`.
* `capped_exponential_backoff_nanos`:
  - When `min_nanos <= max_nanos`, terminates without overflow and returns a
    delay in `[min_nanos, max_nanos]`.
* `select_backoff_log_level`:
  - Returns `critical` iff `error_count > critical_after`, else `normal`.
* `ChildFailureDecision.decide` (`child_failure_decision.rs`), the decision of
  `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:236-270`) and
  `actor_adapter_supervision_contract.qnt` (`failWith`): see section 7. -/

namespace TypedSupervise.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_kernel
open internal.supervision.supervisor_decision

/-! ### 1. `decide_restart_on_start` -/

theorem decide_restart_on_start_backoff_restarts
    (max_restarts : Option Std.U32) (count : Std.U32) (deadline_has_time_left : Bool) :
    SupervisorDecision.decide_restart_on_start true max_restarts count deadline_has_time_left =
      ok .PrepareRestart := by
  simp [SupervisorDecision.decide_restart_on_start]

theorem decide_restart_on_start_unlimited_propagates
    (count : Std.U32) (deadline_has_time_left : Bool) :
    SupervisorDecision.decide_restart_on_start false none count deadline_has_time_left =
      ok .Propagate := by
  simp [SupervisorDecision.decide_restart_on_start]

theorem decide_restart_on_start_limit_reached_propagates
    (limit count : Std.U32)
    (hReached : core.num.U32.saturating_add count 1#u32 >= limit) :
    SupervisorDecision.decide_restart_on_start false (some limit) count true =
      ok .Propagate := by
  have h : limit.val ≤ (core.num.U32.saturating_add count 1#u32).val := hReached
  simp [SupervisorDecision.decide_restart_on_start, lift, h]

theorem decide_restart_on_start_below_limit_restarts
    (limit count : Std.U32)
    (hBelow : ¬ (core.num.U32.saturating_add count 1#u32 >= limit)) :
    SupervisorDecision.decide_restart_on_start false (some limit) count true =
      ok .PrepareRestart := by
  have h : ¬ (limit.val ≤ (core.num.U32.saturating_add count 1#u32).val) := hBelow
  simp [SupervisorDecision.decide_restart_on_start, lift, h]

/-! The two theorems above hold for any `count`, as properties of the extracted
function. `failOnStart` in `typed_supervision.qnt` decides the first start,
whose `restartCount` is 0; the two below translate it. -/

theorem decide_restart_on_start_first_start_limit_reached_propagates
    (limit : Std.U32) (hReached : core.num.U32.saturating_add 0#u32 1#u32 >= limit) :
    SupervisorDecision.decide_restart_on_start false (some limit) 0#u32 true = ok .Propagate :=
  decide_restart_on_start_limit_reached_propagates limit 0#u32 hReached

theorem decide_restart_on_start_first_start_below_limit_restarts
    (limit : Std.U32) (hBelow : ¬ (core.num.U32.saturating_add 0#u32 1#u32 >= limit)) :
    SupervisorDecision.decide_restart_on_start false (some limit) 0#u32 true = ok .PrepareRestart :=
  decide_restart_on_start_below_limit_restarts limit 0#u32 hBelow

/-! ### 2. `decide_restart_on_failure` -/

theorem decide_restart_on_failure_unlimited_restarts
    (is_backoff : Bool) (count : Std.U32) (deadline_has_time_left : Bool) :
    SupervisorDecision.decide_restart_on_failure is_backoff none count deadline_has_time_left =
      ok .SignalPreRestartAndPrepare := by
  simp [SupervisorDecision.decide_restart_on_failure]

theorem decide_restart_on_failure_zero_limit_restart_propagates
    (count : Std.U32) (deadline_has_time_left : Bool) :
    SupervisorDecision.decide_restart_on_failure false (some 0#u32) count deadline_has_time_left =
      ok .Propagate := by
  simp [SupervisorDecision.decide_restart_on_failure]
  rfl

theorem decide_restart_on_failure_zero_limit_backoff_fails_stopped
    (count : Std.U32) (deadline_has_time_left : Bool) :
    SupervisorDecision.decide_restart_on_failure true (some 0#u32) count deadline_has_time_left =
      ok .FailStopped := by
  simp [SupervisorDecision.decide_restart_on_failure]
  rfl

theorem decide_restart_on_failure_expired_window_restarts
    (is_backoff : Bool) (limit count : Std.U32) (hPos : limit ≠ 0#u32) :
    SupervisorDecision.decide_restart_on_failure is_backoff (some limit) count false =
      ok .SignalPreRestartAndPrepare := by
  simp [SupervisorDecision.decide_restart_on_failure]
  split
  · contradiction
  · rfl

theorem decide_restart_on_failure_restart_limit_reached_propagates
    (limit count : Std.U32) (hReached : count >= limit) :
    SupervisorDecision.decide_restart_on_failure false (some limit) count true =
      ok .Propagate := by
  simp [SupervisorDecision.decide_restart_on_failure, hReached]
  split <;> rfl

theorem decide_restart_on_failure_backoff_limit_reached_fails_stopped
    (limit count : Std.U32) (hReached : count >= limit) :
    SupervisorDecision.decide_restart_on_failure true (some limit) count true =
      ok .FailStopped := by
  simp [SupervisorDecision.decide_restart_on_failure, hReached]
  split <;> rfl

theorem decide_restart_on_failure_below_limit_restarts
    (is_backoff : Bool) (limit count : Std.U32) (hPos : limit ≠ 0#u32)
    (hBelow : ¬ (count >= limit)) :
    SupervisorDecision.decide_restart_on_failure is_backoff (some limit) count true =
      ok .SignalPreRestartAndPrepare := by
  simp [SupervisorDecision.decide_restart_on_failure, hBelow]
  split
  · contradiction
  · rfl

/-! ### 2b. `decide_restart_on_chained_start`

A start failure inside a synchronous chain of `Restart` restarts
(`typed_supervision.qnt` `failOnMessageWithFailingRestart`, its `chainStops`):
unlimited restarts propagate as on the first start (`Supervision.scala:305-306`,
`unlimitedChainPropagates`), and a finite limit decides as
`decide_restart_on_failure` with the window kept open. -/

theorem decide_restart_on_chained_start_unlimited_propagates (count : Std.U32) :
    SupervisorDecision.decide_restart_on_chained_start none count = ok .Propagate := by
  simp [SupervisorDecision.decide_restart_on_chained_start]

theorem decide_restart_on_chained_start_some_eq (limit count : Std.U32) :
    SupervisorDecision.decide_restart_on_chained_start (some limit) count =
      SupervisorDecision.decide_restart_on_failure false (some limit) count true := by
  simp [SupervisorDecision.decide_restart_on_chained_start]

theorem decide_restart_on_chained_start_limit_reached_propagates
    (limit count : Std.U32) (hReached : count >= limit) :
    SupervisorDecision.decide_restart_on_chained_start (some limit) count = ok .Propagate := by
  rw [decide_restart_on_chained_start_some_eq]
  exact decide_restart_on_failure_restart_limit_reached_propagates limit count hReached

theorem decide_restart_on_chained_start_below_limit_restarts
    (limit count : Std.U32) (hPos : limit ≠ 0#u32) (hBelow : ¬ (count >= limit)) :
    SupervisorDecision.decide_restart_on_chained_start (some limit) count =
      ok .SignalPreRestartAndPrepare := by
  rw [decide_restart_on_chained_start_some_eq]
  exact decide_restart_on_failure_below_limit_restarts false limit count hPos hBelow

/-! ### 3. `update_restart_count` -/

theorem update_restart_count_backoff_increments
    (count : Std.U32) (deadline_has_time_left : Bool) :
    SupervisorDecision.update_restart_count true count deadline_has_time_left =
      ok (core.num.U32.saturating_add count 1#u32) := by
  simp [SupervisorDecision.update_restart_count]

theorem update_restart_count_active_window_increments
    (count : Std.U32) :
    SupervisorDecision.update_restart_count false count true =
      ok (core.num.U32.saturating_add count 1#u32) := by
  simp [SupervisorDecision.update_restart_count]

theorem update_restart_count_expired_window_resets
    (count : Std.U32) :
    SupervisorDecision.update_restart_count false count false = ok 1#u32 := by
  simp [SupervisorDecision.update_restart_count]

/-! ### 4. `capped_exponential_backoff_nanos` -/

theorem capped_exponential_backoff_nanos_degenerate
    (restart_count : Std.U32) (min_nanos max_nanos : Std.U64)
    (hGe : min_nanos >= max_nanos) :
    SupervisorDecision.capped_exponential_backoff_nanos restart_count min_nanos max_nanos =
      ok min_nanos := by
  simp [SupervisorDecision.capped_exponential_backoff_nanos, hGe]

private theorem saturating_add_self_ge (x : Std.U64) :
    x.val ≤ (core.num.U64.saturating_add x x).val := by
  have hx : x.val ≤ UScalar.max .U64 := by scalar_tac
  have hMaxLt : UScalar.max .U64 < 2 ^ 64 := by scalar_tac
  have hMinLt : min (UScalar.max .U64) (x.val + x.val) < 2 ^ 64 :=
    Nat.lt_of_le_of_lt (Nat.min_le_left _ _) hMaxLt
  change x.val ≤ (BitVec.ofNat 64 (min (UScalar.max .U64) (x.val + x.val))).toNat
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt hMinLt]
  exact Nat.le_min.mpr ⟨hx, Nat.le_add_right x.val x.val⟩

private theorem backoff_loop_bounded
    (max_nanos min_nanos : Std.U64) (steps : Std.U32)
    (hSteps : steps.val ≤ 63) :
    ∀ (rem : Nat) (delay : Std.U64) (i : Std.U32),
      rem = steps.val - i.val →
      min_nanos.val ≤ delay.val →
      delay.val ≤ max_nanos.val →
      ∃ out,
        SupervisorDecision.capped_exponential_backoff_nanos_loop max_nanos delay steps i = ok out ∧
        min_nanos.val ≤ out.val ∧
        out.val ≤ max_nanos.val := by
  intro rem
  induction rem with
  | zero =>
    intro delay i hRem hMin hMax
    have hNotLt : ¬ (i < steps) := by
      intro hLt
      have h1 : i.val < steps.val := hLt
      have h2 : steps.val - i.val ≠ 0 := Nat.sub_ne_zero_of_lt h1
      exact h2 hRem.symm
    refine ⟨delay, ?_, hMin, hMax⟩
    unfold SupervisorDecision.capped_exponential_backoff_nanos_loop
    rw [loop]
    simp [SupervisorDecision.capped_exponential_backoff_nanos_loop.body, hNotLt]
  | succ rem' ih =>
    intro delay i hRem hMin hMax
    have hLtNat : i.val < steps.val := by
      have hPos : 0 < steps.val - i.val := by
        rw [← hRem]
        exact Nat.zero_lt_succ rem'
      exact Nat.lt_of_sub_pos hPos
    have hLt : i < steps := hLtNat
    have hBoundI : i.val + 1 < 2 ^ UScalarTy.U32.numBits := by
      have h1 : i.val + 1 ≤ steps.val := Nat.succ_le_of_lt hLtNat
      have h2 : steps.val ≤ 63 := hSteps
      have h3 : 63 < 2 ^ UScalarTy.U32.numBits := by decide
      exact Nat.lt_of_le_of_lt (Nat.le_trans h1 h2) h3
    by_cases hCap : (core.num.U64.saturating_add delay delay) >= max_nanos
    · refine ⟨max_nanos, ?_, Nat.le_trans hMin hMax, Nat.le_refl _⟩
      unfold SupervisorDecision.capped_exponential_backoff_nanos_loop
      rw [loop]
      have hCapVal : max_nanos.val ≤ (core.num.U64.saturating_add delay delay).val := hCap
      simp [SupervisorDecision.capped_exponential_backoff_nanos_loop.body, hLt, hCapVal, lift]
    · have hDoubledLt : (core.num.U64.saturating_add delay delay).val < max_nanos.val :=
        Nat.lt_of_not_ge hCap
      have hNotCapVal : ¬ (max_nanos.val ≤ (core.num.U64.saturating_add delay delay).val) :=
        Nat.not_le.mpr hDoubledLt
      have hDoubledMin : min_nanos.val ≤ (core.num.U64.saturating_add delay delay).val :=
        Nat.le_trans hMin (saturating_add_self_ge delay)
      have hAdd : ∃ i1 : Std.U32, i + 1#u32 = ok i1 ∧ i1.val = i.val + 1 := by
        refine ⟨UScalar.ofNatCore (i.val + 1) hBoundI, ?_, by simp⟩
        have hLtNum : i.val + 1 < 4294967296 := hBoundI
        simp [HAdd.hAdd, UScalar.add, UScalar.tryMk, UScalar.tryMkOpt, hLtNum]
      rcases hAdd with ⟨i1, hI1Eq, hI1Val⟩
      have hNextRem : rem' = steps.val - i1.val := by
        rw [hI1Val, Nat.sub_add_eq, ← hRem, Nat.add_sub_cancel]
      rcases ih (core.num.U64.saturating_add delay delay) i1 hNextRem hDoubledMin
          (Nat.le_of_lt hDoubledLt) with ⟨out, hLoop, hOutMin, hOutMax⟩
      refine ⟨out, ?_, hOutMin, hOutMax⟩
      unfold SupervisorDecision.capped_exponential_backoff_nanos_loop
      rw [loop]
      dsimp only
      rw [SupervisorDecision.capped_exponential_backoff_nanos_loop.body]
      simp only [hLt, ↓reduceIte, lift, hCap, hI1Eq, bind_ok]
      exact hLoop

theorem capped_exponential_backoff_nanos_in_bounds
    (restart_count : Std.U32) (min_nanos max_nanos : Std.U64)
    (hLe : min_nanos.val ≤ max_nanos.val) :
    ∃ out,
      SupervisorDecision.capped_exponential_backoff_nanos restart_count min_nanos max_nanos = ok out ∧
      min_nanos.val ≤ out.val ∧
      out.val ≤ max_nanos.val := by
  unfold SupervisorDecision.capped_exponential_backoff_nanos
  by_cases hGe : min_nanos >= max_nanos
  · refine ⟨min_nanos, ?_, Nat.le_refl _, hLe⟩
    simp [hGe]
  · by_cases hGt : restart_count > 63#u32
    · rcases backoff_loop_bounded max_nanos min_nanos 63#u32 (Nat.le_refl 63)
        (63 - 0) min_nanos 0#u32 rfl (Nat.le_refl _) hLe with ⟨out, hLoop, hOutMin, hOutMax⟩
      refine ⟨out, ?_, hOutMin, hOutMax⟩
      simp [hGe, hGt, hLoop]
    · have hSteps : restart_count.val ≤ 63 := Nat.le_of_not_gt hGt
      rcases backoff_loop_bounded max_nanos min_nanos restart_count hSteps
        (restart_count.val - 0) min_nanos 0#u32 rfl (Nat.le_refl _) hLe with ⟨out, hLoop, hOutMin, hOutMax⟩
      refine ⟨out, ?_, hOutMin, hOutMax⟩
      simp [hGe, hGt, hLoop]

/-! ### 5. `select_backoff_log_level` -/

theorem select_backoff_log_level_critical
    (error_count critical_after : Std.U32) (normal critical : Std.U8)
    (hGt : error_count > critical_after) :
    SupervisorDecision.select_backoff_log_level error_count critical_after normal critical =
      ok critical := by
  simp [SupervisorDecision.select_backoff_log_level, hGt]

theorem select_backoff_log_level_normal
    (error_count critical_after : Std.U32) (normal critical : Std.U8)
    (hLe : ¬ (error_count > critical_after)) :
    SupervisorDecision.select_backoff_log_level error_count critical_after normal critical =
      ok normal := by
  simp [SupervisorDecision.select_backoff_log_level, hLe]

/-! ### 6. Negative-control refutation (proves unlimited-start-restart mutant violates spec) -/

theorem unlimited_start_restart_cannot_prepare_restart :
    SupervisorDecision.decide_restart_on_start false none 0#u32 true ≠ ok .PrepareRestart := by
  simp [SupervisorDecision.decide_restart_on_start]

/-! ### 7. `ChildFailureDecision.decide` -/

/-- What a failed child threw, as Pekko tells the causes apart. -/
inductive Cause where
  /-- `TypedActorFailedException` (`ActorAdapter.scala:49`). -/
  | typedActorFailed
  /-- `ActorInitializationException`, also as `PostRestartException`. -/
  | initialization
  | killed
  | deathPact
  /-- Any other `Exception`. -/
  | exception
  /-- A `Throwable` that is not an `Exception`, such as `AssertionError`. -/
  | error
  deriving DecidableEq

inductive Directive where
  | stop
  | restart
  deriving DecidableEq

/-- `SupervisorStrategy.defaultDecider` (`FaultHandling.scala:218-223`), a
partial function: `none` where no case matches. `TypedActorFailedException` is a
`RuntimeException`. -/
def defaultDecider : Cause → Option Directive
  | .initialization | .killed | .deathPact => some .stop
  | .typedActorFailed | .exception => some .restart
  | .error => none

/-- `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:239-266`) with
`classicSupervisorDecider` (`:55-58`), whose `applyOrElse` answers `Restart`
where `defaultDecider` has no case. -/
def supervisorStrategy (cause : Cause) (typedChild : Bool) : Directive :=
  if cause = .typedActorFailed then .stop
  else if typedChild then .stop
  else (defaultDecider cause).getD .restart

def toDecision : Directive → internal.supervision.child_failure_decision.ChildFailureDecision
  | .stop => .Stop
  | .restart => .Restart

/-- The adapter decides as Pekko does, for every cause and both kinds of child. -/
theorem child_failure_decide_eq_pekko (cause : Cause) (typedChild : Bool) :
    internal.supervision.child_failure_decision.ChildFailureDecision.decide
        (decide (cause = .typedActorFailed)) typedChild
        (decide (defaultDecider cause = some .stop)) =
      ok (toDecision (supervisorStrategy cause typedChild)) := by
  cases cause <;> cases typedChild <;> rfl

/-- The adapter also counts a failure to start as supervised when it wraps a
`TypedActorFailedException`. Pekko sees an `ActorInitializationException` there
and stops both kinds of child (`ActorAdapter.scala:262-265`,
`FaultHandling.scala:219`). -/
theorem child_failure_wrapped_start_failure_eq_pekko (typedChild : Bool) :
    internal.supervision.child_failure_decision.ChildFailureDecision.decide true typedChild
        (decide (defaultDecider .initialization = some .stop)) =
      ok (toDecision (supervisorStrategy .initialization typedChild)) := by
  cases typedChild <;> rfl

/-- A classic child that fails with no `Exception` restarts. -/
theorem child_failure_error_restarts_classic_child :
    supervisorStrategy .error false = .restart := by
  rfl

end TypedSupervise.Proofs

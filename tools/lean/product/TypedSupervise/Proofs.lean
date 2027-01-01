import TypedSupervise.Generated

/-! Proofs of pure typed supervision decisions in
`crates/actor-typed/domain/src/supervision/supervisor_decision.rs`
(#2196, #2191, #3844).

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
* `select_backoff_log_level`:
  - Returns `critical` iff `error_count > critical_after`, else `normal`.
  (Base exponential backoff delay calculation lives in Classic
  `fraktor_actor_domain::pattern::capped_exponential_backoff_nanos` and is proved
  in `tools/lean/product/CappedExponentialBackoff/Proofs.lean`.)
* `ChildFailureDecision.decide` (`child_failure_decision.rs`), the decision of
  `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:236-270`) and
  `actor_adapter_supervision_contract.qnt` (`failWith`): see section 7.
* `ChildFailureDecision.should_parent_log`, the log that `supervisorStrategy`
  writes before it decides (`ActorAdapter.scala:240-261`): see section 7.
* `apply_restart_admission`, what is left of a decision when an effector refuses
  the restart: see section 9.

Section 8 states the restart decisions as `Supervision.scala` writes them, over
unbounded numbers. -/

namespace TypedSupervise.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain
open supervision.supervisor_decision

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

theorem decide_restart_on_start_expired_window_restarts (limit count : Std.U32) :
    SupervisorDecision.decide_restart_on_start false (some limit) count false =
      ok .PrepareRestart := by
  simp [SupervisorDecision.decide_restart_on_start]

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

/-! ### 4. `select_backoff_log_level` -/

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

def toDecision : Directive → supervision.child_failure_decision.ChildFailureDecision
  | .stop => .Stop
  | .restart => .Restart

/-- The adapter decides as Pekko does, for every cause and both kinds of child. -/
theorem child_failure_decide_eq_pekko (cause : Cause) (typedChild : Bool) :
    supervision.child_failure_decision.ChildFailureDecision.decide
        (decide (cause = .typedActorFailed)) typedChild
        (decide (defaultDecider cause = some .stop)) =
      ok (toDecision (supervisorStrategy cause typedChild)) := by
  cases cause <;> cases typedChild <;> rfl

/-- The adapter also counts a failure to start as supervised when it wraps a
`TypedActorFailedException`. Pekko sees an `ActorInitializationException` there
and stops both kinds of child (`ActorAdapter.scala:262-265`,
`FaultHandling.scala:219`). -/
theorem child_failure_wrapped_start_failure_eq_pekko (typedChild : Bool) :
    supervision.child_failure_decision.ChildFailureDecision.decide true typedChild
        (decide (defaultDecider .initialization = some .stop)) =
      ok (toDecision (supervisorStrategy .initialization typedChild)) := by
  cases typedChild <;> rfl

/-- A classic child that fails with no `Exception` restarts. -/
theorem child_failure_error_restarts_classic_child :
    supervisorStrategy .error false = .restart := by
  rfl

/-- Whether `ActorAdapter.supervisorStrategy` reaches `ctx.log.error`
(`ActorAdapter.scala:261`). The case of `TypedActorFailedException` ends before
it (`:240-243`), and the other case always gets there (`:244-261`). -/
def parentLogs : Cause → Bool
  | .typedActorFailed => false
  | .initialization | .killed | .deathPact | .exception | .error => true

/-- The adapter logs exactly the causes that Pekko logs. -/
theorem should_parent_log_eq_pekko (cause : Cause) :
    supervision.child_failure_decision.ChildFailureDecision.should_parent_log
        (decide (cause = .typedActorFailed)) =
      ok (parentLogs cause) := by
  cases cause <;> rfl

/-- A failure that the parent leaves out of the log stops the child, whatever
the child is (`ActorAdapter.scala:241-243`): no child restarts in silence. -/
theorem unlogged_child_failure_stops (supervised typedChild deciderStops : Bool)
    (hSilent : supervision.child_failure_decision.ChildFailureDecision.should_parent_log
      supervised = ok false) :
    supervision.child_failure_decision.ChildFailureDecision.decide
      supervised typedChild deciderStops = ok .Stop := by
  cases supervised
  · simp [supervision.child_failure_decision.ChildFailureDecision.should_parent_log] at hSilent
  · rfl

/-! ### 8. The restart decisions of `Supervision.scala` -/

/-- What `RestartSupervisor` does with a failure. -/
inductive Reaction where
  /-- `throw t` (`:308`, `:341`). -/
  | rethrow
  /-- `BehaviorImpl.failed(t)` (`:344`). -/
  | failed
  /-- `prepareRestart` (`:310`, `:313`). -/
  | restart
  /-- `signalRestart`, then `prepareRestart` (`:348-353`). -/
  | signalAndRestart

def toSupervisorDecision : Reaction → SupervisorDecision
  | .rethrow => .Propagate
  | .failed => .FailStopped
  | .restart => .PrepareRestart
  | .signalAndRestart => .SignalPreRestartAndPrepare

/-- `maxRestarts`, where `-1` stands for no limit (`SupervisorStrategy.scala:45`, `:151`). -/
def maxRestarts : Option Std.U32 → Int
  | none => -1
  | some limit => limit.val

/-- `handleExceptionOnStart` (`Supervision.scala:303-314`). -/
def handleExceptionOnStart (isBackoff : Bool) (max : Int) (restartCount : Nat) (timeLeft : Bool) :
    Reaction :=
  if isBackoff then .restart
  else if max = -1 ∨ ((restartCount : Int) + 1 ≥ max ∧ timeLeft) then .rethrow
  else .restart

/-- `handleException` (`Supervision.scala:339-354`). -/
def handleException (isBackoff : Bool) (max : Int) (restartCount : Nat) (timeLeft : Bool) :
    Reaction :=
  if max ≠ -1 ∧ (restartCount : Int) ≥ max ∧ timeLeft then
    if isBackoff then .failed else .rethrow
  else .signalAndRestart

private theorem saturating_add_one_val (count : Std.U32) :
    (core.num.U32.saturating_add count 1#u32).val = min (count.val + 1) U32.max := by
  change (BitVec.ofNat 32 (min (UScalar.max .U32) (count.val + 1))).toNat = _
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by scalar_tac)]
  scalar_tac

/-- The first start fails as in Pekko, for every limit and every count: the
saturating count meets a `u32` limit exactly when the unbounded one does. -/
theorem decide_restart_on_start_eq_pekko
    (isBackoff : Bool) (limit : Option Std.U32) (count : Std.U32) (timeLeft : Bool) :
    SupervisorDecision.decide_restart_on_start isBackoff limit count timeLeft =
      ok (toSupervisorDecision
        (handleExceptionOnStart isBackoff (maxRestarts limit) count.val timeLeft)) := by
  cases isBackoff with
  | true =>
    simp [SupervisorDecision.decide_restart_on_start, handleExceptionOnStart, toSupervisorDecision]
  | false =>
    cases limit with
    | none =>
      simp [SupervisorDecision.decide_restart_on_start, handleExceptionOnStart, maxRestarts,
        toSupervisorDecision]
    | some limit =>
      cases timeLeft with
      | false =>
        have h : ¬ ((limit.val : Int) = -1) := by scalar_tac
        simp [SupervisorDecision.decide_restart_on_start, handleExceptionOnStart, maxRestarts,
          toSupervisorDecision, h]
      | true =>
        have hSat := saturating_add_one_val count
        have hNeg : ¬ ((limit.val : Int) = -1) := by scalar_tac
        by_cases hReached : limit.val ≤ count.val + 1
        · have hInt : (limit.val : Int) ≤ (count.val : Int) + 1 := by scalar_tac
          rw [decide_restart_on_start_limit_reached_propagates limit count (by scalar_tac)]
          simp [handleExceptionOnStart, maxRestarts, toSupervisorDecision, hInt]
        · have hInt : ¬ ((limit.val : Int) ≤ (count.val : Int) + 1) := by scalar_tac
          rw [decide_restart_on_start_below_limit_restarts limit count (by scalar_tac)]
          simp [handleExceptionOnStart, maxRestarts, toSupervisorDecision, hInt, hNeg]

/-- A message or a signal fails as in Pekko, for every limit and every count.

A limit of `0` needs no window in Rust. Pekko never sees one that has expired:
`deadline` stays unset until the first restart is prepared (`:217-222`,
`:434-445`), and `zero_limit_prepares_no_restart` shows that `Restart` prepares
none. `Backoff` sets no deadline at all (`:442-443`). -/
theorem decide_restart_on_failure_eq_pekko
    (isBackoff : Bool) (limit : Option Std.U32) (count : Std.U32) (timeLeft : Bool) :
    SupervisorDecision.decide_restart_on_failure isBackoff limit count timeLeft =
      ok (toSupervisorDecision
        (handleException isBackoff (maxRestarts limit) count.val
          (timeLeft || decide (maxRestarts limit = 0)))) := by
  cases limit with
  | none =>
    rw [decide_restart_on_failure_unlimited_restarts]
    simp [handleException, maxRestarts, toSupervisorDecision]
  | some limit =>
    have hNeg : ¬ ((limit.val : Int) = -1) := by scalar_tac
    by_cases hZero : limit = 0#u32
    · subst hZero
      cases isBackoff
      · rw [decide_restart_on_failure_zero_limit_restart_propagates]
        simp [handleException, maxRestarts, toSupervisorDecision]
      · rw [decide_restart_on_failure_zero_limit_backoff_fails_stopped]
        simp [handleException, maxRestarts, toSupervisorDecision]
    · have hVal : ¬ (limit.val = 0) := fun h => hZero (UScalar.eq_of_val_eq (by simpa using h))
      cases timeLeft with
      | false =>
        rw [decide_restart_on_failure_expired_window_restarts isBackoff limit count hZero]
        simp [handleException, maxRestarts, toSupervisorDecision, hVal]
      | true =>
        by_cases hReached : limit.val ≤ count.val
        · cases isBackoff
          · rw [decide_restart_on_failure_restart_limit_reached_propagates limit count
              (by scalar_tac)]
            simp [handleException, maxRestarts, toSupervisorDecision, hReached, hNeg]
          · rw [decide_restart_on_failure_backoff_limit_reached_fails_stopped limit count
              (by scalar_tac)]
            simp [handleException, maxRestarts, toSupervisorDecision, hReached, hNeg]
        · rw [decide_restart_on_failure_below_limit_restarts isBackoff limit count hZero
            (by scalar_tac)]
          simp [handleException, maxRestarts, toSupervisorDecision, hReached]

/-- `Restart` with a limit of `0` never prepares a restart while no deadline is
set, so none is ever set. -/
theorem zero_limit_prepares_no_restart (restartCount : Nat) :
    handleExceptionOnStart false 0 restartCount true = .rethrow ∧
      handleException false 0 restartCount true = .rethrow := by
  constructor
  · have h : (restartCount : Int) + 1 ≥ 0 := by scalar_tac
    simp [handleExceptionOnStart, h]
  · simp [handleException]

/-- `restartCount` after `updateRestartCount` (`Supervision.scala:434-445`). -/
def updatedRestartCount (isBackoff : Bool) (restartCount : Nat) (timeLeft : Bool) : Nat :=
  if isBackoff then restartCount + 1
  else if timeLeft then restartCount + 1
  else 1

/-- The count goes on as in Pekko and stops at `u32::MAX`, where a JVM `Int`
would have become negative long before. -/
theorem update_restart_count_eq_pekko
    (isBackoff : Bool) (count : Std.U32) (timeLeft : Bool) :
    ∃ r, SupervisorDecision.update_restart_count isBackoff count timeLeft = ok r ∧
      r.val = min (updatedRestartCount isBackoff count.val timeLeft) U32.max := by
  have hSat := saturating_add_one_val count
  cases isBackoff
  · cases timeLeft
    · exact ⟨_, update_restart_count_expired_window_resets count, by
        simp [updatedRestartCount]; scalar_tac⟩
    · exact ⟨_, update_restart_count_active_window_increments count, by
        simpa [updatedRestartCount] using hSat⟩
  · exact ⟨_, update_restart_count_backoff_increments count timeLeft, by
      simpa [updatedRestartCount] using hSat⟩

/-! ### 9. `apply_restart_admission` -/

/-- What `RestartSupervisor` does with a failure when its restart is refused:
`prepareRestart` (`Supervision.scala:310`, `:313`, `:353`) and the `signalRestart`
before it (`:348`) do not run, and the failure leaves as by `throw t` (`:308`,
`:341`). The two reactions without a restart have nothing to refuse. -/
def refuse : Reaction → Reaction
  | .restart | .signalAndRestart => .rethrow
  | .rethrow => .rethrow
  | .failed => .failed

/-- Every decision stands for a reaction, so a theorem over all reactions covers
all decisions. -/
theorem every_decision_is_a_reaction (decision : SupervisorDecision) :
    ∃ reaction, toSupervisorDecision reaction = decision := by
  cases decision
  · exact ⟨.rethrow, rfl⟩
  · exact ⟨.failed, rfl⟩
  · exact ⟨.restart, rfl⟩
  · exact ⟨.signalAndRestart, rfl⟩

/-- An admitted reaction stays as `Supervision.scala` has it, and a refused one
becomes `refuse` of it, for every reaction and both answers. -/
theorem apply_restart_admission_eq_refusal (reaction : Reaction) (admitted : Bool) :
    SupervisorDecision.apply_restart_admission (toSupervisorDecision reaction) admitted =
      ok (toSupervisorDecision (if admitted then reaction else refuse reaction)) := by
  cases reaction <;> cases admitted <;> rfl

/-- No decision restarts after a refusal. -/
theorem refused_admission_never_restarts (decision : SupervisorDecision) :
    SupervisorDecision.apply_restart_admission decision false ≠ ok .PrepareRestart ∧
      SupervisorDecision.apply_restart_admission decision false ≠
        ok .SignalPreRestartAndPrepare := by
  cases decision <;> simp [SupervisorDecision.apply_restart_admission]

/-- A refusal changes the two restarts and nothing else. `RestartSupervisor` asks
the effector, which records that it refused, in exactly these cases. -/
theorem refusal_changes_exactly_the_restarts (decision : SupervisorDecision) :
    SupervisorDecision.apply_restart_admission decision false ≠ ok decision ↔
      decision = .PrepareRestart ∨ decision = .SignalPreRestartAndPrepare := by
  cases decision <;> simp [SupervisorDecision.apply_restart_admission]

end TypedSupervise.Proofs

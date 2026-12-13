import HeavyQueueGuard
/-
Proofs about `TerminationSettleDecision::decide`
(`crates/fraktor-actor-kernel-domain/src/executor/termination_settle_decision.rs`, #1224, #2179),
against the Spec translated from `crates/fraktor-actor/specs/parallel_executor_lifecycle.qnt`:

| `parallel_executor_lifecycle.qnt` | theorem |
|---|---|
| `decideTerminationSettle` | `decide_refines` |
| `noFinishWhileActive` (pure core) | `idle_while_active_or_callbacks` |
| `atMostOneTerminator` (pure core) | `no_double_terminator` |
| fatal priority over normal end | `fatal_priority_over_normal` |
| `beginAdvanceEnd` / `finishSystem` | `rust_idle_when_active_or_callbacks` |
| `quietIsIdle` | `quiet_is_idle`, `rust_quiet_is_idle` |
-/
import RestartHistory.Funs
import TerminationSettle.Spec

namespace TerminationSettle.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustInput := executor.termination_settle_input.TerminationSettleInput
abbrev RustDecision := executor.termination_settle_decision.TerminationSettleDecision

/-- Abstraction map from Aeneas-extracted `TerminationSettleDecision` to `Spec.Action`. -/
def absDecision : RustDecision → TerminationSettle.Spec.Action
  | .Idle => .idle
  | .DriveFatalShutdown => .driveFatalShutdown
  | .FinishSystem => .finishSystem
  | .AdvanceEnd => .advanceEnd

/- Informal: `TerminationSettleDecision::decide` checks `input.active_runs > 0#usize` (which
agrees with `input.active_runs.val > 0`) and then branches on the seven Booleans in the exact
same order as `Spec.decideTerminationSettle`. Splitting on whether `active_runs > 0#usize`
and on the seven Booleans closes the refinement directly. -/
theorem decide_refines (input : RustInput) :
    ∃ d,
      executor.termination_settle_decision.TerminationSettleDecision.decide input = ok d ∧
      absDecision d =
        TerminationSettle.Spec.decideTerminationSettle
          input.active_runs.val
          input.driving_callbacks
          input.is_terminating
          input.fatal_shutdown_requested
          input.finish_ready
          input.end_requested
          input.reserved
          input.manual_empty := by
  unfold executor.termination_settle_decision.TerminationSettleDecision.decide
  unfold TerminationSettle.Spec.decideTerminationSettle
  by_cases hActive : input.active_runs > 0#usize
  · have hVal : input.active_runs.val > 0 := by scalar_tac
    simp [hActive, hVal, absDecision]
  · have hVal : ¬ (input.active_runs.val > 0) := by scalar_tac
    cases hCb : input.driving_callbacks <;>
      cases hFatal : input.fatal_shutdown_requested <;>
      cases hTerm : input.is_terminating <;>
      cases hReady : input.finish_ready <;>
      cases hReq : input.end_requested <;>
      cases hRes : input.reserved <;>
      cases hEmpty : input.manual_empty <;>
      simp [*, absDecision]

/- Informal: when `activeRuns > 0` or `drivingCallbacks = true`, the first guard of
`decideTerminationSettle` triggers and returns `.idle`. -/
theorem idle_while_active_or_callbacks
    (activeRuns : Nat)
    (drivingCallbacks isTerminating fatalShutdownRequested
     finishReady endRequested reserved manualEmpty : Bool) :
    TerminationSettle.Spec.IdleWhileActiveOrCallbacks activeRuns drivingCallbacks
      (TerminationSettle.Spec.decideTerminationSettle
        activeRuns drivingCallbacks isTerminating fatalShutdownRequested
        finishReady endRequested reserved manualEmpty) := by
  intro h
  unfold TerminationSettle.Spec.decideTerminationSettle
  rcases h with hPos | hCb
  · simp [hPos]
  · simp [hCb]

/- Informal: when `isTerminating = true`, every reachable branch of `decideTerminationSettle`
returns either `.idle` or `.finishSystem`, never `.driveFatalShutdown` or `.advanceEnd`. -/
theorem no_double_terminator
    (activeRuns : Nat)
    (drivingCallbacks isTerminating fatalShutdownRequested
     finishReady endRequested reserved manualEmpty : Bool) :
    TerminationSettle.Spec.NoDoubleTerminator isTerminating
      (TerminationSettle.Spec.decideTerminationSettle
        activeRuns drivingCallbacks isTerminating fatalShutdownRequested
        finishReady endRequested reserved manualEmpty) := by
  intro hTerm
  subst hTerm
  unfold TerminationSettle.Spec.decideTerminationSettle
  by_cases hPos : activeRuns > 0
  · simp [hPos]
  · cases drivingCallbacks <;> cases fatalShutdownRequested <;>
      cases finishReady <;> cases endRequested <;> cases reserved <;> cases manualEmpty <;>
      simp [hPos]

/- Informal: when `activeRuns = 0`, `drivingCallbacks = false`, `isTerminating = false`,
and `fatalShutdownRequested = true`, the fatal branch runs before `finishReady`, `endRequested`,
or `reserved`, yielding `.driveFatalShutdown`. -/
theorem fatal_priority_over_normal
    (activeRuns : Nat)
    (drivingCallbacks isTerminating fatalShutdownRequested
     finishReady endRequested reserved manualEmpty : Bool) :
    TerminationSettle.Spec.FatalPriorityOverNormal
      activeRuns drivingCallbacks isTerminating fatalShutdownRequested
      (TerminationSettle.Spec.decideTerminationSettle
        activeRuns drivingCallbacks isTerminating fatalShutdownRequested
        finishReady endRequested reserved manualEmpty) := by
  intro hZero hCb hTerm hFatal
  subst hZero; subst hCb; subst hTerm; subst hFatal
  rfl

/- Informal: direct Rust-level corollary of `decide_refines` and `idle_while_active_or_callbacks`:
any input with `active_runs.val > 0` or `driving_callbacks = true` evaluates to `ok .Idle`. -/
theorem rust_idle_when_active_or_callbacks (input : RustInput)
    (h : input.active_runs.val > 0 ∨ input.driving_callbacks = true) :
    executor.termination_settle_decision.TerminationSettleDecision.decide input = ok .Idle := by
  obtain ⟨d, hd, habs⟩ := decide_refines input
  have hIdle := idle_while_active_or_callbacks
    input.active_runs.val input.driving_callbacks input.is_terminating
    input.fatal_shutdown_requested input.finish_ready input.end_requested
    input.reserved input.manual_empty h
  rw [hIdle] at habs
  cases d <;> simp [absDecision] at habs
  exact hd

/- Informal: with the five inputs that `SettleAttention` announces all false, every branch of
`decideTerminationSettle` that is not `.idle` needs one of them, so the decision is `.idle`. -/
theorem quiet_is_idle
    (activeRuns : Nat)
    (drivingCallbacks isTerminating fatalShutdownRequested
     finishReady endRequested reserved manualEmpty : Bool) :
    TerminationSettle.Spec.QuietIsIdle isTerminating fatalShutdownRequested finishReady
      endRequested reserved
      (TerminationSettle.Spec.decideTerminationSettle
        activeRuns drivingCallbacks isTerminating fatalShutdownRequested
        finishReady endRequested reserved manualEmpty) := by
  intro hTerm hFatal hReady hReq hRes
  subst hTerm; subst hFatal; subst hReady; subst hReq; subst hRes
  unfold TerminationSettle.Spec.decideTerminationSettle
  by_cases hPos : activeRuns > 0
  · simp [hPos]
  · cases drivingCallbacks <;> simp [hPos]

/- Informal: the Rust decision on a quiet input is `ok .Idle`, by `decide_refines` and
`quiet_is_idle`. -/
theorem rust_quiet_is_idle (input : RustInput)
    (hTerm : input.is_terminating = false)
    (hFatal : input.fatal_shutdown_requested = false)
    (hReady : input.finish_ready = false)
    (hReq : input.end_requested = false)
    (hRes : input.reserved = false) :
    executor.termination_settle_decision.TerminationSettleDecision.decide input = ok .Idle := by
  obtain ⟨d, hd, habs⟩ := decide_refines input
  have hIdle := quiet_is_idle
    input.active_runs.val input.driving_callbacks input.is_terminating
    input.fatal_shutdown_requested input.finish_ready input.end_requested
    input.reserved input.manual_empty hTerm hFatal hReady hReq hRes
  rw [hIdle] at habs
  cases d <;> simp [absDecision] at habs
  exact hd

end TerminationSettle.Proofs

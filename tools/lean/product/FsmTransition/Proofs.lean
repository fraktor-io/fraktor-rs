/-
Proofs of the pure FSM termination and transition judgments in
`crates/actor/kernel-domain/src/fsm/` (`FsmTerminationDecision::decide`,
`FsmTransitionDecision::decide`, `FsmMachineState::new`,
`FsmMachineState::terminate`, `FsmMachineState::make_transition`), against the
specification translated from:
- `crates/actor/kernel/specs/interface/fsm_termination_contract.qnt`
- `crates/actor/kernel/specs/interface/fsm_transition_contract.qnt` (Classification P)

| Quint source & item                                | theorem                                        |
|----------------------------------------------------|------------------------------------------------|
| `fsm_termination.qnt` `init`                       | `init_refines`, `init_termination_invariant`   |
| `fsm_termination.qnt` `terminate`                  | `terminate_refines`, `termination_decision_refines` |
| `fsm_termination.qnt` `stopFromState`              | `stop_from_state_refines`                      |
| `fsm_termination.qnt` `stopWithData`               | `stop_with_data_refines`                       |
| `fsm_termination.qnt` `stopExternally`             | `stop_externally_refines`                      |
| `fsm_termination.qnt` `gotoMissing`                | `goto_missing_refines`                         |
| `fsm_termination.qnt` `tick`                       | `tick_clears_reason_refines`                   |
| `fsm_termination.qnt` `bump`                       | `bump_clears_reason_refines`                   |
| `fsm_termination.qnt` `oncePerReason`              | `terminate_preserves_once_per_reason`, `transition_preserves_once_per_reason` |
| `fsm_termination.qnt` `handlerSawKeptState`        | `terminate_preserves_handler_saw_kept_state`, `transition_preserves_handler_saw_kept_state` |
| `fsm_termination.qnt` `handlerSawStoppingArgs`     | `terminate_preserves_handler_saw_stopping_args`, `transition_preserves_handler_saw_stopping_args` |
| `fsm_termination.qnt` `stoppedCalledHandler`       | `terminate_preserves_stopped_called_handler`, `transition_preserves_stopped_called_handler` |
| `fsm_termination.qnt` `stoppedShowsNothing`        | `stopped_shows_nothing`                        |
| `fsm_termination.qnt` `invariant`                  | `terminate_preserves_invariant`, `transition_preserves_invariant` |
| `fsm_transition.qnt` `makeTransition` decision     | `transition_decision_refines`, `make_transition_refines` |
| `fsm_transition.qnt` `tick`                        | `transition_tick_refines`                      |
| `fsm_transition.qnt` `gotoSameState` (#1856)       | `transition_goto_same_state_refines`           |
| `fsm_transition.qnt` `stay`                        | `transition_stay_refines`                      |
| `fsm_transition.qnt` missing target rejection      | `transition_missing_target_refines`            |
| `fsm_transition.qnt` `notifiedAreLiveListeners` (P)| `notified_are_live_listeners`                   |
| `fsm_transition.qnt` `stayNotifiesNobody`          | `stay_notifies_nobody`                         |
| `fsm_transition.qnt` `nextStateDataClearedAfterTransition` | `next_state_data_cleared_after_transition` |
| `fsm_transition.qnt` `onTransitionSawPrevAndNextData` | `on_transition_saw_prev_and_toggled_next_data` |

The refinement theorems assume `handler_calls < U32.max` and
`since_clear < U32.max` so `saturating_add(1)` agrees with unbounded `Nat`
addition in the Quint model.
-/
import RestartHistory.Funs
import FsmTransition.Spec

namespace FsmTransition.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open fsm.fsm_stop_kind fsm.fsm_termination_decision fsm.fsm_transition_decision
open fsm.fsm_machine_state
open FsmTransition.Spec

/-! ## Abstraction maps from Rust values to Spec values -/

def absStopKind : FsmStopKind → StopKind
  | .Normal => .normal
  | .Shutdown => .shutdown
  | .Failure => .failure

def absOptStopKind : Option FsmStopKind → Option StopKind
  | none => none
  | some k => some (absStopKind k)

def absOptU32 : Option Std.U32 → Option Nat
  | none => none
  | some x => some x.val

def absTermDecision (d : FsmTerminationDecision) : TerminationDecisionSpec :=
  { proceed := d.proceed
    invokeHandler := d.invoke_handler
    useTargetState := d.use_target_state
    useNewData := d.use_new_data }

def absTransDecision (d : FsmTransitionDecision) : TransitionDecisionSpec :=
  { moved := d.moved
    reported := d.reported
    clearsStopReason := d.clears_stop_reason
    clearsNextStateData := d.clears_next_state_data }

def absState (s : FsmMachineState) : MachineState :=
  { state := s.state.val
    data := s.data.val
    stopReason := absOptStopKind s.stop_reason
    nextStateData := absOptU32 s.next_state_data
    alive := s.alive
    handlerCalls := s.handler_calls.val
    sinceClear := s.since_clear.val
    lastHandlerReason := absOptStopKind s.last_handler_reason
    lastHandlerState := s.last_handler_state.val
    lastHandlerData := s.last_handler_data.val
    lastStopArgReason := absOptStopKind s.last_stop_arg_reason
    lastStopArgState := s.last_stop_arg_state.val
    lastStopArgData := s.last_stop_arg_data.val
    lastFrom := s.last_from.val
    lastTo := s.last_to.val
    transitionPrevData := s.transition_prev_data.val
    transitionNextData := s.transition_next_data.val
    notifiedOnLastStep := s.notified_on_last_step
    stayedOnLastStep := s.stayed_on_last_step }

/-! ## Small arithmetic and option helpers -/

/- Informal: `saturating_add x 1` adds 1 when `x < U32.max`. -/
private theorem u32_saturating_add_one (x : Std.U32) (h : x.val < UScalar.max .U32) :
    (core.num.U32.saturating_add x 1#u32).val = x.val + 1 := by
  have hm : UScalar.max UScalarTy.U32 = 2 ^ 32 - 1 := by simp [U32.max_eq]
  simp only [core.num.U32.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  rw [hm] at h ⊢
  have h1 : (1#u32).val = 1 := by scalar_tac
  simp only [UScalar.val] at h1 h
  rw [h1, Nat.min_eq_right (by scalar_tac)]
  simp only [UScalarTy.numBits]
  exact Nat.mod_eq_of_lt (by scalar_tac)

private theorem is_some_absOptStopKind (o : Option FsmStopKind) :
    (absOptStopKind o).isSome = core.option.Option.is_some o := by
  cases o <;> rfl

private theorem is_some_absOptU32 (o : Option Std.U32) :
    (absOptU32 o).isSome = core.option.Option.is_some o := by
  cases o <;> rfl

private theorem u32_bne_eq_decide_ne (a b : Std.U32) :
    (a != b) = decide (a.val ≠ b.val) := by
  by_cases h : a = b
  · subst h; simp
  · have hne : a.val ≠ b.val := fun hv => h (UScalar.eq_of_val_eq hv)
    simp [h, hne]

/-! ## Decision refinements (`FsmTerminationDecision::decide`, `FsmTransitionDecision::decide`) -/

/- Informal: both decision functions are finite boolean case trees; splitting on
their four boolean inputs closes every branch. -/

theorem termination_decision_refines
    (stopRecorded hasCurrent hasTarget hasData : Bool) :
    ∃ d, FsmTerminationDecision.decide stopRecorded hasCurrent hasTarget hasData = ok d ∧
      absTermDecision d = terminationDecision stopRecorded hasCurrent hasTarget hasData := by
  unfold FsmTerminationDecision.decide terminationDecision
  cases stopRecorded <;> cases hasCurrent <;> cases hasTarget <;> cases hasData <;>
    simp [absTermDecision]

theorem transition_decision_refines
    (hasCurrent isGoto targetExists stateChanged : Bool) :
    ∃ d, FsmTransitionDecision.decide hasCurrent isGoto targetExists stateChanged = ok d ∧
      absTransDecision d = transitionDecision hasCurrent isGoto targetExists stateChanged := by
  unfold FsmTransitionDecision.decide transitionDecision
  cases hasCurrent <;> cases isGoto <;> cases targetExists <;> cases stateChanged <;>
    exact ⟨_, rfl, rfl⟩

/-! ## `FsmMachineState::new`, `terminate`, and `make_transition` refinements -/

theorem init_refines (initialState initialData : Std.U32) :
    ∃ s, FsmMachineState.new initialState initialData = ok s ∧
      absState s = initState initialState.val initialData.val := by
  refine ⟨_, rfl, ?_⟩
  simp [absState, initState, absOptStopKind, absOptU32]

/- Informal: `FsmMachineState.terminate` delegates to `FsmTerminationDecision.decide`,
resolves `next_state` / `next_data` from `target` / `data`, and when `proceed`
and `invoke_handler` both hold it saturating-increments `handler_calls` and
`since_clear` and records the handler arguments equal to the installed state/data. -/
theorem terminate_refines
    (self : FsmMachineState) (reason : FsmStopKind) (target data : Option Std.U32)
    (keepsRunning : Bool)
    (hCalls : self.handler_calls.val < UScalar.max .U32)
    (hSince : self.since_clear.val < UScalar.max .U32) :
    ∃ d s', FsmMachineState.terminate self reason target data keepsRunning = ok (d, s') ∧
      absTermDecision d = (terminateStep (absState self) (absStopKind reason) (absOptU32 target) (absOptU32 data) keepsRunning).1 ∧
      absState s' = (terminateStep (absState self) (absStopKind reason) (absOptU32 target) (absOptU32 data) keepsRunning).2 := by
  unfold FsmMachineState.terminate terminateStep
  dsimp only
  obtain ⟨d, hd, hdSpec⟩ :=
    termination_decision_refines (core.option.Option.is_some self.stop_reason) self.alive
      (core.option.Option.is_some target) (core.option.Option.is_some data)
  rw [hd]
  have ht : (absOptU32 target).isSome = core.option.Option.is_some target := is_some_absOptU32 target
  have hda : (absOptU32 data).isSome = core.option.Option.is_some data := is_some_absOptU32 data
  have hdEq : terminationDecision (absState self).stopReason.isSome (absState self).alive
      (absOptU32 target).isSome (absOptU32 data).isSome = absTermDecision d := by
    simp only [absState, is_some_absOptStopKind, ht, hda, hdSpec]
  rw [hdEq]
  cases hProc : d.proceed
  · refine ⟨d, { self with alive := keepsRunning }, ?_, ?_, ?_⟩
    · simp [hProc]
    · simp [absTermDecision, hProc]
    · simp [absState, absTermDecision, hProc]
  · cases target with
    | none =>
      cases data with
      | none =>
        cases hInv : d.invoke_handler
        · refine ⟨d, { self with stop_reason := some reason, alive := keepsRunning }, ?_, ?_, ?_⟩
          · simp [hProc, hInv]
          · simp [absTermDecision, hProc, hInv]
          · simp [absState, absOptStopKind, absTermDecision, hProc, hInv]
        · simp only [bind_ok, hProc, hInv, ↓reduceIte, lift]
          refine ⟨d, _, rfl, by simp [absTermDecision, hProc, hInv], ?_⟩
          simp [absState, absOptStopKind, absOptU32, absTermDecision, hProc, hInv,
            u32_saturating_add_one self.handler_calls hCalls,
            u32_saturating_add_one self.since_clear hSince]
      | some dv =>
        cases hInv : d.invoke_handler
        · refine ⟨d, { self with stop_reason := some reason, alive := keepsRunning }, ?_, ?_, ?_⟩
          · simp [hProc, hInv]
          · simp [absTermDecision, hProc, hInv]
          · simp [absState, absOptStopKind, absTermDecision, hProc, hInv]
        · simp only [bind_ok, hProc, hInv, ↓reduceIte, lift]
          refine ⟨d, _, rfl, by simp [absTermDecision, hProc, hInv], ?_⟩
          simp [absState, absOptStopKind, absOptU32, absTermDecision, hProc, hInv,
            u32_saturating_add_one self.handler_calls hCalls,
            u32_saturating_add_one self.since_clear hSince]
    | some sv =>
      cases data with
      | none =>
        cases hInv : d.invoke_handler
        · refine ⟨d, { self with stop_reason := some reason, alive := keepsRunning }, ?_, ?_, ?_⟩
          · simp [hProc, hInv]
          · simp [absTermDecision, hProc, hInv]
          · simp [absState, absOptStopKind, absTermDecision, hProc, hInv]
        · simp only [bind_ok, hProc, hInv, ↓reduceIte, lift]
          refine ⟨d, _, rfl, by simp [absTermDecision, hProc, hInv], ?_⟩
          simp [absState, absOptStopKind, absOptU32, absTermDecision, hProc, hInv,
            u32_saturating_add_one self.handler_calls hCalls,
            u32_saturating_add_one self.since_clear hSince]
      | some dv =>
        cases hInv : d.invoke_handler
        · refine ⟨d, { self with stop_reason := some reason, alive := keepsRunning }, ?_, ?_, ?_⟩
          · simp [hProc, hInv]
          · simp [absTermDecision, hProc, hInv]
          · simp [absState, absOptStopKind, absTermDecision, hProc, hInv]
        · simp only [bind_ok, hProc, hInv, ↓reduceIte, lift]
          refine ⟨d, _, rfl, by simp [absTermDecision, hProc, hInv], ?_⟩
          simp [absState, absOptStopKind, absOptU32, absTermDecision, hProc, hInv,
            u32_saturating_add_one self.handler_calls hCalls,
            u32_saturating_add_one self.since_clear hSince]

/- Informal: `FsmMachineState.make_transition` delegates to
`FsmTransitionDecision.decide`, updates transition-observation fields when
`reported`, clears `next_state_data` and `stop_reason` / `since_clear` when
`moved`, and leaves state untouched when `!moved`. -/
theorem make_transition_refines
    (self : FsmMachineState) (target data : Option Std.U32) (targetExists : Bool) :
    ∃ d s', FsmMachineState.make_transition self target data targetExists = ok (d, s') ∧
      absTransDecision d = (transitionStep (absState self) (absOptU32 target) (absOptU32 data) targetExists).1 ∧
      absState s' = (transitionStep (absState self) (absOptU32 target) (absOptU32 data) targetExists).2 := by
  unfold FsmMachineState.make_transition transitionStep
  cases target with
  | none =>
    obtain ⟨d, hd, hdSpec⟩ :=
      transition_decision_refines self.alive false targetExists false
    have hdEq : transitionDecision (absState self).alive (absOptU32 none).isSome targetExists
        (decide ((absState self).state ≠ (absOptU32 none).getD (absState self).state)) =
        absTransDecision d := by
      rw [hdSpec]; simp [absState, absOptU32]
    dsimp only
    rw [hdEq]
    cases hMov : d.moved
    · simp [core.option.Option.is_some, hd, hMov, absTransDecision]
    · cases data with
      | none =>
        cases hRep : d.reported <;> cases hClrNext : d.clears_next_state_data <;>
          cases hClrStop : d.clears_stop_reason <;>
          simp [core.option.Option.is_some, hd, hMov, hRep, hClrNext, hClrStop,
            absTransDecision, absState, absOptStopKind, absOptU32]
      | some dv =>
        cases hRep : d.reported <;> cases hClrNext : d.clears_next_state_data <;>
          cases hClrStop : d.clears_stop_reason <;>
          simp [core.option.Option.is_some, hd, hMov, hRep, hClrNext, hClrStop,
            absTransDecision, absState, absOptStopKind, absOptU32]
  | some sv =>
    obtain ⟨d, hd, hdSpec⟩ :=
      transition_decision_refines self.alive true targetExists (self.state != sv)
    have hne : (self.state != sv) = decide (self.state.val ≠ sv.val) :=
      u32_bne_eq_decide_ne self.state sv
    have hdEq : transitionDecision (absState self).alive (absOptU32 (some sv)).isSome targetExists
        (decide ((absState self).state ≠ (absOptU32 (some sv)).getD (absState self).state)) =
        absTransDecision d := by
      rw [hdSpec]
      have hne' : decide ((absState self).state ≠ (absOptU32 (some sv)).getD (absState self).state) =
          (self.state != sv) := by
        rw [hne]; by_cases h : self.state.val = sv.val <;> simp [absState, absOptU32, h]
      rw [hne']; rfl
    dsimp only
    rw [hdEq]
    cases hMov : d.moved
    · simp [core.option.Option.is_some, hd, hMov, absTransDecision]
    · cases data with
      | none =>
        cases hRep : d.reported <;> cases hClrNext : d.clears_next_state_data <;>
          cases hClrStop : d.clears_stop_reason <;>
          simp [core.option.Option.is_some, hd, hMov, hRep, hClrNext, hClrStop,
            absTransDecision, absState, absOptStopKind, absOptU32]
      | some dv =>
        cases hRep : d.reported <;> cases hClrNext : d.clears_next_state_data <;>
          cases hClrStop : d.clears_stop_reason <;>
          simp [core.option.Option.is_some, hd, hMov, hRep, hClrNext, hClrStop,
            absTransDecision, absState, absOptStopKind, absOptU32]

/-! ## `fsm_termination.qnt` transitions (6 actions) -/

/-- `stopFromState`: `terminate(Normal, none, none, false)`. -/
theorem stop_from_state_refines (self : FsmMachineState)
    (hCalls : self.handler_calls.val < UScalar.max .U32)
    (hSince : self.since_clear.val < UScalar.max .U32) :
    ∃ d s', FsmMachineState.terminate self .Normal none none false = ok (d, s') ∧
      absTermDecision d = (terminateStep (absState self) .normal none none false).1 ∧
      absState s' = (terminateStep (absState self) .normal none none false).2 :=
  terminate_refines self .Normal none none false hCalls hSince

/-- `stopWithData`: `terminate(Failure, none, some stopData, false)`. -/
theorem stop_with_data_refines (self : FsmMachineState) (stopData : Std.U32)
    (hCalls : self.handler_calls.val < UScalar.max .U32)
    (hSince : self.since_clear.val < UScalar.max .U32) :
    ∃ d s', FsmMachineState.terminate self .Failure none (some stopData) false = ok (d, s') ∧
      absTermDecision d = (terminateStep (absState self) .failure none (some stopData.val) false).1 ∧
      absState s' = (terminateStep (absState self) .failure none (some stopData.val) false).2 :=
  terminate_refines self .Failure none (some stopData) false hCalls hSince

/-- `stopExternally`: `terminate(Shutdown, none, none, false)`. -/
theorem stop_externally_refines (self : FsmMachineState)
    (hCalls : self.handler_calls.val < UScalar.max .U32)
    (hSince : self.since_clear.val < UScalar.max .U32) :
    ∃ d s', FsmMachineState.terminate self .Shutdown none none false = ok (d, s') ∧
      absTermDecision d = (terminateStep (absState self) .shutdown none none false).1 ∧
      absState s' = (terminateStep (absState self) .shutdown none none false).2 :=
  terminate_refines self .Shutdown none none false hCalls hSince

/-- `gotoMissing`: unregistered `make_transition` returns `moved = false`, then
`terminate(Failure, none, none, true)` records the failure while keeping the actor running. -/
theorem goto_missing_refines (self : FsmMachineState) (missing : Std.U32)
    (hCalls : self.handler_calls.val < UScalar.max .U32)
    (hSince : self.since_clear.val < UScalar.max .U32) :
    ∃ td s1 d s2,
      FsmMachineState.make_transition self (some missing) none false = ok (td, s1) ∧
      td.moved = false ∧
      FsmMachineState.terminate s1 .Failure none none true = ok (d, s2) ∧
      absState s2 = (terminateStep (absState self) .failure none none true).2 := by
  obtain ⟨td, s1, hTrans, hTd, _⟩ := make_transition_refines self (some missing) none false
  have hNotMoved : td.moved = false := by
    have : (absTransDecision td).moved = false := by
      rw [hTd]; simp [transitionStep, transitionDecision]
    exact this
  have hS1Eq : s1 = self := by
    unfold FsmMachineState.make_transition at hTrans
    obtain ⟨d0, hd0, hd0Spec⟩ :=
      transition_decision_refines self.alive true false (self.state != missing)
    simp [core.option.Option.is_some, hd0] at hTrans
    have hd0Moved : d0.moved = false := by
      have : (absTransDecision d0).moved = false := by
        rw [hd0Spec]; simp [transitionDecision]
      exact this
    simp [hd0Moved] at hTrans
    exact hTrans.2.symm
  obtain ⟨d, s2, hTerm, _, hS2⟩ := terminate_refines self .Failure none none true hCalls hSince
  rw [← hS1Eq] at hTerm
  exact ⟨td, s1, d, s2, hTrans, hNotMoved, hTerm, hS2⟩

/-- `tick` in `fsm_termination.qnt`: transitions to `nextState` and clears `stop_reason`. -/
theorem tick_clears_reason_refines (self : FsmMachineState) (nextState : Std.U32)
    (hAlive : self.alive = true) :
    ∃ d s', FsmMachineState.make_transition self (some nextState) none true = ok (d, s') ∧
      d.moved = true ∧
      s'.stop_reason = none ∧
      s'.since_clear = 0#u32 ∧
      absState s' = (transitionStep (absState self) (some nextState.val) none true).2 := by
  obtain ⟨d, s', hTrans, hD, hS⟩ := make_transition_refines self (some nextState) none true
  have hMoved : d.moved = true := by
    have : (absTransDecision d).moved = true := by
      rw [hD]; simp [transitionStep, transitionDecision, absState, hAlive]
    exact this
  have hStopNone : s'.stop_reason = none := by
    have hAbs : (absState s').stopReason = none := by
      rw [hS]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    cases hsr : s'.stop_reason with
    | none => rfl
    | some k => simp [absState, absOptStopKind, hsr] at hAbs
  have hSinceZero : s'.since_clear = 0#u32 := by
    have hAbs : (absState s').sinceClear = 0 := by
      rw [hS]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    exact UScalar.eq_of_val_eq hAbs
  exact ⟨d, s', hTrans, hMoved, hStopNone, hSinceZero, hS⟩

/-- `bump` in `fsm_termination.qnt`: `stay().using(nextData)` clears `stop_reason`. -/
theorem bump_clears_reason_refines (self : FsmMachineState) (nextData : Std.U32)
    (hAlive : self.alive = true) :
    ∃ d s', FsmMachineState.make_transition self none (some nextData) true = ok (d, s') ∧
      d.moved = true ∧
      d.reported = false ∧
      s'.stop_reason = none ∧
      s'.since_clear = 0#u32 ∧
      absState s' = (transitionStep (absState self) none (some nextData.val) true).2 := by
  obtain ⟨d, s', hTrans, hD, hS⟩ := make_transition_refines self none (some nextData) true
  have hMoved : d.moved = true := by
    have : (absTransDecision d).moved = true := by
      rw [hD]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    exact this
  have hNotRep : d.reported = false := by
    have : (absTransDecision d).reported = false := by
      rw [hD]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    exact this
  have hStopNone : s'.stop_reason = none := by
    have hAbs : (absState s').stopReason = none := by
      rw [hS]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    cases hsr : s'.stop_reason with
    | none => rfl
    | some k => simp [absState, absOptStopKind, hsr] at hAbs
  have hSinceZero : s'.since_clear = 0#u32 := by
    have hAbs : (absState s').sinceClear = 0 := by
      rw [hS]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    exact UScalar.eq_of_val_eq hAbs
  exact ⟨d, s', hTrans, hMoved, hNotRep, hStopNone, hSinceZero, hS⟩

/-! ## `fsm_termination.qnt` invariants (all 5 invariants) -/

theorem init_termination_invariant (initialState initialData : Nat) :
    TerminationInvariant (initState initialState initialData) := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · simp [OncePerReason, initState]
  · intro _ r hr; simp [initState] at hr
  · intro r hr; simp [initState] at hr
  · intro h; simp [initState] at h
  · intro h; simp [initState] at h

theorem stopped_shows_nothing (s : MachineState) : StoppedShowsNothing s := by
  intro h; simp [visibleState, h]

theorem terminate_preserves_once_per_reason
    (s : MachineState) (reason : StopKind) (target data : Option Nat) (keepsRunning : Bool)
    (hAlive : s.alive = true) (hInv : OncePerReason s) :
    OncePerReason (terminateStep s reason target data keepsRunning).2 := by
  rcases hInv with ⟨hLe, hZero⟩
  cases hsr : s.stopReason with
  | none =>
    have hsc : s.sinceClear = 0 := hZero hsr
    simp [OncePerReason, terminateStep, terminationDecision, hsr, hAlive, hsc]
  | some r =>
    simp [OncePerReason, terminateStep, terminationDecision, hsr, hLe]

theorem terminate_preserves_handler_saw_kept_state
    (s : MachineState) (reason : StopKind) (target data : Option Nat) (keepsRunning : Bool)
    (hAlive : s.alive = true) (hInv : HandlerSawKeptState s) :
    HandlerSawKeptState (terminateStep s reason target data keepsRunning).2 := by
  cases hsr : s.stopReason with
  | none =>
    intro hAlive' r hr
    simp [terminateStep, terminationDecision, hsr, hAlive] at hr ⊢
    exact hr
  | some r0 =>
    intro hAlive' r hr
    simp [terminateStep, terminationDecision, hsr] at hr ⊢
    subst hr
    exact hInv hAlive r0 hsr

theorem terminate_preserves_handler_saw_stopping_args
    (s : MachineState) (reason : StopKind) (target data : Option Nat) (keepsRunning : Bool)
    (hAlive : s.alive = true) (hInv : HandlerSawStoppingArgs s) :
    HandlerSawStoppingArgs (terminateStep s reason target data keepsRunning).2 := by
  cases hsr : s.stopReason with
  | none =>
    intro r hr
    simp [terminateStep, terminationDecision, hsr, hAlive] at hr ⊢
  | some r0 =>
    intro r hr
    simp [terminateStep, terminationDecision, hsr] at hr ⊢
    exact hInv r0 hsr

theorem terminate_preserves_stopped_called_handler
    (s : MachineState) (reason : StopKind) (target data : Option Nat) (keepsRunning : Bool)
    (hAlive : s.alive = true) (hInv : HandlerSawStoppingArgs s) :
    StoppedCalledHandler (terminateStep s reason target data keepsRunning).2 := by
  cases hsr : s.stopReason with
  | none =>
    intro _
    simp [terminateStep, terminationDecision, hsr, hAlive]
  | some r0 =>
    intro _
    simp [terminateStep, terminationDecision, hsr]
    exact (hInv r0 hsr).1

theorem terminate_preserves_invariant
    (s : MachineState) (reason : StopKind) (target data : Option Nat) (keepsRunning : Bool)
    (hAlive : s.alive = true) (hInv : TerminationInvariant s) :
    TerminationInvariant (terminateStep s reason target data keepsRunning).2 := by
  rcases hInv with ⟨hOnce, hKept, hArgs, _, _⟩
  exact ⟨terminate_preserves_once_per_reason s reason target data keepsRunning hAlive hOnce,
    terminate_preserves_handler_saw_kept_state s reason target data keepsRunning hAlive hKept,
    terminate_preserves_handler_saw_stopping_args s reason target data keepsRunning hAlive hArgs,
    terminate_preserves_stopped_called_handler s reason target data keepsRunning hAlive hArgs,
    stopped_shows_nothing _⟩

theorem transition_preserves_once_per_reason
    (s : MachineState) (target data : Option Nat) (targetExists : Bool)
    (hInv : OncePerReason s) :
    OncePerReason (transitionStep s target data targetExists).2 := by
  cases hAlive : s.alive <;> cases targetExists
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · cases target <;> simp [OncePerReason, transitionStep, transitionDecision, hAlive]

theorem transition_preserves_handler_saw_kept_state
    (s : MachineState) (target data : Option Nat) (targetExists : Bool)
    (hInv : HandlerSawKeptState s) :
    HandlerSawKeptState (transitionStep s target data targetExists).2 := by
  cases hAlive : s.alive <;> cases targetExists
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · intro _ r hr
    cases target <;> simp [transitionStep, transitionDecision, hAlive] at hr

theorem transition_preserves_handler_saw_stopping_args
    (s : MachineState) (target data : Option Nat) (targetExists : Bool)
    (hInv : HandlerSawStoppingArgs s) :
    HandlerSawStoppingArgs (transitionStep s target data targetExists).2 := by
  cases hAlive : s.alive <;> cases targetExists
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · intro r hr
    cases target <;> simp [transitionStep, transitionDecision, hAlive] at hr

theorem transition_preserves_stopped_called_handler
    (s : MachineState) (target data : Option Nat) (targetExists : Bool)
    (hInv : StoppedCalledHandler s) :
    StoppedCalledHandler (transitionStep s target data targetExists).2 := by
  cases hAlive : s.alive <;> cases targetExists
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · simp [transitionStep, transitionDecision, hAlive, hInv]
  · intro hFalse
    cases target <;> simp [transitionStep, transitionDecision, hAlive] at hFalse

theorem transition_preserves_invariant
    (s : MachineState) (target data : Option Nat) (targetExists : Bool)
    (hInv : TerminationInvariant s) :
    TerminationInvariant (transitionStep s target data targetExists).2 := by
  rcases hInv with ⟨hOnce, hKept, hArgs, hStopped, _⟩
  exact ⟨transition_preserves_once_per_reason s target data targetExists hOnce,
    transition_preserves_handler_saw_kept_state s target data targetExists hKept,
    transition_preserves_handler_saw_stopping_args s target data targetExists hArgs,
    transition_preserves_stopped_called_handler s target data targetExists hStopped,
    stopped_shows_nothing _⟩

/-! ## `fsm_transition.qnt` Classification P transitions (4 actions) and invariants -/

/-- `tick` in `fsm_transition.qnt`: `goto` to another state with new data reports
the transition, exposes `(prev, next)` data to `onTransition`, and clears `nextStateData`. -/
theorem transition_tick_refines
    (self : FsmMachineState) (nextState nextData : Std.U32)
    (hAlive : self.alive = true) :
    ∃ d s', FsmMachineState.make_transition self (some nextState) (some nextData) true = ok (d, s') ∧
      d.moved = true ∧
      d.reported = true ∧
      s'.state = nextState ∧
      s'.data = nextData ∧
      s'.last_from = self.state ∧
      s'.last_to = nextState ∧
      s'.transition_prev_data = self.data ∧
      s'.transition_next_data = nextData ∧
      s'.next_state_data = none ∧
      s'.notified_on_last_step = true ∧
      s'.stayed_on_last_step = false := by
  obtain ⟨d, s', hTrans, hD, hS⟩ := make_transition_refines self (some nextState) (some nextData) true
  have hMoved : d.moved = true := by
    have : (absTransDecision d).moved = true := by
      rw [hD]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    exact this
  have hRep : d.reported = true := by
    have : (absTransDecision d).reported = true := by
      rw [hD]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    exact this
  have hState : s'.state = nextState :=
    UScalar.eq_of_val_eq (by
      have := congrArg MachineState.state hS
      simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this)
  have hData : s'.data = nextData :=
    UScalar.eq_of_val_eq (by
      have := congrArg MachineState.data hS
      simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this)
  have hFrom : s'.last_from = self.state :=
    UScalar.eq_of_val_eq (by
      have := congrArg MachineState.lastFrom hS
      simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this)
  have hTo : s'.last_to = nextState :=
    UScalar.eq_of_val_eq (by
      have := congrArg MachineState.lastTo hS
      simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this)
  have hPrev : s'.transition_prev_data = self.data :=
    UScalar.eq_of_val_eq (by
      have := congrArg MachineState.transitionPrevData hS
      simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this)
  have hNext : s'.transition_next_data = nextData :=
    UScalar.eq_of_val_eq (by
      have := congrArg MachineState.transitionNextData hS
      simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this)
  have hCleared : s'.next_state_data = none := by
    have hAbs : (absState s').nextStateData = none := by
      rw [hS]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    cases hnd : s'.next_state_data with
    | none => rfl
    | some v => simp [absState, absOptU32, hnd] at hAbs
  have hNotif : s'.notified_on_last_step = true := by
    have := congrArg MachineState.notifiedOnLastStep hS
    simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this
  have hStay : s'.stayed_on_last_step = false := by
    have := congrArg MachineState.stayedOnLastStep hS
    simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this
  exact ⟨d, s', hTrans, hMoved, hRep, hState, hData, hFrom, hTo, hPrev, hNext, hCleared, hNotif, hStay⟩

/-- `gotoSameState` (#1856): `goto(currentState)` still reports the transition
with `(state, state)` and clears `nextStateData`. -/
theorem transition_goto_same_state_refines
    (self : FsmMachineState) (nextData : Std.U32)
    (hAlive : self.alive = true) :
    ∃ d s', FsmMachineState.make_transition self (some self.state) (some nextData) true = ok (d, s') ∧
      d.moved = true ∧
      d.reported = true ∧
      s'.last_from = self.state ∧
      s'.last_to = self.state ∧
      s'.next_state_data = none ∧
      s'.notified_on_last_step = true := by
  obtain ⟨d, s', hTrans, hMov, hRep, _, _, hFrom, hTo, _, _, hCleared, hNotif, _⟩ :=
    transition_tick_refines self self.state nextData hAlive
  exact ⟨d, s', hTrans, hMov, hRep, hFrom, hTo, hCleared, hNotif⟩

/-- `stay` (F1): does not report, notifies nobody, and clears `nextStateData`. -/
theorem transition_stay_refines
    (self : FsmMachineState) (hAlive : self.alive = true) :
    ∃ d s', FsmMachineState.make_transition self none none true = ok (d, s') ∧
      d.moved = true ∧
      d.reported = false ∧
      s'.state = self.state ∧
      s'.data = self.data ∧
      s'.next_state_data = none ∧
      s'.notified_on_last_step = false ∧
      s'.stayed_on_last_step = true := by
  obtain ⟨d, s', hTrans, hD, hS⟩ := make_transition_refines self none none true
  have hMoved : d.moved = true := by
    have : (absTransDecision d).moved = true := by
      rw [hD]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    exact this
  have hNotRep : d.reported = false := by
    have : (absTransDecision d).reported = false := by
      rw [hD]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    exact this
  have hState : s'.state = self.state :=
    UScalar.eq_of_val_eq (by
      have := congrArg MachineState.state hS
      simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this)
  have hData : s'.data = self.data :=
    UScalar.eq_of_val_eq (by
      have := congrArg MachineState.data hS
      simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this)
  have hCleared : s'.next_state_data = none := by
    have hAbs : (absState s').nextStateData = none := by
      rw [hS]; simp [transitionStep, transitionDecision, absState, absOptU32, hAlive]
    cases hnd : s'.next_state_data with
    | none => rfl
    | some v => simp [absState, absOptU32, hnd] at hAbs
  have hNotif : s'.notified_on_last_step = false := by
    have := congrArg MachineState.notifiedOnLastStep hS
    simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this
  have hStay : s'.stayed_on_last_step = true := by
    have := congrArg MachineState.stayedOnLastStep hS
    simpa [transitionStep, transitionDecision, absState, absOptU32, hAlive] using this
  exact ⟨d, s', hTrans, hMoved, hNotRep, hState, hData, hCleared, hNotif, hStay⟩

/-- Unregistered target state: `make_transition` returns `moved = false`, does
not report, and leaves the machine state unchanged. -/
theorem transition_missing_target_refines
    (self : FsmMachineState) (missing : Std.U32) (data : Option Std.U32) :
    ∃ d s', FsmMachineState.make_transition self (some missing) data false = ok (d, s') ∧
      d.moved = false ∧
      d.reported = false ∧
      absState s' = absState self := by
  obtain ⟨d, s', hTrans, hD, hS⟩ := make_transition_refines self (some missing) data false
  have hNotMov : d.moved = false := by
    have : (absTransDecision d).moved = false := by
      rw [hD]; simp [transitionStep, transitionDecision]
    exact this
  have hNotRep : d.reported = false := by
    have : (absTransDecision d).reported = false := by
      rw [hD]; simp [transitionStep, transitionDecision]
    exact this
  have hUnchanged : absState s' = absState self := by
    rw [hS]; simp [transitionStep, transitionDecision]
  exact ⟨d, s', hTrans, hNotMov, hNotRep, hUnchanged⟩

/-- Every valid `goto` reports its source and target, including a `goto` to the current state. -/
theorem goto_reports_transition
    (s : MachineState) (nextState : Nat) (data : Option Nat) (hAlive : s.alive = true) :
    (transitionStep s (some nextState) data true).1.reported = true ∧
    (transitionStep s (some nextState) data true).2.notifiedOnLastStep = true ∧
    (transitionStep s (some nextState) data true).2.lastFrom = s.state ∧
    (transitionStep s (some nextState) data true).2.lastTo = nextState := by
  simp [transitionStep, transitionDecision, hAlive]

/-- `notifiedAreLiveListeners`: a valid `goto` selects exactly the subscribed listeners
with no pending stop notice. Compare membership after reducing the report decision. -/
theorem notified_are_live_listeners
    (s : MachineState) (nextState : Nat) (data : Option Nat) (hAlive : s.alive = true)
    (listeners pending : Finset Nat) :
    transitionRecipients (transitionStep s (some nextState) data true).1.reported listeners pending =
      listeners \ pending := by
  apply Finset.ext
  intro listener
  simp [transitionRecipients, (goto_reports_transition s nextState data hAlive).1]

/-- `stayNotifiesNobody`: `stay` reports no transition and selects no recipients. -/
theorem stay_notifies_nobody
    (s : MachineState) (data : Option Nat) (hAlive : s.alive = true)
    (listeners pending : Finset Nat) :
    StayNotifiesNobody (transitionStep s none data true).2 ∧
    (transitionStep s none data true).1.reported = false ∧
    transitionRecipients (transitionStep s none data true).1.reported listeners pending = ∅ := by
  simp [StayNotifiesNobody, transitionRecipients, transitionStep, transitionDecision, hAlive]

/-- `nextStateDataClearedAfterTransition`: `nextStateData` is always `none`
after a successful transition. -/
theorem next_state_data_cleared_after_transition
    (s : MachineState) (target data : Option Nat) (hAlive : s.alive = true) :
    NextStateDataCleared (transitionStep s target data true).2 := by
  cases target <;> simp [NextStateDataCleared, transitionStep, transitionDecision, hAlive]

/-- A valid `goto` records the previous data and the supplied next data. -/
theorem on_transition_saw_prev_and_next_data
    (s : MachineState) (nextState nextData : Nat) (hAlive : s.alive = true) :
    OnTransitionSawNextData (transitionStep s (some nextState) (some nextData) true).2 ∧
    (transitionStep s (some nextState) (some nextData) true).2.transitionPrevData = s.data ∧
    (transitionStep s (some nextState) (some nextData) true).2.transitionNextData = nextData := by
  simp [OnTransitionSawNextData, transitionStep, transitionDecision, hAlive]

/-- `onTransitionSawPrevAndNextData` for `tick` and `gotoSameState`. Both actions
choose `1 - stateData`, which differs from the old data in each binary case. -/
theorem on_transition_saw_prev_and_toggled_next_data
    (s : MachineState) (nextState : Nat) (hAlive : s.alive = true)
    (hData : s.data = 0 ∨ s.data = 1) :
    let s' := (transitionStep s (some nextState) (some (1 - s.data)) true).2
    s'.transitionPrevData = s.data ∧
    s'.transitionNextData = 1 - s.data ∧
    s'.transitionPrevData ≠ s'.transitionNextData ∧
    s'.transitionNextData = s'.data := by
  have hChanged : s.data ≠ 1 - s.data := by
    rcases hData with h | h <;> simp [h]
  simp [transitionStep, transitionDecision, hAlive, hChanged]

end FsmTransition.Proofs

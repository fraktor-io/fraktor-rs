import Mathlib.Data.Finset.Filter
import Mathlib.Data.Finset.SDiff
/-
The FSM termination and pure transition specification, translated from the
Quint models:
- `crates/actor/kernel/specs/interface/fsm_termination_contract.qnt` (invariants: `oncePerReason`,
  `handlerSawKeptState`, `handlerSawStoppingArgs`, `stoppedCalledHandler`,
  `stoppedShowsNothing`; transitions: `stopFromState`, `stopWithData`,
  `stopExternally`, `gotoMissing`, `tick`, `bump`)
- `crates/actor/kernel/specs/interface/fsm_transition_contract.qnt` (Classification P pure
  invariants: `notifiedAreLiveListeners`,
  `stayNotifiesNobody`, `nextStateDataClearedAfterTransition`,
  `onTransitionSawPrevAndNextData`; transitions: `tick`, `gotoSameState`,
  `stay`, plus unregistered-target rejection)

Classification M (asynchronous `Terminated` race for stopped transition
listeners: `stopListener`, `processNotice`, `pending`, `gone`) is outside the
pure Lean scope and remains verified by Quint and MBT.

Both Quint models name Pekko v2.0.0
`actor/src/main/scala/org/apache/pekko/actor/FSM.scala` (lines 679-680,
719-725, 874-946).
-/

namespace FsmTransition.Spec

/-- Stop reason kind from `fsm_termination.qnt` (`NORMAL`, `SHUTDOWN`, `FAILURE`). -/
inductive StopKind where
  | normal
  | shutdown
  | failure
  deriving DecidableEq, Repr

/-- Pure decision outcome for `FSM.terminate`. -/
structure TerminationDecisionSpec where
  proceed : Bool
  invokeHandler : Bool
  useTargetState : Bool
  useNewData : Bool
  deriving DecidableEq, Repr

/-- Pure decision outcome for `FSM.makeTransition`. -/
structure TransitionDecisionSpec where
  moved : Bool
  reported : Bool
  clearsStopReason : Bool
  clearsNextStateData : Bool
  deriving DecidableEq, Repr

/-- Abstract state combining the Classification P state variables of
`fsm_termination.qnt` and `fsm_transition.qnt`. -/
structure MachineState where
  state : Nat
  data : Nat
  stopReason : Option StopKind
  nextStateData : Option Nat
  alive : Bool
  handlerCalls : Nat
  sinceClear : Nat
  lastHandlerReason : Option StopKind
  lastHandlerState : Nat
  lastHandlerData : Nat
  lastStopArgReason : Option StopKind
  lastStopArgState : Nat
  lastStopArgData : Nat
  lastFrom : Nat
  lastTo : Nat
  transitionPrevData : Nat
  transitionNextData : Nat
  notifiedOnLastStep : Bool
  stayedOnLastStep : Bool
  deriving DecidableEq, Repr

/-- Initial running state (`init` in both `fsm_termination.qnt` and `fsm_transition.qnt`). -/
def initState (initialState initialData : Nat) : MachineState :=
  { state := initialState
    data := initialData
    stopReason := none
    nextStateData := none
    alive := true
    handlerCalls := 0
    sinceClear := 0
    lastHandlerReason := none
    lastHandlerState := 0
    lastHandlerData := 0
    lastStopArgReason := none
    lastStopArgState := 0
    lastStopArgData := 0
    lastFrom := initialState
    lastTo := initialState
    transitionPrevData := initialData
    transitionNextData := initialData
    notifiedOnLastStep := false
    stayedOnLastStep := false }

/-- Specification of `FsmTerminationDecision::decide`. -/
def terminationDecision (stopReasonRecorded hasCurrent hasTarget hasData : Bool) :
    TerminationDecisionSpec :=
  if stopReasonRecorded then
    { proceed := false, invokeHandler := false, useTargetState := false, useNewData := false }
  else
    let hasNextName := hasTarget || hasCurrent
    let hasNextData := hasData || hasCurrent
    { proceed := true
      invokeHandler := hasNextName && hasNextData
      useTargetState := hasTarget
      useNewData := hasData }

/-- Specification of `FsmTransitionDecision::decide`. -/
def transitionDecision (hasCurrent isGoto targetExists stateChanged : Bool) :
    TransitionDecisionSpec :=
  if !hasCurrent || !targetExists then
    { moved := false, reported := false, clearsStopReason := false, clearsNextStateData := false }
  else
    { moved := true
      reported := isGoto || stateChanged
      clearsStopReason := true
      clearsNextStateData := true }

/-- Specification of `terminate` (`fsm_termination.qnt:48-65`). -/
def terminateStep (s : MachineState) (reason : StopKind) (target data : Option Nat)
    (keepsRunning : Bool) : TerminationDecisionSpec × MachineState :=
  let d := terminationDecision s.stopReason.isSome s.alive target.isSome data.isSome
  if !d.proceed then
    (d, { s with alive := keepsRunning })
  else
    let nextState := target.getD s.state
    let nextData := data.getD s.data
    if d.invokeHandler then
      (d, { s with
        state := nextState
        data := nextData
        stopReason := some reason
        alive := keepsRunning
        handlerCalls := s.handlerCalls + 1
        sinceClear := s.sinceClear + 1
        lastHandlerReason := some reason
        lastHandlerState := nextState
        lastHandlerData := nextData
        lastStopArgReason := some reason
        lastStopArgState := nextState
        lastStopArgData := nextData })
    else
      (d, { s with stopReason := some reason, alive := keepsRunning })

/-- Specification of `makeTransition` (`fsm_transition.qnt:192-265`,
`fsm_termination.qnt:82-103`). -/
def transitionStep (s : MachineState) (target data : Option Nat) (targetExists : Bool) :
    TransitionDecisionSpec × MachineState :=
  let isGoto := target.isSome
  let nextState := target.getD s.state
  let stateChanged := decide (s.state ≠ nextState)
  let d := transitionDecision s.alive isGoto targetExists stateChanged
  if !d.moved then
    (d, s)
  else
    let nextData := data.getD s.data
    let s1 :=
      if d.reported then
        { s with
          lastFrom := s.state
          lastTo := nextState
          transitionPrevData := s.data
          transitionNextData := nextData
          notifiedOnLastStep := true
          stayedOnLastStep := false }
      else
        { s with
          notifiedOnLastStep := false
          stayedOnLastStep := true }
    let s2 := { s1 with state := nextState, data := nextData }
    let s3 := if d.clearsNextStateData then { s2 with nextStateData := none } else s2
    let s4 :=
      if d.clearsStopReason then
        { s3 with stopReason := none, sinceClear := 0, lastStopArgReason := none }
      else s3
    (d, s4)

/-- Live recipients of a reported transition (`liveNotified` in `fsm_transition.qnt`).
`listeners` and `pending` are snapshots taken at the transition. -/
def transitionRecipients (reported : Bool) (listeners pending : Finset Nat) : Finset Nat :=
  if reported then listeners.filter (· ∉ pending) else ∅

/-! ## `fsm_termination.qnt` invariants -/

/-- `oncePerReason`: the termination handler runs at most once per recorded reason. -/
def OncePerReason (s : MachineState) : Prop :=
  s.sinceClear ≤ 1 ∧ (s.stopReason = none → s.sinceClear = 0)

/-- `handlerSawKeptState`: a recorded reason on a running machine was handed to
the handler with the state and data the machine keeps. -/
def HandlerSawKeptState (s : MachineState) : Prop :=
  s.alive = true → ∀ r, s.stopReason = some r →
    s.handlerCalls > 0 ∧
    s.lastHandlerReason = some r ∧
    s.lastHandlerState = s.state ∧
    s.lastHandlerData = s.data

/-- `handlerSawStoppingArgs`: every recorded stop reason was handed to the
handler with its stopping `(reason, state, data)`. -/
def HandlerSawStoppingArgs (s : MachineState) : Prop :=
  ∀ r, s.stopReason = some r →
    s.handlerCalls > 0 ∧
    s.lastHandlerReason = s.lastStopArgReason ∧
    s.lastHandlerState = s.lastStopArgState ∧
    s.lastHandlerData = s.lastStopArgData

/-- `stoppedCalledHandler`: every stopped machine called its termination handler. -/
def StoppedCalledHandler (s : MachineState) : Prop :=
  s.alive = false → s.handlerCalls > 0

/-- Observable state for replay (`stoppedShowsNothing` in `fsm_termination.qnt:173`):
a stopped machine exposes no state (`none`, matching `state == -1 and data == -1`). -/
def visibleState (s : MachineState) : Option (Nat × Nat) :=
  if s.alive then some (s.state, s.data) else none

/-- `stoppedShowsNothing`: a stopped machine exposes no state. -/
def StoppedShowsNothing (s : MachineState) : Prop :=
  s.alive = false → visibleState s = none

/-- Combined inductive invariant for `fsm_termination.qnt`. -/
def TerminationInvariant (s : MachineState) : Prop :=
  OncePerReason s ∧
  HandlerSawKeptState s ∧
  HandlerSawStoppingArgs s ∧
  StoppedCalledHandler s ∧
  StoppedShowsNothing s

/-! ## `fsm_transition.qnt` Classification P invariants -/

/-- `nextStateDataClearedAfterTransition`: `nextStateData` is `none` outside `onTransition`. -/
def NextStateDataCleared (s : MachineState) : Prop :=
  s.nextStateData = none

/-- `stayNotifiesNobody`: when the last step was `stay`, no transition was reported. -/
def StayNotifiesNobody (s : MachineState) : Prop :=
  s.stayedOnLastStep = true → s.notifiedOnLastStep = false

/-- After a reported transition, `transitionNextData` equals the current `stateData`. -/
def OnTransitionSawNextData (s : MachineState) : Prop :=
  s.notifiedOnLastStep = true → s.transitionNextData = s.data

end FsmTransition.Spec

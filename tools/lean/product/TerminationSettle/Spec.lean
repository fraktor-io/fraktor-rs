/-
The termination settle decision translated from the Quint model
`crates/actor/bundle/specs/interface/parallel_executor_lifecycle_contract.qnt` (#1224, #2179).

What is translated:

| `parallel_executor_lifecycle.qnt` | here |
|---|---|
| `SETTLE_IDLE` .. `SETTLE_ADVANCE_END` | `Action` |
| `decideTerminationSettle` | `decideTerminationSettle` |
| `noFinishWhileActive` (pure core) | `IdleWhileActiveOrCallbacks` |
| `atMostOneTerminator` (pure core) | `NoDoubleTerminator` |
| fatal priority over normal end | `FatalPriorityOverNormal` |
| `quietIsIdle` | `QuietIsIdle` |
-/

namespace TerminationSettle.Spec

/-- The four outcomes of `decideTerminationSettle` in `parallel_executor_lifecycle.qnt`. -/
inductive Action where
  | idle
  | driveFatalShutdown
  | finishSystem
  | advanceEnd
  deriving DecidableEq, Repr

/-- `decideTerminationSettle` from `crates/actor/bundle/specs/interface/parallel_executor_lifecycle_contract.qnt`. -/
def decideTerminationSettle
    (activeRuns : Nat)
    (drivingCallbacks isTerminating fatalShutdownRequested
     finishReady endRequested reserved manualEmpty : Bool) : Action :=
  if activeRuns > 0 || drivingCallbacks then .idle
  else if fatalShutdownRequested then
    if isTerminating then .idle else .driveFatalShutdown
  else if finishReady then .finishSystem
  else if isTerminating then .idle
  else if endRequested || (reserved && manualEmpty) then .advanceEnd
  else .idle

/-- Pure core of `noFinishWhileActive`: any active run or callback drain forces `idle`. -/
def IdleWhileActiveOrCallbacks (activeRuns : Nat) (drivingCallbacks : Bool) (a : Action) : Prop :=
  (activeRuns > 0 ∨ drivingCallbacks = true) → a = .idle

/-- Pure core of `atMostOneTerminator`: while terminating, neither `driveFatalShutdown` nor
`advanceEnd` is started again. -/
def NoDoubleTerminator (isTerminating : Bool) (a : Action) : Prop :=
  isTerminating = true → a ≠ .driveFatalShutdown ∧ a ≠ .advanceEnd

/-- Fatal shutdown takes priority over normal termination when settled and not already terminating. -/
def FatalPriorityOverNormal
    (activeRuns : Nat) (drivingCallbacks isTerminating fatalShutdownRequested : Bool)
    (a : Action) : Prop :=
  activeRuns = 0 → drivingCallbacks = false → isTerminating = false →
    fatalShutdownRequested = true → a = .driveFatalShutdown

/-- `quietIsIdle` from `parallel_executor_lifecycle.qnt`, what a settle reads lowered from
`SettleAttention` (`run_end_attention.qnt`, #2323): with
no fatal shutdown, no finish, no drive of the end, no request and no reservation, the decision
is `idle` whatever the runs, the callbacks and the manual queue are, so skipping it changes
nothing. -/
def QuietIsIdle
    (isTerminating fatalShutdownRequested finishReady endRequested reserved : Bool)
    (a : Action) : Prop :=
  isTerminating = false → fatalShutdownRequested = false → finishReady = false →
    endRequested = false → reserved = false → a = .idle

end TerminationSettle.Spec

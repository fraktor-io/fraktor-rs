import BackoffFactorRange.Spec

/-! Which scheduler an extension uses, translated from
`crates/actor/kernel/specs/boundary/extension_scheduler_boundary.qnt` (#3274):

| `extension_scheduler_boundary.qnt` | here |
|---|---|
| `SystemTick`: `Coarser` | `IsCoarser` |
| `SystemTick`: `Finer`, `Same` | `¬IsCoarser` |
| `extensionFor` | `extensionFor` |
| `mutantStartDelegatesToACoarseScheduler` | `mutantDelegatesToACoarseScheduler` |
| `mutantStartDedicatesBesideAFineScheduler` | `mutantDedicatesBesideAFineScheduler` |

The model names three relations of the two ticks. Here the two frequencies are any two numbers of the
binary64 format, NaN and the infinities among them. -/

namespace ExtensionSchedulerChoice.Spec

open BackoffFactorRange.Spec

inductive Extension where
  | delegates
  | dedicated
  deriving DecidableEq

/-- `a < b` of IEEE 754, which is false when one of them is NaN. -/
def IsBelow : Double → Double → Prop
  | .nan, _ => False
  | _, .nan => False
  | .infinity negative, .infinity otherNegative => negative = true ∧ otherNegative = false
  | .infinity negative, .finite _ => negative = true
  | .finite _, .infinity negative => negative = false
  | .finite a, .finite b => a < b

/-- The scheduler of the system ticks less often than the extension needs. -/
def IsCoarser (maxFrequency needed : Double) : Prop := IsBelow maxFrequency needed

open Classical in
noncomputable def extensionFor (maxFrequency needed : Double) : Extension :=
  if IsCoarser maxFrequency needed then .dedicated else .delegates

/-- The extension uses the scheduler of the system, whatever that one's tick is. -/
def mutantDelegatesToACoarseScheduler (_maxFrequency _needed : Nat) : Extension := .delegates

/-- A scheduler of the system with the very tick that the extension needs is not enough. -/
def mutantDedicatesBesideAFineScheduler (maxFrequency needed : Nat) : Extension :=
  if maxFrequency ≤ needed then .dedicated else .delegates

end ExtensionSchedulerChoice.Spec

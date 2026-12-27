/-
When a long-lived worker of the Tokio executor yields, translated from
`crates/actor/adaptor-tokio/specs/impl/tokio_dispatcher_impl.qnt` (#2298).

| `.qnt` | here |
|---|---|
| `runs` of `looked`, then `ended` | `EndsRun` |
| `yieldsInTime` | `YieldsInTime` |
| `ended`, over all runs of a worker | `YieldsAfterRun` |

The model fixes `RUNS_PER_YIELD` at 2 and bounds the submissions. The statements here hold for every
setting and for any number of runs.
-/

namespace RunsBeforeYield.Spec

/-- `looked` counts the run and `ended` compares the count with the setting: below it the worker
looks for the next task, and otherwise it yields and counts from zero again. -/
def EndsRun (runs perYield after : Nat) (yields : Bool) : Prop :=
  if runs + 1 < perYield then after = runs + 1 ∧ yields = false else after = 0 ∧ yields = true

/-- `yieldsInTime`: the run that comes next is at most run number `perYield` since the last yield. -/
def YieldsInTime (runs perYield : Nat) : Prop :=
  runs + 1 ≤ perYield

/-- A worker yields after its run number `k`, counted from its start, when `k` is a multiple of the
setting, and after no other run. -/
def YieldsAfterRun (perYield k : Nat) (yields : Bool) : Prop :=
  yields = true ↔ perYield ∣ k

end RunsBeforeYield.Spec

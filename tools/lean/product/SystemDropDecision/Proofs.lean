/-
Proofs about `SystemRunner::classify` and `SystemDropDecision::decide`
(`crates/actor/domain/src/actor_system/system_runner.rs`, `system_drop_decision.rs`, #3601) against
`PoolRuns` and `WaitEnds`. `Spec.lean` says where they come from.

Every theorem holds for all three runners and every value of the flags. No hypothesis leaves an
input out.
-/
import SystemDropDecision.Funs
import SystemDropDecision.Spec

namespace SystemDropDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain SystemDropDecision.Spec

abbrev Runner := actor_system.system_runner.SystemRunner
abbrev Input := actor_system.system_drop_input.SystemDropInput
abbrev Decision := actor_system.system_drop_decision.SystemDropDecision

/-- `classify` ends without a panic and with `runner`. -/
def RunBy (driverAttached fullyPooled runsOffThread : Bool) (runner : Runner) : Prop :=
  actor_system.system_runner.SystemRunner.classify driverAttached fullyPooled runsOffThread = ok runner

/-- `decide` ends without a panic and with `decision`. -/
def Decides (input : Input) (decision : Decision) : Prop :=
  actor_system.system_drop_decision.SystemDropDecision.decide input = ok decision

/- Informal: `classify` asks for the driver first, and no later branch answers `Host`. -/
theorem classify_host (driver pooled offThread : Bool) :
    RunBy driver pooled offThread .Host ↔ driver = true := by
  cases driver <;> cases pooled <;> cases offThread <;>
    simp [RunBy, actor_system.system_runner.SystemRunner.classify]

/- Informal: `Pool` is the answer of one of the eight inputs, the one that `PoolRuns` describes. -/
theorem classify_pool (driver pooled offThread : Bool) :
    RunBy driver pooled offThread .Pool ↔ PoolRuns driver pooled offThread := by
  cases driver <;> cases pooled <;> cases offThread <;>
    simp [RunBy, PoolRuns, actor_system.system_runner.SystemRunner.classify]

/- Informal: `Caller` is what is left when neither a driver nor a pool runs the system. -/
theorem classify_caller (driver pooled offThread : Bool) :
    RunBy driver pooled offThread .Caller ↔
      driver = false ∧ ¬ PoolRuns driver pooled offThread := by
  cases driver <;> cases pooled <;> cases offThread <;>
    simp [RunBy, PoolRuns, actor_system.system_runner.SystemRunner.classify]

/- Informal: only the branch of the pool answers `WaitForPool`, and it asks for both flags. -/
theorem waits_iff (input : Input) :
    Decides input .WaitForPool ↔
      input.runner = .Pool ∧ WaitEnds input.caller_may_block input.inside_own_work := by
  obtain ⟨runner, mayBlock, insideWork⟩ := input
  cases runner <;> cases mayBlock <;> cases insideWork <;>
    simp [Decides, WaitEnds, actor_system.system_drop_decision.SystemDropDecision.decide]

/- Informal: by `waits_iff`, a wait needs a caller that may block. -/
theorem never_waits_in_runtime (input : Input) (hblock : input.caller_may_block = false) :
    ¬ Decides input .WaitForPool := by
  rw [waits_iff]
  rintro ⟨_, hmay, _⟩
  rw [hblock] at hmay
  exact Bool.false_ne_true hmay

/- Informal: the system goes to another runner exactly when there is one and the caller does not
wait for it. So nothing is handed to nobody. -/
theorem hand_over_iff (input : Input) :
    Decides input .HandOver ↔
      input.runner ≠ .Caller ∧
        ¬ (input.runner = .Pool ∧ WaitEnds input.caller_may_block input.inside_own_work) := by
  obtain ⟨runner, mayBlock, insideWork⟩ := input
  cases runner <;> cases mayBlock <;> cases insideWork <;>
    simp [Decides, WaitEnds, actor_system.system_drop_decision.SystemDropDecision.decide]

/- Informal: the first half of `hand_over_iff`. -/
theorem hand_over_has_runner (input : Input) (h : Decides input .HandOver) :
    input.runner ≠ .Caller :=
  ((hand_over_iff input).mp h).1

/- Informal: only the branch of the caller answers `DriveHere`, and it looks at no flag. -/
theorem caller_drives_here (input : Input) :
    Decides input .DriveHere ↔ input.runner = .Caller := by
  obtain ⟨runner, mayBlock, insideWork⟩ := input
  cases runner <;> cases mayBlock <;> cases insideWork <;>
    simp [Decides, actor_system.system_drop_decision.SystemDropDecision.decide]

end SystemDropDecision.Proofs

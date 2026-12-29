/-
Proofs about `CallerContext`, `SystemRunner::classify` and `SystemDropDecision::decide`
(`crates/actor/domain/src/actor_system/caller_context.rs`, `system_runner.rs`,
`system_drop_decision.rs`, #3601) against the definitions of `Spec.lean`, which says where they come
from.

Every theorem holds for all three answers of the host, all three runners and every value of the
flags. No hypothesis leaves an input out: `ReadAs` only names the context that `from_host` returns,
and `from_host_total` shows that there always is one.
-/
import SystemDropDecision.Funs
import SystemDropDecision.Spec

namespace SystemDropDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain SystemDropDecision.Spec

abbrev Context := actor_system.caller_context.CallerContext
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

/- Informal: only the branch of the caller answers `DriveHere`. -/
theorem caller_drives_here (input : Input) :
    (∃ waits, Decides input (.DriveHere waits)) ↔ input.runner = .Caller := by
  obtain ⟨runner, mayBlock, insideWork⟩ := input
  cases runner <;> cases mayBlock <;> cases insideWork <;>
    simp [Decides, actor_system.system_drop_decision.SystemDropDecision.decide]

/- Informal: the caller that drives waits under the same condition as one that has a pool. -/
theorem drives_and_waits_iff (input : Input) :
    Decides input (.DriveHere true) ↔
      input.runner = .Caller ∧ WaitEnds input.caller_may_block input.inside_own_work := by
  obtain ⟨runner, mayBlock, insideWork⟩ := input
  cases runner <;> cases mayBlock <;> cases insideWork <;>
    simp [Decides, WaitEnds, actor_system.system_drop_decision.SystemDropDecision.decide]

/-- The context that `from_host` reads out of `answer`. -/
def ReadAs (answer : Option Bool) (context : Context) : Prop :=
  actor_system.caller_context.CallerContext.from_host answer = ok context

/- Informal: `from_host` keeps the three answers apart, so it always ends in one context. -/
theorem from_host_total (answer : Option Bool) : ∃ context, ReadAs answer context := by
  rcases answer with _ | _ | _ <;>
    simp [ReadAs, actor_system.caller_context.CallerContext.from_host]

/- Informal: only `Blocking` lets the caller wait, only `some true` is read as it, and the boundary
is asked as well. -/
theorem may_block_iff (answer : Option Bool) (permits : Bool) (context : Context)
    (hread : ReadAs answer context) :
    actor_system.caller_context.CallerContext.may_block context permits = ok true ↔
      MayWait answer permits := by
  rcases answer with _ | _ | _ <;> cases permits <;> cases context <;>
    simp_all [ReadAs, MayWait, actor_system.caller_context.CallerContext.from_host,
      actor_system.caller_context.CallerContext.may_block]

/- Informal: only `some false` is read as `Async`, and `Async` runs no actor. -/
theorem may_run_ready_work_iff (answer : Option Bool) (inside : Bool) (context : Context)
    (hread : ReadAs answer context) :
    actor_system.caller_context.CallerContext.may_run_ready_work context inside = ok true ↔
      MayRunActors answer inside := by
  rcases answer with _ | _ | _ <;> cases inside <;> cases context <;>
    simp_all [ReadAs, MayRunActors, actor_system.caller_context.CallerContext.from_host,
      actor_system.caller_context.CallerContext.may_run_ready_work]

/- Informal: both waits need `caller_may_block`, which `may_block_iff` grants only where the host has
confirmed the thread. So a caller in a runtime, and one the host cannot tell, never waits. -/
theorem waits_only_where_confirmed (answer : Option Bool) (permits : Bool) (context : Context)
    (input : Input) (hread : ReadAs answer context)
    (hmay : actor_system.caller_context.CallerContext.may_block context permits =
      ok input.caller_may_block)
    (hwaits : Decides input .WaitForPool ∨ Decides input (.DriveHere true)) :
    MayWait answer permits := by
  have hblock : input.caller_may_block = true := by
    rcases hwaits with h | h
    · exact ((waits_iff input).mp h).2.1
    · exact ((drives_and_waits_iff input).mp h).2.1
  rw [hblock] at hmay
  exact (may_block_iff answer permits context hread).mp hmay

end SystemDropDecision.Proofs

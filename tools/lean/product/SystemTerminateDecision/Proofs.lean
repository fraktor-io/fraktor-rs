import RestartHistory.Funs

/-! Proofs about `SystemTerminateDecision`
(`crates/actor/kernel-domain/src/actor/system_terminate_decision.rs`, #144)
against the Spec translated from `crates/actor/kernel/specs/interface/coordinated_shutdown_system_contract.qnt`:

| `coordinated_shutdown_system.qnt` | theorem |
|---|---|
| `shouldExitNow` | `should_exit_now_refines` |
| `decideSystemTerminate` | `decide_refines` |
| `invariant` (`runningShutdownHook and terminateActorSystem implies not(processExited)`) | `running_hook_never_exits_after_terminate` |
| `exitProcessImmediateWhileHookRunningTest` | `running_hook_exits_at_once_when_terminate_off` |
| `invariant` (`not(exitProcess) implies not(processExited)`) | `exit_off_never_exits` |
| `invariant` (`terminateActorSystem` governs termination) | `terminate_flag_governs_termination` |
| `runsShutdown` of `actor_system_abort_contract.qnt` | `runs_shutdown_refines` |
| `mutantAbortRunsShutdown` of `actor_system_abort_contract.qnt` | `abort_never_runs_shutdown` |
| `terminateWaitsForTheTaskTest` of `actor_system_abort_contract.qnt` | `terminate_runs_shutdown_iff_on` |
| `runCustomBugExitsWhenOff` / `runCustomBugExitsDuringHook` | `refutes_mutant_exits_when_off`, `refutes_mutant_exits_during_hook` |
-/

namespace SystemTerminateDecision.Spec

/-- Decision outcomes from `crates/actor/kernel/specs/interface/coordinated_shutdown_system_contract.qnt`. -/
inductive Decision | doNothing | exitImmediately | terminateOnly | terminateAndExit
  deriving DecidableEq, Repr

/-- Translates `shouldExitNow` in `coordinated_shutdown_system.qnt`. -/
def shouldExitNow (exitProcess runningShutdownHook : Bool) : Bool :=
  exitProcess && !runningShutdownHook

/-- Translates `decideSystemTerminate` in `coordinated_shutdown_system.qnt`. -/
def decideSystemTerminate (terminateActorSystem exitProcess runningShutdownHook : Bool) : Decision :=
  if terminateActorSystem then
    if shouldExitNow exitProcess runningShutdownHook then .terminateAndExit else .terminateOnly
  else if exitProcess then
    .exitImmediately
  else
    .doNothing

/-- Whether a decision invokes process exit. -/
def exitsProcess : Decision → Bool
  | .exitImmediately | .terminateAndExit => true
  | .doNothing | .terminateOnly => false

/-- Whether a decision terminates the actor system. -/
def terminatesSystem : Decision → Bool
  | .terminateOnly | .terminateAndExit => true
  | .doNothing | .exitImmediately => false

/-- Translates `runsShutdown` in
`crates/actor/kernel/specs/interface/actor_system_abort_contract.qnt` (`ActorSystem.scala:1122`):
the end of a system runs its shutdown exactly when that is on and the system does not abort. -/
def runsShutdown (runByTerminate aborting : Bool) : Prop :=
  runByTerminate = true ∧ aborting = false

end SystemTerminateDecision.Spec

namespace SystemTerminateDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain SystemTerminateDecision.Spec

abbrev RustDecision := actor.system_terminate_decision.SystemTerminateDecision

/-- Abstraction map from Aeneas-extracted `SystemTerminateDecision` to `Spec.Decision`. -/
def absDecision : RustDecision → Decision
  | .DoNothing => .doNothing
  | .ExitImmediately => .exitImmediately
  | .TerminateOnly => .terminateOnly
  | .TerminateAndExit => .terminateAndExit

/- Informal: `should_exit_now` returns `exit_process && !running_shutdown_hook`
for every Boolean pair, refining `Spec.shouldExitNow`. -/
theorem should_exit_now_refines (exitProcess runningShutdownHook : Bool) :
    actor.system_terminate_decision.SystemTerminateDecision.should_exit_now
      exitProcess runningShutdownHook =
      ok (shouldExitNow exitProcess runningShutdownHook) := by
  cases exitProcess <;> cases runningShutdownHook <;>
    simp [actor.system_terminate_decision.SystemTerminateDecision.should_exit_now, shouldExitNow]

/- Informal: `decide` matches `Spec.decideSystemTerminate` on all 8 Boolean combinations. -/
theorem decide_refines (terminateActorSystem exitProcess runningShutdownHook : Bool) :
    ∃ d,
      actor.system_terminate_decision.SystemTerminateDecision.decide
        terminateActorSystem exitProcess runningShutdownHook = ok d ∧
      absDecision d = decideSystemTerminate terminateActorSystem exitProcess runningShutdownHook := by
  cases terminateActorSystem <;> cases exitProcess <;> cases runningShutdownHook <;>
    simp [actor.system_terminate_decision.SystemTerminateDecision.decide,
      actor.system_terminate_decision.SystemTerminateDecision.should_exit_now,
      decideSystemTerminate, shouldExitNow, absDecision]

/- Informal: when a shutdown hook is running (`runningShutdownHook = true`),
`decide` never exits after terminating the system. -/
theorem running_hook_never_exits_after_terminate (exitProcess : Bool) :
    ∃ d,
      actor.system_terminate_decision.SystemTerminateDecision.decide
        true exitProcess true = ok d ∧
      exitsProcess (absDecision d) = false := by
  cases exitProcess <;>
    simp [actor.system_terminate_decision.SystemTerminateDecision.decide,
      actor.system_terminate_decision.SystemTerminateDecision.should_exit_now,
      absDecision, exitsProcess]

/- Informal: with termination off, a running shutdown hook does not hold back the exit
(`CoordinatedShutdown.scala:271-273`); with `running_hook_never_exits_after_terminate` this
covers every case the earlier hook theorem stated. -/
theorem running_hook_exits_at_once_when_terminate_off :
    actor.system_terminate_decision.SystemTerminateDecision.decide false true true =
      ok .ExitImmediately := by
  simp [actor.system_terminate_decision.SystemTerminateDecision.decide]

/- Informal: when `exitProcess = false`, `decide` never chooses a process-exit branch. -/
theorem exit_off_never_exits (terminateActorSystem runningShutdownHook : Bool) :
    ∃ d,
      actor.system_terminate_decision.SystemTerminateDecision.decide
        terminateActorSystem false runningShutdownHook = ok d ∧
      exitsProcess (absDecision d) = false := by
  cases terminateActorSystem <;> cases runningShutdownHook <;>
    simp [actor.system_terminate_decision.SystemTerminateDecision.decide,
      actor.system_terminate_decision.SystemTerminateDecision.should_exit_now,
      absDecision, exitsProcess]

/- Informal: `terminatesSystem` holds iff `terminateActorSystem = true`. -/
theorem terminate_flag_governs_termination
    (terminateActorSystem exitProcess runningShutdownHook : Bool) :
    ∃ d,
      actor.system_terminate_decision.SystemTerminateDecision.decide
        terminateActorSystem exitProcess runningShutdownHook = ok d ∧
      terminatesSystem (absDecision d) = terminateActorSystem := by
  cases terminateActorSystem <;> cases exitProcess <;> cases runningShutdownHook <;>
    simp [actor.system_terminate_decision.SystemTerminateDecision.decide,
      actor.system_terminate_decision.SystemTerminateDecision.should_exit_now,
      absDecision, terminatesSystem]

/- Informal: refutes `runCustomBugExitsWhenOff` (exiting when `exitProcess = false`). -/
theorem refutes_mutant_exits_when_off :
    ¬ (∀ terminateActorSystem runningShutdownHook : Bool,
      exitsProcess (decideSystemTerminate terminateActorSystem false runningShutdownHook) = true) := by
  intro h
  have hFalse := h true false
  simp [decideSystemTerminate, shouldExitNow, exitsProcess] at hFalse

/- Informal: refutes `runCustomBugExitsDuringHook` (exiting while `runningShutdownHook = true`). -/
theorem refutes_mutant_exits_during_hook :
    ¬ (∀ terminateActorSystem exitProcess : Bool,
      exitsProcess (decideSystemTerminate terminateActorSystem exitProcess true) = true) := by
  intro h
  have hFalse := h true true
  simp [decideSystemTerminate, shouldExitNow, exitsProcess] at hFalse

/- Informal: `runs_shutdown` holds exactly when `Spec.runsShutdown` does, for every Boolean pair. -/
theorem runs_shutdown_refines (runByTerminate aborting : Bool) :
    ∃ runs,
      actor.system_terminate_decision.SystemTerminateDecision.runs_shutdown
        runByTerminate aborting = ok runs ∧
      (runs = true ↔ runsShutdown runByTerminate aborting) := by
  cases runByTerminate <;> cases aborting <;>
    simp [actor.system_terminate_decision.SystemTerminateDecision.runs_shutdown, runsShutdown]

/- Informal: a system that aborts never runs its shutdown, whatever the settings say
(`ActorSystem.scala:1156-1165`). -/
theorem abort_never_runs_shutdown (runByTerminate : Bool) :
    actor.system_terminate_decision.SystemTerminateDecision.runs_shutdown
      runByTerminate true = ok false := by
  cases runByTerminate <;>
    simp [actor.system_terminate_decision.SystemTerminateDecision.runs_shutdown]

/- Informal: without an abort the setting alone decides (`ActorSystem.scala:1120-1135`). -/
theorem terminate_runs_shutdown_iff_on (runByTerminate : Bool) :
    actor.system_terminate_decision.SystemTerminateDecision.runs_shutdown
      runByTerminate false = ok runByTerminate := by
  cases runByTerminate <;>
    simp [actor.system_terminate_decision.SystemTerminateDecision.runs_shutdown]

end SystemTerminateDecision.Proofs

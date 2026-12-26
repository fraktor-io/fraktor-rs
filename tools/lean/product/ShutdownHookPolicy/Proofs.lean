import RestartHistory.Funs
import ShutdownHookPolicy.Spec

/-! Proofs of `ShutdownHookPolicy::{should_register_system_hook, should_admit_user_hook,
should_cleanup_system_hook}` in
`crates/actor/kernel-domain/src/actor/shutdown_hook_policy.rs` (#390).

Source of specification (Quint master):
`crates/actor/kernel/specs/interface/coordinated_shutdown_system_contract.qnt`:
* `shouldRegisterSystemHook(jvmShutdownHooks, runByShutdownHook)` and `invariant`
  (`system.systemHookRegistered == shouldRegisterSystemHook(system.jvmShutdownHooks, system.runByShutdownHook)`)
* `shouldAdmitUserHook(shutdownStarted, hasShutdownHooks)` in `addUserHook` and `reenterAddUserHook`
* `shouldCleanupSystemHook(runningJvmHook, hasSystemHook)`
* Negative controls:
  - `initBugRegistersSystemHookWhenJvmHooksOff` (`mutantIgnoresJvmShutdownHooks`)
  - admitting user hook after shutdown start (`mutantAdmitsUserHookAfterStart`)
  - cancelling system hook while `runningJvmHook = true` (`mutantCleansUpWhileRunningJvmHook`)

Informal argument:
1. Each Rust predicate branches exhaustively on its two boolean inputs and returns `ok _`,
   giving totality and determinism.
2. Case analysis on the two booleans proves exact equivalence between the Aeneas-extracted
   Rust functions and the Quint pure definitions.
3. Concrete counterexample tuples refute each negative-control mutant.
-/

namespace ShutdownHookPolicy.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain ShutdownHookPolicy.Spec
open actor.shutdown_hook_policy

/-- Exact correspondence between Rust `ShutdownHookPolicy::should_register_system_hook` and
Quint `coordinated_shutdown_system::shouldRegisterSystemHook`. -/
theorem should_register_system_hook_refines (jvmShutdownHooks runByShutdownHook : Bool) :
    ShutdownHookPolicy.should_register_system_hook jvmShutdownHooks runByShutdownHook =
      ok (shouldRegisterSystemHook jvmShutdownHooks runByShutdownHook) := by
  cases jvmShutdownHooks <;> cases runByShutdownHook <;> rfl

/-- Exact correspondence between Rust `ShutdownHookPolicy::should_admit_user_hook` and
Quint `coordinated_shutdown_system::shouldAdmitUserHook`. -/
theorem should_admit_user_hook_refines (shutdownStarted hasShutdownHooks : Bool) :
    ShutdownHookPolicy.should_admit_user_hook shutdownStarted hasShutdownHooks =
      ok (shouldAdmitUserHook shutdownStarted hasShutdownHooks) := by
  cases shutdownStarted <;> cases hasShutdownHooks <;> rfl

/-- Exact correspondence between Rust `ShutdownHookPolicy::should_cleanup_system_hook` and
Quint `coordinated_shutdown_system::shouldCleanupSystemHook`. -/
theorem should_cleanup_system_hook_refines (runningJvmHook hasSystemHook : Bool) :
    ShutdownHookPolicy.should_cleanup_system_hook runningJvmHook hasSystemHook =
      ok (shouldCleanupSystemHook runningJvmHook hasSystemHook) := by
  cases runningJvmHook <;> cases hasSystemHook <;> rfl

/-- System hook registration requires both `jvmShutdownHooks` and `runByShutdownHook`. -/
theorem register_system_hook_iff_both_enabled (jvmShutdownHooks runByShutdownHook : Bool) :
    ShutdownHookPolicy.should_register_system_hook jvmShutdownHooks runByShutdownHook = ok true ↔
      jvmShutdownHooks = true ∧ runByShutdownHook = true := by
  cases jvmShutdownHooks <;> cases runByShutdownHook <;>
    simp [ShutdownHookPolicy.should_register_system_hook]

/-- User hook admission is always refused once coordinated shutdown has started. -/
theorem admit_user_hook_refuses_when_started (hasShutdownHooks : Bool) :
    ShutdownHookPolicy.should_admit_user_hook true hasShutdownHooks = ok false := by
  cases hasShutdownHooks <;> rfl

/-- User hook admission is always refused when no `ShutdownHooks` registry is supplied. -/
theorem admit_user_hook_refuses_without_registry (shutdownStarted : Bool) :
    ShutdownHookPolicy.should_admit_user_hook shutdownStarted false = ok false := by
  cases shutdownStarted <;> rfl

/-- System hook cleanup is skipped while a process shutdown hook is actively running. -/
theorem cleanup_system_hook_skipped_while_running (hasSystemHook : Bool) :
    ShutdownHookPolicy.should_cleanup_system_hook true hasSystemHook = ok false := by
  cases hasSystemHook <;> rfl

/-- Negative-control refutation: ignoring `jvmShutdownHooks` disagrees on `(false, true)`. -/
theorem refutes_mutant_ignores_jvm_shutdown_hooks :
    ShutdownHookPolicy.should_register_system_hook false true ≠
      ok (mutantIgnoresJvmShutdownHooks false true) := by
  simp [ShutdownHookPolicy.should_register_system_hook, mutantIgnoresJvmShutdownHooks]

/-- Negative-control refutation: admitting a user hook after start disagrees on `(true, true)`. -/
theorem refutes_mutant_admits_user_hook_after_start :
    ShutdownHookPolicy.should_admit_user_hook true true ≠
      ok (mutantAdmitsUserHookAfterStart true true) := by
  simp [ShutdownHookPolicy.should_admit_user_hook, mutantAdmitsUserHookAfterStart]

/-- Negative-control refutation: cleaning up while running a JVM hook disagrees on `(true, true)`. -/
theorem refutes_mutant_cleans_up_while_running_jvm_hook :
    ShutdownHookPolicy.should_cleanup_system_hook true true ≠
      ok (mutantCleansUpWhileRunningJvmHook true true) := by
  simp [ShutdownHookPolicy.should_cleanup_system_hook, mutantCleansUpWhileRunningJvmHook]

end ShutdownHookPolicy.Proofs

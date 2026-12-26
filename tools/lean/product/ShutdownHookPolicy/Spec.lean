/-! Specification of `ShutdownHookPolicy` translated directly from
`crates/actor/kernel/specs/interface/coordinated_shutdown_system_contract.qnt` (#390):

* `shouldRegisterSystemHook(jvmShutdownHooks, runByShutdownHook)`
* `shouldAdmitUserHook(shutdownStarted, hasShutdownHooks)`
* `shouldCleanupSystemHook(runningJvmHook, hasSystemHook)`
* Negative-control mutants refuting broken gating/admission/cleanup rules.
-/

namespace ShutdownHookPolicy.Spec

/-- Direct translation of `coordinated_shutdown_system::shouldRegisterSystemHook`. -/
def shouldRegisterSystemHook (jvmShutdownHooks runByShutdownHook : Bool) : Bool :=
  jvmShutdownHooks && runByShutdownHook

/-- Direct translation of `coordinated_shutdown_system::shouldAdmitUserHook`. -/
def shouldAdmitUserHook (shutdownStarted hasShutdownHooks : Bool) : Bool :=
  (!shutdownStarted) && hasShutdownHooks

/-- Direct translation of `coordinated_shutdown_system::shouldCleanupSystemHook`. -/
def shouldCleanupSystemHook (runningJvmHook hasSystemHook : Bool) : Bool :=
  (!runningJvmHook) && hasSystemHook

/-- Negative-control mutant 1: ignores `jvmShutdownHooks` (mirrors `initBugRegistersSystemHookWhenJvmHooksOff`). -/
def mutantIgnoresJvmShutdownHooks (_jvmShutdownHooks runByShutdownHook : Bool) : Bool :=
  runByShutdownHook

/-- Negative-control mutant 2: admits a user hook even after shutdown has started. -/
def mutantAdmitsUserHookAfterStart (_shutdownStarted hasShutdownHooks : Bool) : Bool :=
  hasShutdownHooks

/-- Negative-control mutant 3: cancels the system hook even while a process shutdown hook is running. -/
def mutantCleansUpWhileRunningJvmHook (_runningJvmHook hasSystemHook : Bool) : Bool :=
  hasSystemHook

end ShutdownHookPolicy.Spec

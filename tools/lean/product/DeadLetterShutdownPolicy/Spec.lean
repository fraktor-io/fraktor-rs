/-! Specification of `DeadLetterShutdownPolicy`, translated from
`crates/actor/kernel/specs/interface/dead_letters_during_shutdown_contract.qnt`:

* `Shutdown`
* `suppressedDuringShutdown(logDuringShutdown, shutdown)`
* `stopsListenerFirst(logDuringShutdown)`
* the negative controls `mutantLogsWhileTerminating`, `mutantSilentInEveryShutdown`,
  `mutantStopsTheLoggingListener`, and `mutantKeepsTheListener`
-/

namespace DeadLetterShutdownPolicy.Spec

/-- `Shutdown` of the contract (`DeadLetterListener.scala:186-197`): no coordinated shutdown has
started, or one has whose reason does or does not terminate the system. -/
inductive Shutdown where
  | notStarted
  | started (terminates : Bool)
  deriving DecidableEq

/-- `suppressedDuringShutdown` of the contract (`DeadLetterListener.scala:174-197`). -/
def suppressedDuringShutdown (logDuringShutdown : Bool) : Shutdown → Bool
  | .notStarted => false
  | .started terminates => terminates && !logDuringShutdown

/-- `stopsListenerFirst` of the contract (`ActorSystem.scala:1143-1148`). -/
def stopsListenerFirst (logDuringShutdown : Bool) : Bool :=
  !logDuringShutdown

/-- How the Rust rule is given a `Shutdown`: `None` while none has started. -/
def Shutdown.toOption : Shutdown → Option Bool
  | .notStarted => none
  | .started terminates => some terminates

/-- `mutantLogsWhileTerminating` of the contract: no shutdown silences the listener. -/
def mutantLogsWhileTerminating (_logDuringShutdown : Bool) (_shutdown : Shutdown) : Bool :=
  false

/-- `mutantSilentInEveryShutdown` of the contract: every started run silences the listener. -/
def mutantSilentInEveryShutdown (logDuringShutdown : Bool) : Shutdown → Bool
  | .notStarted => false
  | .started _ => !logDuringShutdown

/-- `mutantStopsTheLoggingListener` of the contract: the end always stops the listener first. -/
def mutantStopsTheLoggingListener (_logDuringShutdown : Bool) : Bool :=
  true

/-- `mutantKeepsTheListener` of the contract: the end never stops the listener first. -/
def mutantKeepsTheListener (_logDuringShutdown : Bool) : Bool :=
  false

end DeadLetterShutdownPolicy.Spec

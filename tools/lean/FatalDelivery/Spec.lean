import HeavyQueueGuard
/-
The fatal delivery state transition table translated from the Quint model
`crates/fraktor-actor/specs/parallel_executor_lifecycle.qnt` (#1224, #2179).

What is translated:

| `parallel_executor_lifecycle.qnt` | here |
|---|---|
| `FATAL_IDLE` .. `FATAL_SHUTDOWN_REQUESTED` | `State` |
| `fatalRecordEscape` | `recordEscape` |
| `fatalBeginHandling` | `beginHandling` |
| `fatalRequestShutdown` | `requestShutdown` |
| `fatalBeginShutdown` | `beginShutdown` |
| `fatalFinish` | `finish` |
-/

namespace FatalDelivery.Spec

/-- The four fatal delivery states in `parallel_executor_lifecycle.qnt`. -/
inductive State where
  | idle
  | escaped
  | handling
  | shutdownRequested
  deriving DecidableEq, Repr

/-- `fatalRecordEscape`: captures only the first escape from `idle`. -/
def recordEscape : State → State × Bool
  | .idle => (.escaped, true)
  | s => (s, false)

/-- `fatalBeginHandling`: enters `handling` only from `escaped` (no double handling). -/
def beginHandling : State → State × Bool
  | .escaped => (.handling, true)
  | s => (s, false)

/-- `fatalRequestShutdown`: transitions from `handling` to `shutdownRequested`. -/
def requestShutdown : State → State × Bool
  | .handling => (.shutdownRequested, true)
  | s => (s, false)

/-- `fatalBeginShutdown`: re-enters `handling` from `shutdownRequested`. -/
def beginShutdown : State → State × Bool
  | .shutdownRequested => (.handling, true)
  | s => (s, false)

/-- `fatalFinish`: completes handling and returns to `idle`. -/
def finish : State → State × Bool
  | .handling => (.idle, true)
  | s => (s, false)

/-- Whether shutdown is currently requested. -/
def isShutdownRequested : State → Bool
  | .shutdownRequested => true
  | _ => false

end FatalDelivery.Spec

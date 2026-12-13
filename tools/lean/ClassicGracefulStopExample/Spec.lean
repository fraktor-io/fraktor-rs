import HeavyQueueGuard

namespace ClassicGracefulStopExample

/-- The coordinator's behavior: `receive`, then `shutting_down`, then stopped. -/
inductive Phase
  | running
  | shuttingDown
  | stopped
  deriving DecidableEq

/-- The actor a `Terminated` names: the watched worker, or any other actor. -/
inductive Target
  | worker
  | other
  deriving DecidableEq

def forwards (phase : Phase) : Bool :=
  decide (phase = .running)

def refuses (phase : Phase) : Bool :=
  decide (phase = .shuttingDown)

def stopsOn (phase : Phase) (target : Target) : Bool :=
  decide (phase = .shuttingDown ∧ target = .worker)

def afterShutdown : Phase → Phase
  | .running => .shuttingDown
  | phase => phase

end ClassicGracefulStopExample

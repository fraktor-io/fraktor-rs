import HeavyQueueGuard

namespace TypedTimerExamples

/-- The Buncher starts a timer for the first item and tests the size on later items. -/
def flushOnAdd (pending limit : Nat) : Bool :=
  decide (pending > 0 ∧ pending + 1 = limit)

/-- TailChopping advances from primary to backup to terminal timeout. -/
inductive LookupPhase
  | primary
  | backup
  | stopped
  deriving DecidableEq

def afterDeadline : LookupPhase → LookupPhase
  | .primary => .backup
  | .backup => .stopped
  | .stopped => .stopped

def acceptsReply (phase : LookupPhase) : Bool :=
  decide (phase ≠ .stopped)

/-- The limiter has room for two waiting requests and serves the oldest first. -/
def queueFull (length : Nat) : Bool :=
  decide (length = 2)

def refill {α : Type} : List α → List α × List α
  | [] => ([], [])
  | head :: tail => ([head], tail)

end TypedTimerExamples

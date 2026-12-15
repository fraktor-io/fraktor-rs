import HeavyQueueGuard

namespace ClassicPipeToExample

/-- A slot is true when it holds a live adapter. -/
def occupied : List Bool → Nat
  | [] => 0
  | true :: rest => (occupied rest).succ
  | false :: rest => occupied rest

/-- The repository scans for the first vacant slot. -/
def hasVacancy : List Bool → Bool
  | [] => false
  | true :: rest => hasVacancy rest
  | false :: _ => true

/-- Quint update returns the next pending count and whether it rejected the request. -/
def update (pending : Nat) : Nat × Bool :=
  if pending = 10 then (pending, true) else (pending + 1, false)

inductive Event where
  | failed
  | saved
  | unexpected
  deriving DecidableEq

/-- Quint classify checks the failure cause before the unit acknowledgement. -/
def classify (hasCause isUnit : Bool) : Event :=
  if hasCause then .failed else if isUnit then .saved else .unexpected

def complete (pending : Nat) (hasCause isUnit : Bool) : Nat × Event :=
  (pending - 1, classify hasCause isUnit)

/-- Generations distinguish the old ask and the current owner of its reused slot. -/
def completeOld (pending old generation : Nat) : Nat × Bool :=
  if old = generation then (pending - 1, true) else (pending, false)

end ClassicPipeToExample

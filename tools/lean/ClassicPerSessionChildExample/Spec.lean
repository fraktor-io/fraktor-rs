import HeavyQueueGuard

namespace ClassicPerSessionChildExample

structure Session where
  keys : Bool
  wallet : Bool
  done : Bool

inductive Reply
  | keys
  | wallet

def empty : Session := ⟨false, false, false⟩

/-- Presence of the two fields required to construct ReadyToLeaveHome. -/
def ready (keys wallet : Bool) : Bool := keys && wallet

def collect (s : Session) (reply : Reply) : Session :=
  if s.done then s else
    match reply with
    | .keys => ⟨true, s.wallet, ready true s.wallet⟩
    | .wallet => ⟨s.keys, true, ready s.keys true⟩

def complete (s : Session) : Prop :=
  s.done = (s.keys && s.wallet)

end ClassicPerSessionChildExample

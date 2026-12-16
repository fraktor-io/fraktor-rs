namespace ClassicPerSessionChildExample

/-- Quint's keys and wallet flags are the presence of the latest payload of each kind. -/
structure Session where
  keys : Option String
  wallet : Option String
  done : Bool

inductive Reply
  | keys (value : String)
  | wallet (value : String)

def empty : Session := ⟨none, none, false⟩

/-- Session::ready_to_leave returns (who, keys, wallet) without sending or stopping. -/
def ready (who : String) (s : Session) : Option (String × String × String) :=
  match s.keys, s.wallet with
  | some k, some w => some (who, k, w)
  | _, _ => none

def collect (s : Session) (reply : Reply) : Session :=
  if s.done then s else
    match reply with
    | .keys k => ⟨some k, s.wallet, s.wallet.isSome⟩
    | .wallet w => ⟨s.keys, some w, s.keys.isSome⟩

def complete (s : Session) : Prop :=
  s.done = (s.keys.isSome && s.wallet.isSome)

end ClassicPerSessionChildExample

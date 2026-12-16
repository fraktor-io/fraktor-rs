namespace ClassicAggregatorExample

inductive State where
  | collecting (received : Nat)
  | stopped

inductive Event where
  | quote
  | timeout

/-- A timeout is the tick that delivers ReceiveTimeout. Each output records
the number of quotes in one aggregate, including zero for an empty result. -/
def receive (expected : Nat) : State → Event → State × List Nat
  | .stopped, _ => (.stopped, [])
  | .collecting n, .timeout => (.stopped, [n])
  | .collecting n, .quote =>
    if n + 1 = expected then (.stopped, [n + 1]) else (.collecting (n + 1), [])

def results (expected : Nat) (state : State) : List Event → List Nat
  | [] => []
  | event :: rest =>
    let next := receive expected state event
    next.2 ++ results expected next.1 rest

end ClassicAggregatorExample

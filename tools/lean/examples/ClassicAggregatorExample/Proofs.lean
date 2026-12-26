import ClassicAggregatorExample.Spec

/-! Source: `crates/actor/kernel/specs/boundary/classic_aggregator_example_boundary.qnt`.
Project `quote` and the timeout branch of `tick` onto the count checked by
`Aggregator::receive` in `examples/src/classic_aggregator/aggregator.rs`.
For `completeOrIdle`, compare the count after appending. Both completion paths
stop the actor. For `onlyOnce`, induct on remaining events: stopped actors
stay silent, and a nonfinal quote leaves the same bound for the tail. -/

namespace ClassicAggregatorExample

theorem waitForMore (expected n : Nat) (below : n + 1 < expected) :
    receive expected (.collecting n) .quote = (.collecting (n + 1), []) := by
  simp [receive, Nat.ne_of_lt below]

theorem zeroExpected (n : Nat) :
    receive 0 (.collecting n) .quote = (.collecting (n + 1), []) := by
  simp [receive]

theorem stoppedSilent (expected : Nat) (events : List Event) :
    results expected .stopped events = [] := by
  induction events with
  | nil => rfl
  | cons event rest ih => simp [results, receive, ih]

theorem completeOnce (expected n : Nat) (full : n + 1 = expected) (rest : List Event) :
    results expected (.collecting n) (.quote :: rest) = [expected] := by
  simp [results, receive, full, stoppedSilent]

theorem timeoutOnce (expected n : Nat) (rest : List Event) :
    results expected (.collecting n) (.timeout :: rest) = [n] := by
  simp [results, receive, stoppedSilent]

theorem onlyOnce (expected n : Nat) (events : List Event) :
    (results expected (.collecting n) events).length ≤ 1 := by
  induction events generalizing n with
  | nil => exact Nat.zero_le 1
  | cons event rest ih =>
    cases event with
    | timeout => simp [timeoutOnce]
    | quote =>
      by_cases full : n + 1 = expected
      · simp [completeOnce expected n full rest]
      · simpa [results, receive, full] using ih (n + 1)

end ClassicAggregatorExample

import HeavyQueueGuard
/-
The restart permission, translated from the Quint model
`crates/fraktor-actor/specs/restart_permission.qnt` (#1687), which is checked by Quint Verify
and replayed against the Rust code by
`crates/fraktor-actor-kernel/src/kernel/supervision/restart_permission_mbt_test.rs`.
The model names the lines of Pekko v2.0.0
`actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala` it follows (47-50, 56-62,
64-86).

What is translated:

| `restart_permission.qnt`                          | here                         |
|---------------------------------------------------|------------------------------|
| `maxNrOfRetriesCount`, `restartTimeWindowStartNanos` | `Stats`                   |
| `openedStart`                                     | the `opened` of `retriesInWindowOkay` |
| `requestWith("none", retries, window)`            | `requestRestartPermission`   |
| the encoding `-1` for an omitted limit or window  | `none`                       |
| the invariants `belowOneDenies` ... `expiredWindowReopens` | the `Prop`s below   |

The model's integers are natural numbers here, since a count, a limit, a window and the
monotonic clock are never negative; the subtraction of line 77 stays an `Int`.
-/

namespace RestartHistory.Spec

/-- The state variables of the model. A window start of `0` means that no window is open. -/
structure Stats where
  maxNrOfRetriesCount : Nat
  restartTimeWindowStartNanos : Nat
  deriving DecidableEq, Repr

/-- The window branch of `requestWith("none", ...)`, with the limit already defaulted to one
(`windowLimit`). -/
def retriesInWindowOkay (s : Stats) (retries window now : Nat) : Bool × Stats :=
  let retriesDone := s.maxNrOfRetriesCount + 1
  let opened := if s.restartTimeWindowStartNanos = 0 then now else s.restartTimeWindowStartNanos
  if ((now : Int) - (opened : Int)) ≤ (window : Int) then
    (decide (retriesDone ≤ retries), { maxNrOfRetriesCount := retriesDone, restartTimeWindowStartNanos := opened })
  else
    (true, { maxNrOfRetriesCount := 1, restartTimeWindowStartNanos := now })

/-- `requestWith("none", retries, window)`: the answer and the state after it. -/
def requestRestartPermission (s : Stats) (retries window : Option Nat) (now : Nat) : Bool × Stats :=
  match retries, window with
  | some r, _ =>
    if r < 1 then (false, s)
    else match window with
      | none =>
        let c := s.maxNrOfRetriesCount + 1
        (decide (c ≤ r), { s with maxNrOfRetriesCount := c })
      | some w => retriesInWindowOkay s r w now
  | none, some w => retriesInWindowOkay s 1 w now
  | none, none => (true, s)

/-! The invariants of the model, about one request from `s` that answered `p` and left `s'`. -/

/-- `belowOneDenies`. -/
def BelowOneDenies (retries : Option Nat) (s : Stats) (p : Bool) (s' : Stats) : Prop :=
  (∃ r, retries = some r ∧ r < 1) → p = false ∧ s' = s

/-- `noLimitNoWindowPermits`. -/
def NoLimitNoWindowPermits (retries window : Option Nat) (s : Stats) (p : Bool) (s' : Stats) : Prop :=
  retries = none → window = none → p = true ∧ s' = s

/-- `plainCountsEveryRequest`. -/
def PlainCountsEveryRequest (retries window : Option Nat) (s : Stats) (p : Bool) (s' : Stats) : Prop :=
  ∀ r, retries = some r → 1 ≤ r → window = none →
    s'.maxNrOfRetriesCount = s.maxNrOfRetriesCount + 1 ∧
    p = decide (s'.maxNrOfRetriesCount ≤ r) ∧
    s'.restartTimeWindowStartNanos = s.restartTimeWindowStartNanos

/-- The limit a request with a window reads: the given one, or one when it is omitted. -/
def windowLimit (retries : Option Nat) : Nat := retries.getD 1

/-- `insideWindowCounts`. -/
def InsideWindowCounts (retries window : Option Nat) (now : Nat) (s : Stats) (p : Bool) (s' : Stats) :
    Prop :=
  ∀ w, window = some w → (∀ r, retries = some r → 1 ≤ r) →
    (s.restartTimeWindowStartNanos = 0 ∨ ((now : Int) - s.restartTimeWindowStartNanos ≤ w)) →
    s'.maxNrOfRetriesCount = s.maxNrOfRetriesCount + 1 ∧
    p = decide (s'.maxNrOfRetriesCount ≤ windowLimit retries) ∧
    s'.restartTimeWindowStartNanos =
      (if s.restartTimeWindowStartNanos = 0 then now else s.restartTimeWindowStartNanos)

/-- `expiredWindowReopens`. -/
def ExpiredWindowReopens (retries window : Option Nat) (now : Nat) (s : Stats) (p : Bool) (s' : Stats) :
    Prop :=
  ∀ w, window = some w → (∀ r, retries = some r → 1 ≤ r) →
    s.restartTimeWindowStartNanos ≠ 0 → (w : Int) < (now : Int) - s.restartTimeWindowStartNanos →
    p = true ∧ s'.maxNrOfRetriesCount = 1 ∧ s'.restartTimeWindowStartNanos = now

end RestartHistory.Spec

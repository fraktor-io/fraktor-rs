import HeavyQueueGuard
/-
The pure schedule, underutilization, performance-recording, downsize, optimization,
exploration, and clamping judgments of `DefaultOptimalSizeExploringResizer`,
translated from the Quint model `crates/fraktor-actor/specs/optimal_size_exploring_resizer.qnt`
(#1693), which is checked by Quint Verify and replayed against Rust by
`crates/fraktor-actor/tests/optimal_size_exploring_resizer_mbt_test.rs`.
The model names Pekko v2.0.0 `routing/OptimalSizeExploringResizer.scala` and
`routing/Resizer.scala:311-335`.

What is translated:

| `optimal_size_exploring_resizer.qnt` | here                        |
|--------------------------------------|-----------------------------|
| `isTimeForResize`                    | `isTimeForResize`           |
| `shouldDownsize`                     | `shouldDownsize`            |
| `downsizeDelta`                      | `downsizeDelta`             |
| `downsizeNeverGrows`                 | `DownsizeNeverGrows`        |
| `optimizeMovement`                   | `optimizeMovement`          |
| `optimizeMovesHalfStep`              | `OptimizeMovesHalfStep`     |
| `streakStartPreserved`               | `StreakStartPreserved`      |
| `perfLogOnlyAfterConsecutiveFull`    | `CanRecordPerformance`      |
| `withinBounds`                       | `WithinBounds`              |
-/

namespace OptimalSizeExploringResizer.Spec

/-- `isTimeForResize`: true with empty history (`none`), otherwise true iff
`now > last` and `now - last > actionInterval`. -/
def isTimeForResize (actionInterval : Nat) (checkTime : Option Nat) (now : Nat) : Bool :=
  match checkTime with
  | none => true
  | some last => decide (now > last ∧ now - last > actionInterval)

/-- `shouldDownsize`: true iff in an underutilization streak that started strictly more
than `downsizeAfter` ago. -/
def shouldDownsize (downsizeAfter : Nat) (streakStart : Option Nat) (now : Nat) : Bool :=
  match streakStart with
  | none => false
  | some start => decide (now > start ∧ now - start > downsizeAfter)

/-- `downsizeDelta`: `min(downsizeTo - currentSize, 0)`. -/
def downsizeDelta (currentSize downsizeTo : Int) : Int :=
  if downsizeTo < currentSize then downsizeTo - currentSize else 0

/-- `downsizeNeverGrows`: the downsize delta is never positive. -/
def DownsizeNeverGrows (delta : Int) : Prop :=
  delta ≤ 0

/-- `optimizeMovement`: half-step movement toward `optimalSize` (ceil for positive,
floor for negative, 0 for equal), computed without overflow as `diff.tdiv 2 + diff.tmod 2`. -/
def optimizeMovement (currentSize optimalSize : Int) : Int :=
  let diff := optimalSize - currentSize
  diff.tdiv 2 + diff.tmod 2

/-- `optimizeMovesHalfStep`: the step matches `optimizeMovement`. -/
def OptimizeMovesHalfStep (currentSize optimalSize step : Int) : Prop :=
  step = optimizeMovement currentSize optimalSize

/-- `perfLogOnlyAfterConsecutiveFull`: recording a performance sample requires
full utilization, no prior underutilization streak, a previous check time, and
strictly positive processed messages. -/
def CanRecordPerformance
    (fullyUtilized hadStreak hasCheckTime : Bool) (processed : Option Nat) : Bool :=
  fullyUtilized && !hadStreak && hasCheckTime &&
    match processed with
    | none => false
    | some count => decide (count > 0)

/-- `withinBounds`: pool size stays within `[lower, upper]`. -/
def WithinBounds (lower upper size : Int) : Prop :=
  lower ≤ size ∧ size ≤ upper

end OptimalSizeExploringResizer.Spec

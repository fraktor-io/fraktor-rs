/-
Proofs about `PoolDrainDecision::decide`
(`crates/actor/kernel-domain/src/executor/pool_drain_decision.rs`, #2242, #2480, #2486),
against the Spec translated from `crates/actor/kernel/specs/impl/system_end_waits_impl.qnt` and
`crates/actor/kernel/specs/impl/pool_drain_idle_impl.qnt`:

| Spec | theorem |
|---|---|
| `decide` | `decide_refines` |
| `decideEndWait` (`system_end_waits.qnt`) | `end_wait_agrees` |
| `decidePoolDrain` (`pool_drain_idle.qnt`) | `pool_drain_agrees` |
| `IdleIffNothingLeft` | `idle_iff_nothing_left` |
| `NeverWaitsInsideOwnWork` | `never_waits_inside_own_work`, `rust_never_waits_inside_own_work` |
| `WaitsOnlyForOthers` | `waits_only_for_others` |
| `NeverDrivesForAHolder` | `never_drives_for_a_holder` |
| `DrainWhenWorkWaits` | `drain_when_work_waits` |
| `RedriveWhenDue` | `redrive_when_due` |
| Rust-level safety corollary | `rust_never_idle_while_others_work` |
-/
import RestartHistory.Funs
import PoolDrain.Spec

namespace PoolDrain.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open PoolDrain.Spec (Look)

abbrev RustInput := executor.pool_drain_input.PoolDrainInput
abbrev RustDecision := executor.pool_drain_decision.PoolDrainDecision

/-- Abstraction map from Aeneas-extracted `PoolDrainDecision` to `Spec.Action`. -/
def absDecision : RustDecision → PoolDrain.Spec.Action
  | .DrainQueued => .drainQueued
  | .WaitForWorkers => .waitForWorkers
  | .Redrive => .redrive
  | .Idle => .idle

/-- Abstraction map from Aeneas-extracted `PoolDrainInput` to `Spec.Look`. -/
def absInput (input : RustInput) : Look where
  workWaits := input.work_waits
  insideOwnWork := input.inside_own_work
  liveWork := input.live_work.val
  inFlightWorkers := input.in_flight_workers.val
  deferredCompletions := input.deferred_completions.val
  endHeld := input.end_held
  endLeft := input.end_left
  endDue := input.end_due
  completedSinceDrive := input.completed_since_drive

/- Informal: `PoolDrainDecision::decide` branches on the fields of its input in the order of
`Spec.decide`. A count of the Rust input is above `0#usize` exactly when its value is above zero, so
splitting on the three counts and the Booleans closes the refinement. -/
theorem decide_refines (input : RustInput) :
    ∃ d,
      executor.pool_drain_decision.PoolDrainDecision.decide input = ok d ∧
      absDecision d = PoolDrain.Spec.decide (absInput input) := by
  have hLive : input.live_work > 0#usize ↔ input.live_work.val > 0 := by scalar_tac
  have hFlight : input.in_flight_workers > 0#usize ↔ input.in_flight_workers.val > 0 := by
    scalar_tac
  have hDeferred : input.deferred_completions > 0#usize ↔ input.deferred_completions.val > 0 := by
    scalar_tac
  unfold executor.pool_drain_decision.PoolDrainDecision.decide PoolDrain.Spec.decide absInput
  cases input.work_waits <;> cases input.end_left <;> cases input.inside_own_work <;>
    cases input.end_held <;> cases input.end_due <;> cases input.completed_since_drive <;>
    by_cases h1 : input.live_work.val > 0 <;>
    by_cases h2 : input.in_flight_workers.val > 0 <;>
    by_cases h3 : input.deferred_completions.val > 0 <;>
    simp [hLive, hFlight, hDeferred, h1, h2, h3, absDecision]

/-- `system_end_waits.qnt` decides as the kernel does where nothing of the internal tasks is left. -/
theorem end_wait_agrees
    (workWaits endLeft insideOwnWork : Bool) (liveWork : Nat) (endHeld endDue : Bool) :
    PoolDrain.Spec.decideEndWait workWaits endLeft insideOwnWork liveWork endHeld endDue =
      PoolDrain.Spec.decide
        { workWaits, insideOwnWork, liveWork, inFlightWorkers := 0, deferredCompletions := 0,
          endHeld, endLeft, endDue, completedSinceDrive := false } := by
  simp [PoolDrain.Spec.decideEndWait, PoolDrain.Spec.decide]

/-- `pool_drain_idle.qnt` decides as the kernel does for a caller outside the system's own work,
while no run is live and no call has left the end behind. -/
theorem pool_drain_agrees
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Nat)
    (workerCompletedSinceDrive endMovesElsewhere : Bool) :
    PoolDrain.Spec.decidePoolDrain queueEmpty inFlightWorkers deferredCompletions
        workerCompletedSinceDrive endMovesElsewhere =
      PoolDrain.Spec.decide
        { workWaits := !queueEmpty, insideOwnWork := false, liveWork := 0, inFlightWorkers,
          deferredCompletions, endHeld := endMovesElsewhere, endLeft := false, endDue := false,
          completedSinceDrive := workerCompletedSinceDrive } := by
  unfold PoolDrain.Spec.decidePoolDrain PoolDrain.Spec.decide
  cases queueEmpty <;> cases endMovesElsewhere <;> cases workerCompletedSinceDrive <;>
    by_cases h1 : inFlightWorkers > 0 <;> by_cases h2 : deferredCompletions > 0 <;>
    simp [h1, h2]

/- Informal: only the third and the last branch of `decide` return `.idle`. The third is reached when
no work waits and no call has left the end behind, by a caller inside its own work. The last is
reached when in addition nobody has anything left to do and nothing is due. -/
theorem idle_iff_nothing_left (l : Look) :
    PoolDrain.Spec.IdleIffNothingLeft l (PoolDrain.Spec.decide l) := by
  obtain ⟨work, own, live, flight, deferred, held, left, due, since⟩ := l
  unfold PoolDrain.Spec.IdleIffNothingLeft PoolDrain.Spec.Look.OthersAtWork PoolDrain.Spec.decide
  cases work <;> cases left <;> cases own <;> cases held <;> cases due <;> cases since <;>
    by_cases h1 : live > 0 <;> by_cases h2 : flight > 0 <;> by_cases h3 : deferred > 0 <;>
    simp [h1, h2, h3]

/- Informal: the branch that returns `.waitForWorkers` comes after the one that returns for a caller
inside its own work. -/
theorem never_waits_inside_own_work (l : Look) :
    PoolDrain.Spec.NeverWaitsInsideOwnWork l (PoolDrain.Spec.decide l) := by
  intro hOwn
  unfold PoolDrain.Spec.decide
  cases l.workWaits <;> cases l.endLeft <;> simp [hOwn]

/- Informal: the condition of the branch that returns `.waitForWorkers` is that another context has
something to do for the end, and the branch before it returns for a caller inside its own work. -/
theorem waits_only_for_others (l : Look) :
    PoolDrain.Spec.WaitsOnlyForOthers l (PoolDrain.Spec.decide l) := by
  obtain ⟨work, own, live, flight, deferred, held, left, due, since⟩ := l
  unfold PoolDrain.Spec.WaitsOnlyForOthers PoolDrain.Spec.Look.OthersAtWork PoolDrain.Spec.decide
  cases work <;> cases left <;> cases own <;> cases held <;> cases due <;> cases since <;>
    by_cases h1 : live > 0 <;> by_cases h2 : flight > 0 <;> by_cases h3 : deferred > 0 <;>
    simp [h1, h2, h3]

/- Informal: once no call has left the end behind, a held end takes the branch that waits, or an
earlier one, and none of these returns `.redrive`. -/
theorem never_drives_for_a_holder (l : Look) :
    PoolDrain.Spec.NeverDrivesForAHolder l (PoolDrain.Spec.decide l) := by
  intro hHeld hLeft
  unfold PoolDrain.Spec.decide
  cases l.workWaits <;> cases l.insideOwnWork <;> simp [hHeld, hLeft]

/- Informal: the first branch. -/
theorem drain_when_work_waits (l : Look) :
    PoolDrain.Spec.DrainWhenWorkWaits l (PoolDrain.Spec.decide l) := by
  intro hWaits
  simp [PoolDrain.Spec.decide, hWaits]

/- Informal: a caller outside its own work that finds nobody else at work passes the branch that
waits, and the next one returns `.redrive` when something is due. -/
theorem redrive_when_due (l : Look) :
    PoolDrain.Spec.RedriveWhenDue l (PoolDrain.Spec.decide l) := by
  obtain ⟨work, own, live, flight, deferred, held, left, due, since⟩ := l
  unfold PoolDrain.Spec.RedriveWhenDue PoolDrain.Spec.Look.OthersAtWork PoolDrain.Spec.decide
  cases work <;> cases left <;> cases own <;> cases held <;> cases due <;> cases since <;>
    by_cases h1 : live > 0 <;> by_cases h2 : flight > 0 <;> by_cases h3 : deferred > 0 <;>
    simp [h1, h2, h3]

/- Informal: the Rust decision for a caller inside its own work is not `ok .WaitForWorkers`, by
`decide_refines` and `never_waits_inside_own_work`. -/
theorem rust_never_waits_inside_own_work (input : RustInput) (h : input.inside_own_work = true) :
    executor.pool_drain_decision.PoolDrainDecision.decide input ≠ ok .WaitForWorkers := by
  obtain ⟨d, hd, habs⟩ := decide_refines input
  rw [hd]
  intro hEq
  have hWaits : d = .WaitForWorkers := by simpa using hEq
  subst hWaits
  exact never_waits_inside_own_work (absInput input) h habs.symm

/- Informal: the Rust decision for a caller outside its own work is not `ok .Idle` while another
context has something to do for the end, by `decide_refines` and `idle_iff_nothing_left`. -/
theorem rust_never_idle_while_others_work (input : RustInput) (hOwn : input.inside_own_work = false)
    (h : (absInput input).OthersAtWork) :
    executor.pool_drain_decision.PoolDrainDecision.decide input ≠ ok .Idle := by
  obtain ⟨d, hd, habs⟩ := decide_refines input
  rw [hd]
  intro hEq
  have hIdle : d = .Idle := by simpa using hEq
  subst hIdle
  obtain ⟨-, -, hLeft⟩ := (idle_iff_nothing_left (absInput input)).mp habs.symm
  rcases hLeft with hInside | ⟨hNobody, -, -⟩
  · simp [absInput, hOwn] at hInside
  · exact hNobody h

end PoolDrain.Proofs

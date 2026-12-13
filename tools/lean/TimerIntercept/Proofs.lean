import HeavyQueueGuard
import TimerIntercept.Generated

/-! Proofs of the real-system typed timer intercept and generation counter in
`crates/fraktor-actor-typed/src/internal/timer/timer_intercept_decision.rs` and
`crates/fraktor-actor-typed/src/internal/timer/timer_generation.rs` (#1967).

Source of specification (Quint master):
`crates/fraktor-actor-typed/specs/actor_timers_real_system.qnt`:
* `init`: `nextGeneration' = 1`, `active' = Keys.mapBy(_ => 0)` (0 denotes inactive).
* `start`: allocates `nextGeneration`, advances `nextGeneration' = nextGeneration + 1`,
  and retires the previous generation of the key.
* `cancel` / `stop`: clears `active` to `0`.
* `receive`: delivers a `TimerMsg` only when the key's active generation equals
  the message's generation (and in Rust, the message's owner equals the actor's
  timer owner); a single-shot delivery removes the active entry (`active' = 0`),
  while a repeating delivery keeps it.
* `invariant`: `not(staleDelivered)` — no `TimerMsg` of a cancelled, replaced,
  or foreign-owner timer is ever delivered.

Informal argument:
1. `TimerInterceptDecision.decide` checks `msg_owner != expected_owner`,
   `active_generation = 0`, `active_generation != msg_generation`, and `repeat`
   in order. Splitting on those four guards aligns every branch with the Quint
   `receive` specification.
2. `TimerGeneration.initial` sets `next := 1#u64`, and `TimerGeneration.allocate`
   rejects `0#u64` and uses `U64.checked_add self.next 1#u64`, so every
   allocated generation is strictly positive (`>= 1`) and strictly less than
   the subsequent counter value (and overflow returns `none` rather than
   wrapping to `0`).
3. Combining (1) and (2), any `TimerMsg` carrying a strictly older generation
   (e.g. left in the mailbox before `start` replaced the key) or targeting a
   cancelled/stopped slot (`active_generation = 0`) is always `Drop`ped. -/

namespace TimerIntercept.Spec

open Aeneas.Std

/-- Outcome of `actor_timers_real_system.qnt` (`receive`) extended with the
actor-owner check of `TimerSchedulerImpl.interceptTimerMsg`. -/
inductive Out | deliverAndRemove | deliverAndKeep | drop
  deriving DecidableEq, Repr

/-- Specification of `receive` on one key's active generation (`0` = inactive). -/
def receiveDecision (expectedOwner msgOwner : Usize) (activeGen msgGen : U64) (isRepeat : Bool) :
    Out :=
  if msgOwner = expectedOwner ∧ activeGen ≠ 0#u64 ∧ activeGen = msgGen then
    if isRepeat then .deliverAndKeep else .deliverAndRemove
  else
    .drop

/-- Active generation remaining after `receive` (`actor_timers_real_system.qnt`). -/
def nextActive (out : Out) (activeGen : U64) : U64 :=
  match out with
  | .deliverAndRemove => 0#u64
  | .deliverAndKeep => activeGen
  | .drop => activeGen

theorem nextActive_clears_single_shot (activeGen : U64) :
    nextActive .deliverAndRemove activeGen = 0#u64 := rfl

theorem nextActive_keeps_repeating (activeGen : U64) :
    nextActive .deliverAndKeep activeGen = activeGen := rfl

theorem nextActive_preserves_on_drop (activeGen : U64) :
    nextActive .drop activeGen = activeGen := rfl

end TimerIntercept.Spec

namespace TimerIntercept.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed TimerIntercept.Spec
open internal.timer.timer_intercept_decision internal.timer.timer_generation

/-- Maps the Quint-derived specification outcome to the extracted Rust enum. -/
def toRust : Out → TimerInterceptDecision
  | .deliverAndRemove => .DeliverAndRemove
  | .deliverAndKeep => .DeliverAndKeep
  | .drop => .Drop

/-- `TimerInterceptDecision.decide` matches the Quint `receive` specification
for all owners, generations, and repeat modes. -/
theorem decide_matches_spec
    (expectedOwner msgOwner : Usize) (activeGen msgGen : U64) (isRepeat : Bool) :
    TimerInterceptDecision.decide expectedOwner msgOwner activeGen msgGen isRepeat =
      ok (toRust (receiveDecision expectedOwner msgOwner activeGen msgGen isRepeat)) := by
  unfold TimerInterceptDecision.decide receiveDecision
  by_cases hOwner : msgOwner = expectedOwner
  · by_cases hZero : activeGen = 0#u64
    · simp [hOwner, hZero, toRust]
    · by_cases hGen : activeGen = msgGen
      · subst hGen
        cases isRepeat <;> simp [hOwner, hZero, toRust]
      · simp [hOwner, hZero, hGen, toRust]
  · simp [hOwner, toRust]

/-- A `TimerMsg` from a different timer owner is always dropped. -/
theorem decide_drops_on_owner_mismatch
    (expectedOwner msgOwner : Usize) (activeGen msgGen : U64) (isRepeat : Bool)
    (h : msgOwner ≠ expectedOwner) :
    TimerInterceptDecision.decide expectedOwner msgOwner activeGen msgGen isRepeat =
      ok .Drop := by
  rw [decide_matches_spec]
  simp [receiveDecision, h, toRust]

/-- A `TimerMsg` for an inactive, cancelled, or stopped timer (`activeGen = 0`)
is always dropped. -/
theorem decide_drops_when_inactive
    (expectedOwner msgOwner : Usize) (msgGen : U64) (isRepeat : Bool) :
    TimerInterceptDecision.decide expectedOwner msgOwner 0#u64 msgGen isRepeat =
      ok .Drop := by
  rw [decide_matches_spec]
  simp [receiveDecision, toRust]

/-- A `TimerMsg` whose generation does not match the active generation is
always dropped. -/
theorem decide_drops_on_generation_mismatch
    (expectedOwner msgOwner : Usize) (activeGen msgGen : U64) (isRepeat : Bool)
    (h : activeGen ≠ msgGen) :
    TimerInterceptDecision.decide expectedOwner msgOwner activeGen msgGen isRepeat =
      ok .Drop := by
  rw [decide_matches_spec]
  simp [receiveDecision, h, toRust]

/-- A matching single-shot `TimerMsg` is delivered and its timer entry removed. -/
theorem decide_delivers_and_removes_once
    (owner : Usize) (gen : U64) (hNonZero : gen ≠ 0#u64) :
    TimerInterceptDecision.decide owner owner gen gen false =
      ok .DeliverAndRemove := by
  rw [decide_matches_spec]
  simp [receiveDecision, hNonZero, toRust]

/-- A matching repeating `TimerMsg` is delivered and its timer entry kept. -/
theorem decide_delivers_and_keeps_repeat
    (owner : Usize) (gen : U64) (hNonZero : gen ≠ 0#u64) :
    TimerInterceptDecision.decide owner owner gen gen true =
      ok .DeliverAndKeep := by
  rw [decide_matches_spec]
  simp [receiveDecision, hNonZero, toRust]

/-- Any non-`Drop` decision implies matching owner, active (non-zero) slot,
and exact generation equality (Quint `not(staleDelivered)`). -/
theorem decide_never_delivers_stale
    (expectedOwner msgOwner : Usize) (activeGen msgGen : U64) (isRepeat : Bool)
    (d : TimerInterceptDecision)
    (hDecide : TimerInterceptDecision.decide expectedOwner msgOwner activeGen msgGen isRepeat = ok d)
    (hDeliver : d ≠ .Drop) :
    msgOwner = expectedOwner ∧ activeGen ≠ 0#u64 ∧ activeGen = msgGen := by
  rw [decide_matches_spec] at hDecide
  have hEq : toRust (receiveDecision expectedOwner msgOwner activeGen msgGen isRepeat) = d :=
    Result.ok_injective hDecide
  subst hEq
  by_cases hCond : msgOwner = expectedOwner ∧ activeGen ≠ 0#u64 ∧ activeGen = msgGen
  · exact hCond
  · exfalso
    apply hDeliver
    unfold receiveDecision
    rw [ite_eq_right (fun h => absurd h hCond)]
    rfl

/-- `TimerGeneration.initial` starts at `1#u64` (strictly positive). -/
theorem generation_initial_eq :
    TimerGeneration.initial = ok { next := 1#u64 } := rfl

/-- `TimerGeneration.allocate` rejects the invalid `0#u64` counter. -/
theorem generation_allocate_rejects_zero :
    TimerGeneration.allocate { next := 0#u64 } = ok none := by
  unfold TimerGeneration.allocate
  simp

/-- `TimerGeneration.allocate` returns `none` at `U64.max` instead of wrapping
to `0#u64`. -/
theorem generation_allocate_overflow_returns_none
    (g : TimerGeneration) (hMax : g.next.val = U64.max) :
    TimerGeneration.allocate g = ok none := by
  have hNonZero : g.next ≠ 0#u64 := by
    intro hZero
    have hv : g.next.val = 0 := by simp [hZero]
    scalar_tac
  unfold TimerGeneration.allocate
  simp only [hNonZero, ↓reduceIte]
  have hSpec := U64.checked_add_bv_spec g.next 1#u64
  cases hOpt : U64.checked_add g.next 1#u64 with
  | none =>
    simp only [lift, bind_ok]
  | some next =>
    simp [hOpt] at hSpec
    scalar_tac

/-- When `1 ≤ g.next < U64.max`, `TimerGeneration.allocate g` returns
`some (allocated, updated)` with `allocated = g.next`, `allocated ≠ 0#u64`,
and `updated.next = allocated + 1` (strictly monotonic). -/
theorem generation_allocate_monotonic
    (g : TimerGeneration) (hPos : 1 ≤ g.next.val) (hLt : g.next.val < U64.max) :
    ∃ (updated : TimerGeneration),
      TimerGeneration.allocate g = ok (some (g.next, updated)) ∧
      g.next ≠ 0#u64 ∧
      updated.next.val = g.next.val + 1 ∧
      g.next.val < updated.next.val := by
  have hNonZero : g.next ≠ 0#u64 := by
    intro hZero
    have hv : g.next.val = 0 := by simp [hZero]
    scalar_tac
  unfold TimerGeneration.allocate
  simp only [hNonZero, ↓reduceIte]
  have hSpec := U64.checked_add_bv_spec g.next 1#u64
  cases hOpt : U64.checked_add g.next 1#u64 with
  | none =>
    simp [hOpt] at hSpec
    scalar_tac
  | some next =>
    simp [hOpt] at hSpec
    refine ⟨{ next := next }, ?_, hNonZero, ?_, ?_⟩
    · simp only [lift, bind_ok]
    · scalar_tac
    · scalar_tac

/-- End-to-end stale-generation rejection: if a key was replaced with a newer
generation `newGen` (`oldGen.val < newGen.val`), any enqueued `TimerMsg`
carrying `oldGen` is dropped. -/
theorem replaced_generation_is_dropped
    (expectedOwner msgOwner : Usize) (oldGen newGen : U64) (isRepeat : Bool)
    (hOlder : oldGen.val < newGen.val) :
    TimerInterceptDecision.decide expectedOwner msgOwner newGen oldGen isRepeat =
      ok .Drop := by
  apply decide_drops_on_generation_mismatch
  intro hEq
  subst hEq
  scalar_tac

end TimerIntercept.Proofs

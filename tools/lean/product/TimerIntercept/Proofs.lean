import TimerIntercept.Generated

/-! Proofs of the typed timer decisions in
`crates/actor-typed/domain/src/timer/intercept_decision.rs` and
`crates/actor-typed/domain/src/timer/generation.rs` (#1967, #3844).

Source of the statements, Apache Pekko v2.0.0
`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala`:
* `Timer` holds the generation of a key and whether it repeats (`:34`), and
  `timers` maps a key to at most one of them (`:94`).
* `timerGen` is `Iterator.from(1)` (`:95`); each start takes its next value
  (`:117`) and puts it into the `TimerMsg` and into the `Timer` (`:119-137`).
* `interceptTimerMsg` (`:162-189`) looks the key up first, then compares the
  owner, then the generation, and removes a timer that does not repeat once it
  hands its message over (`:175-176`).

`crates/actor-typed/kernel/specs/interface/actor_timers_real_system_contract.qnt`
states the same as `receive` and `noStaleDelivery`.

The Rust function takes the timer of the key as two arguments. Generation `0`
says that the key has no timer; `reached_allocates_positive` shows that no timer
ever takes it. -/

namespace TimerIntercept.Spec

open Aeneas.Std

/-- `TimerSchedulerImpl.Timer` (`:34`), without the parts that no decision reads. -/
structure Timer where
  generation : U64
  isRepeat : Bool

/-- What `interceptTimerMsg` does with a `TimerMsg`. -/
inductive Out where
  /-- The key has no timer (`:164-167`). -/
  | removed
  /-- The message comes from before a restart (`:169-172`). -/
  | oldInstance
  /-- The message comes from an earlier timer of the key (`:178-186`). -/
  | oldGeneration (expected : U64)
  /-- The message is handed over (`:173-177`). -/
  | delivered (isRepeat : Bool)
  deriving DecidableEq

/-- `interceptTimerMsg` (`:162-189`) on `timers.get(timerMsg.key)`. -/
def interceptTimerMsg (this owner : Usize) (generation : U64) : Option Timer → Out
  | none => .removed
  | some t =>
    if owner ≠ this then .oldInstance
    else if generation = t.generation then .delivered t.isRepeat
    else .oldGeneration t.generation

/-- `timers.get(timerMsg.key)` after `interceptTimerMsg` (`:175-176`). -/
def timerAfter : Out → Option Timer → Option Timer
  | .delivered false, _ => none
  | _, timer => timer

end TimerIntercept.Spec

namespace TimerIntercept.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain TimerIntercept.Spec
open timer.intercept_decision timer.generation

/-- The timer that the two arguments of the Rust function stand for. -/
def timerOf (activeGen : U64) (isRepeat : Bool) : Option Timer :=
  if activeGen = 0#u64 then none else some ⟨activeGen, isRepeat⟩

def toRust : Out → TimerInterceptDecision
  | .removed => .DropRemoved
  | .oldInstance => .DropOldInstance
  | .oldGeneration expected => .DropOldGeneration expected
  | .delivered false => .DeliverAndRemove
  | .delivered true => .DeliverAndKeep

/-- Pekko starts its generations at 1 (`:95`), so every timer of Pekko has a
representation in the arguments of the Rust function. -/
theorem timer_of_represents_every_timer (t : Timer) (h : t.generation ≠ 0#u64) :
    timerOf t.generation t.isRepeat = some t := by
  simp [timerOf, h]

/-! ### 1. `TimerInterceptDecision::decide` -/

/-- The Rust function decides as `interceptTimerMsg`, for every input. -/
theorem decide_matches_spec
    (expectedOwner msgOwner : Usize) (activeGen msgGen : U64) (isRepeat : Bool) :
    TimerInterceptDecision.decide expectedOwner msgOwner activeGen msgGen isRepeat =
      ok (toRust (interceptTimerMsg expectedOwner msgOwner msgGen (timerOf activeGen isRepeat))) := by
  unfold TimerInterceptDecision.decide timerOf
  by_cases hZero : activeGen = 0#u64
  · simp [hZero, interceptTimerMsg, toRust]
  · by_cases hOwner : msgOwner = expectedOwner
    · by_cases hGen : activeGen = msgGen
      · subst hGen
        cases isRepeat <;> simp [hOwner, hZero, interceptTimerMsg, toRust]
      · have hGen' : ¬ msgGen = activeGen := fun h => hGen h.symm
        simp [hOwner, hZero, hGen, hGen', interceptTimerMsg, toRust]
    · simp [hOwner, hZero, interceptTimerMsg, toRust]

/-- A key without a timer discards the message, also one of another owner:
Pekko looks the key up before it compares the owner (`:163-169`). -/
theorem decide_drops_when_inactive
    (expectedOwner msgOwner : Usize) (msgGen : U64) (isRepeat : Bool) :
    TimerInterceptDecision.decide expectedOwner msgOwner 0#u64 msgGen isRepeat =
      ok .DropRemoved := by
  rw [decide_matches_spec]
  simp [timerOf, interceptTimerMsg, toRust]

/-- A message from before a restart is discarded whatever its generation is:
Pekko compares the owner before the generation (`:169-173`). -/
theorem decide_drops_on_owner_mismatch
    (expectedOwner msgOwner : Usize) (activeGen msgGen : U64) (isRepeat : Bool)
    (hActive : activeGen ≠ 0#u64) (h : msgOwner ≠ expectedOwner) :
    TimerInterceptDecision.decide expectedOwner msgOwner activeGen msgGen isRepeat =
      ok .DropOldInstance := by
  rw [decide_matches_spec]
  simp [timerOf, hActive, interceptTimerMsg, h, toRust]

/-- A message of another generation is discarded, and the decision names the
generation that Pekko logs as the expected one (`:180-185`). -/
theorem decide_drops_on_generation_mismatch
    (owner : Usize) (activeGen msgGen : U64) (isRepeat : Bool)
    (hActive : activeGen ≠ 0#u64) (h : activeGen ≠ msgGen) :
    TimerInterceptDecision.decide owner owner activeGen msgGen isRepeat =
      ok (.DropOldGeneration activeGen) := by
  rw [decide_matches_spec]
  simp [timerOf, hActive, interceptTimerMsg, h.symm, toRust]

/-- The message of a single timer is handed over and its timer removed. -/
theorem decide_delivers_and_removes_once
    (owner : Usize) (gen : U64) (hActive : gen ≠ 0#u64) :
    TimerInterceptDecision.decide owner owner gen gen false = ok .DeliverAndRemove := by
  rw [decide_matches_spec]
  simp [timerOf, interceptTimerMsg, hActive, toRust]

/-- The message of a repeating timer is handed over and its timer kept. -/
theorem decide_delivers_and_keeps_repeat
    (owner : Usize) (gen : U64) (hActive : gen ≠ 0#u64) :
    TimerInterceptDecision.decide owner owner gen gen true = ok .DeliverAndKeep := by
  rw [decide_matches_spec]
  simp [timerOf, interceptTimerMsg, hActive, toRust]

/-- A message is handed over exactly when the key has a timer and the message
carries its owner and its generation (Quint `noStaleDelivery`). -/
theorem decide_never_delivers_stale
    (expectedOwner msgOwner : Usize) (activeGen msgGen : U64) (isRepeat : Bool) :
    (TimerInterceptDecision.decide expectedOwner msgOwner activeGen msgGen isRepeat =
        ok .DeliverAndRemove ∨
      TimerInterceptDecision.decide expectedOwner msgOwner activeGen msgGen isRepeat =
        ok .DeliverAndKeep) ↔
      activeGen ≠ 0#u64 ∧ msgOwner = expectedOwner ∧ msgGen = activeGen := by
  rw [decide_matches_spec]
  unfold timerOf
  by_cases hZero : activeGen = 0#u64
  · simp [hZero, interceptTimerMsg, toRust]
  · by_cases hOwner : msgOwner = expectedOwner
    · by_cases hGen : msgGen = activeGen
      · cases isRepeat <;> simp [hZero, hOwner, hGen, interceptTimerMsg, toRust]
      · simp [hZero, hOwner, hGen, interceptTimerMsg, toRust]
    · simp [hZero, hOwner, interceptTimerMsg, toRust]

/-- After a single timer has handed its message over, the same key discards
every further message until it starts again. -/
theorem single_timer_delivers_once
    (this owner owner' : Usize) (gen gen' : U64) (timer : Option Timer)
    (h : interceptTimerMsg this owner gen timer = .delivered false) :
    interceptTimerMsg this owner' gen'
        (timerAfter (interceptTimerMsg this owner gen timer) timer) = .removed := by
  rw [h]
  rfl

/-- A message that is discarded changes no timer. -/
theorem discarded_message_keeps_timer
    (this owner : Usize) (gen : U64) (timer : Option Timer)
    (h : ∀ isRepeat, interceptTimerMsg this owner gen timer ≠ .delivered isRepeat) :
    timerAfter (interceptTimerMsg this owner gen timer) timer = timer := by
  cases hOut : interceptTimerMsg this owner gen timer with
  | delivered isRepeat => exact absurd hOut (h isRepeat)
  | removed => rfl
  | oldInstance => rfl
  | oldGeneration _ => rfl

/-! ### 2. `TimerGeneration`

Pekko counts with an `Int` that `Iterator.from(1)` never bounds. The Rust
counter refuses a start instead of wrapping round to a generation in use. -/

theorem generation_initial_eq :
    TimerGeneration.initial = ok { next := 1#u64 } := rfl

/-- `allocate` for every counter: it refuses exactly the counter `0`, which
stands for no timer, and the last one; otherwise it returns the counter and
moves on by one, as `Iterator.next` does (`:95`, `:117`). -/
theorem generation_allocate_spec (g : TimerGeneration) :
    ∃ r, TimerGeneration.allocate g = ok r ∧
      match r with
      | none => g.next.val = 0 ∨ g.next.val = U64.max
      | some (allocated, updated) =>
        allocated = g.next ∧ g.next.val ≠ 0 ∧ updated.next.val = g.next.val + 1 := by
  unfold TimerGeneration.allocate
  by_cases hZero : g.next = 0#u64
  · exact ⟨none, by simp [hZero], by simp [hZero]⟩
  · have hVal : g.next.val ≠ 0 := fun h => hZero (UScalar.eq_of_val_eq (by simpa using h))
    simp only [hZero, ↓reduceIte]
    have hSpec := U64.checked_add_bv_spec g.next 1#u64
    cases hOpt : U64.checked_add g.next 1#u64 with
    | none =>
      simp only [hOpt] at hSpec
      exact ⟨none, by simp only [lift, bind_ok], Or.inr (by scalar_tac)⟩
    | some next =>
      simp only [hOpt] at hSpec
      exact ⟨some (g.next, { next }), by simp only [lift, bind_ok], rfl, hVal, by scalar_tac⟩

/-- `allocate` refuses the counter `0`, which stands for no timer. -/
theorem generation_allocate_rejects_zero :
    TimerGeneration.allocate { next := 0#u64 } = ok none := by
  simp [TimerGeneration.allocate]

/-- The counter `g` after `n` starts. -/
inductive Reached : Nat → TimerGeneration → Prop where
  | initial (g : TimerGeneration) : TimerGeneration.initial = ok g → Reached 0 g
  | start (n : Nat) (g g' : TimerGeneration) (allocated : U64) :
      Reached n g → TimerGeneration.allocate g = ok (some (allocated, g')) → Reached (n + 1) g'

private theorem allocate_some {g g' : TimerGeneration} {allocated : U64}
    (h : TimerGeneration.allocate g = ok (some (allocated, g'))) :
    allocated = g.next ∧ g'.next.val = g.next.val + 1 := by
  obtain ⟨r, hr, hSpec⟩ := generation_allocate_spec g
  rw [h] at hr
  cases Result.ok_injective hr
  exact ⟨hSpec.1, hSpec.2.2⟩

/-- After `n` starts the counter stands at `n + 1`. -/
theorem reached_next {n : Nat} {g : TimerGeneration} (h : Reached n g) :
    g.next.val = n + 1 := by
  induction h with
  | initial g hInit =>
    cases Result.ok_injective hInit
    rfl
  | start n g g' allocated _ hAlloc ih =>
    rw [(allocate_some hAlloc).2, ih]

/-- The start after `n` starts takes the value that `Iterator.from(1)` gives at
position `n` (`:95`, `:117`). So no timer takes the generation `0`. -/
theorem reached_allocates_positive {n : Nat} {g g' : TimerGeneration} {allocated : U64}
    (h : Reached n g) (hAlloc : TimerGeneration.allocate g = ok (some (allocated, g'))) :
    allocated.val = n + 1 := by
  rw [(allocate_some hAlloc).1, reached_next h]

/-- A start is refused only once every other generation has been taken. -/
theorem reached_refuses_only_at_the_end {n : Nat} {g : TimerGeneration}
    (h : Reached n g) : TimerGeneration.allocate g = ok none ↔ n + 1 = U64.max := by
  have hNext := reached_next h
  obtain ⟨r, hr, hSpec⟩ := generation_allocate_spec g
  rw [hr]
  cases r with
  | none =>
    simp only [true_iff]
    rcases hSpec with h0 | hMax
    · rw [hNext] at h0
      exact absurd h0 (Nat.succ_ne_zero n)
    · rw [← hNext, hMax]
  | some p =>
    obtain ⟨allocated, updated⟩ := p
    obtain ⟨_, _, hUpdated⟩ := hSpec
    simp only [Result.ok.injEq, reduceCtorEq, false_iff]
    intro hEnd
    have hBound : updated.next.val ≤ U64.max := by scalar_tac
    rw [hUpdated, hNext, hEnd] at hBound
    exact absurd hBound (Nat.not_succ_le_self _)

/-! ### 3. A key that starts again -/

/-- When a key starts again, the message of its earlier timer that is still in
the mailbox is discarded (`:113-117`, `:178-186`), however many starts of any
key lie between the two. -/
theorem replaced_generation_is_dropped
    {m n : Nat} {g₁ g₁' g₂ g₂' : TimerGeneration} {oldGen newGen : U64}
    (hOld : Reached m g₁) (hOldAlloc : TimerGeneration.allocate g₁ = ok (some (oldGen, g₁')))
    (hNew : Reached n g₂) (hNewAlloc : TimerGeneration.allocate g₂ = ok (some (newGen, g₂')))
    (hLater : m < n) (owner : Usize) (isRepeat : Bool) :
    TimerInterceptDecision.decide owner owner newGen oldGen isRepeat =
      ok (.DropOldGeneration newGen) := by
  have hOldVal := reached_allocates_positive hOld hOldAlloc
  have hNewVal := reached_allocates_positive hNew hNewAlloc
  apply decide_drops_on_generation_mismatch
  · intro h
    have : newGen.val = 0 := by simp [h]
    rw [hNewVal] at this
    exact Nat.succ_ne_zero n this
  · intro h
    rw [h, hOldVal] at hNewVal
    exact Nat.ne_of_lt hLater (Nat.succ.inj hNewVal)

end TimerIntercept.Proofs

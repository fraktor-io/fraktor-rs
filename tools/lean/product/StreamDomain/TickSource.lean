import StreamDomain.Funs

/-
The start, the cancellations, and the ticks of `Source.tick`, proved over the extracted `TickSourceState` for every
list of events.

Sources: `tick_source_contract.qnt` in `crates/stream/kernel/specs/interface/` (`oneCallIsAccepted`,
`onlyTheHolderCancels`, `aCancelledStreamHasEnded`, `onlyTheHolderCompletes`, `ticked`) and Apache Pekko v2.0.0,
`GraphStages.scala:251-274`. The start and the cancellations come from different threads there, so either can be first.
-/

namespace StreamDomain.Proofs.TickSource

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Source := async_time.tick_source_state.TickSourceState

inductive Event
  | start
  | cancel
  | tick (demanded : Bool)

/-- What the holder, the receiver, and the stage see: calls answered with `true`, completions of the stage, and ticks
that are pushed. -/
structure Seen where
  accepted : Nat
  completions : Nat
  ticks : Nat

def Seen.none : Seen := ⟨0, 0, 0⟩

def Seen.add (a b : Seen) : Seen :=
  ⟨a.accepted + b.accepted, a.completions + b.completions, a.ticks + b.ticks⟩

def completesAtStart : async_time.tick_source_start.TickSourceStart → Nat
  | .Run => 0
  | .Complete => 1

def completesNow : async_time.tick_source_cancel.TickSourceCancel → Nat
  | .AcceptedWhileRunning => 1
  | _ => 0

def next (s : Source) : Event → Result (Source × Seen)
  | .start => do
    let (s', start) ← async_time.tick_source_state.TickSourceState.start s
    ok (s', ⟨0, completesAtStart start, 0⟩)
  | .cancel => do
    let (s', answer) ← async_time.tick_source_state.TickSourceState.cancel s
    let accepted ← async_time.tick_source_cancel.TickSourceCancel.is_accepted answer
    ok (s', ⟨accepted.toNat, completesNow answer, 0⟩)
  | .tick demanded => do
    let pushed ← async_time.tick_source_state.TickSourceState.delivers_tick s demanded
    ok (s, ⟨0, 0, pushed.toNat⟩)

def walk (s : Source) : List Event → Result (Source × Seen)
  | [] => ok (s, Seen.none)
  | event :: rest => do
    let (middle, first) ← next s event
    let (last, others) ← walk middle rest
    ok (last, first.add others)

/-- The holder has called `cancel` at least once. -/
def hasCancel : List Event → Bool
  | [] => false
  | .cancel :: _ => true
  | _ :: rest => hasCancel rest

/-- The ticks that meet a demand before the holder cancels. -/
def demandedTicks : List Event → Nat
  | [] => 0
  | .cancel :: _ => 0
  | .tick true :: rest => demandedTicks rest + 1
  | _ :: rest => demandedTicks rest

def hasStart : List Event → Bool
  | [] => false
  | .start :: _ => true
  | _ :: rest => hasStart rest

/- Informal: a materialized source has neither started nor been cancelled. -/
theorem new_source_waits_for_its_start :
    ∃ s, async_time.tick_source_state.TickSourceState.new = ok s ∧ s.started = false ∧
      async_time.tick_source_state.TickSourceState.is_cancelled s = ok false := ⟨_, rfl, rfl, rfl⟩

/- Informal: whatever happens in whatever order, the holder gets `true` once if it cancels at all, `isCancelled` says
whether it did, and exactly the demanded ticks before its first call are pushed. Induction on the events. -/
theorem walk_tells_the_holder_and_the_receiver (events : List Event) (s : Source) :
    ∃ s' seen, walk s events = ok (s', seen) ∧
      async_time.tick_source_state.TickSourceState.is_cancelled s' = ok (s.cancelled || hasCancel events) ∧
      seen.accepted = (if s.cancelled then 0 else (hasCancel events).toNat) ∧
      seen.ticks = (if s.cancelled then 0 else demandedTicks events) := by
  induction events generalizing s with
  | nil =>
    refine ⟨s, Seen.none, rfl, ?_⟩
    cases cancelled : s.cancelled <;>
      simp [async_time.tick_source_state.TickSourceState.is_cancelled, cancelled, hasCancel, demandedTicks, Seen.none]
  | cons event rest ih =>
    obtain ⟨started, cancelled⟩ := s
    cases event with
    | start =>
      obtain ⟨s', seen, done, is, accepted, ticks⟩ := ih ⟨true, cancelled⟩
      cases cancelled <;>
        simp_all [walk, next, async_time.tick_source_state.TickSourceState.start, hasCancel, demandedTicks, Seen.add]
    | cancel =>
      obtain ⟨s', seen, done, is, accepted, ticks⟩ := ih ⟨started, true⟩
      cases cancelled <;> cases started <;>
        simp_all [walk, next, async_time.tick_source_state.TickSourceState.cancel,
          async_time.tick_source_cancel.TickSourceCancel.is_accepted, hasCancel, demandedTicks, Seen.add]
    | tick demanded =>
      obtain ⟨s', seen, done, is, accepted, ticks⟩ := ih ⟨started, cancelled⟩
      cases cancelled <;> cases demanded <;>
        simp_all [walk, next, async_time.tick_source_state.TickSourceState.delivers_tick, hasCancel, demandedTicks,
          Seen.add, Nat.add_comm]

/- Informal: without a start among the events, the source stays as started as it was, and it completes once exactly if
it runs and the holder cancels. Induction on the events. -/
theorem only_the_first_cancellation_completes (events : List Event) (s : Source) (none : hasStart events = false) :
    ∃ s' seen, walk s events = ok (s', seen) ∧ s'.started = s.started ∧
      s'.cancelled = (s.cancelled || hasCancel events) ∧
      seen.completions = (s.started && !s.cancelled && hasCancel events).toNat := by
  induction events generalizing s with
  | nil => exact ⟨s, Seen.none, rfl, rfl, by simp [hasCancel], by simp [Seen.none, hasCancel]⟩
  | cons event rest ih =>
    obtain ⟨started, cancelled⟩ := s
    cases event with
    | start => simp [hasStart] at none
    | cancel =>
      obtain ⟨s', seen, done, same, is, completions⟩ := ih ⟨started, true⟩ (by simpa [hasStart] using none)
      cases cancelled <;> cases started <;>
        simp_all [walk, next, async_time.tick_source_state.TickSourceState.cancel,
          async_time.tick_source_cancel.TickSourceCancel.is_accepted, hasCancel, completesNow, Seen.add]
    | tick demanded =>
      obtain ⟨s', seen, done, same, is, completions⟩ := ih ⟨started, cancelled⟩ (by simpa [hasStart] using none)
      cases cancelled <;> cases demanded <;>
        simp_all [walk, next, async_time.tick_source_state.TickSourceState.delivers_tick, hasCancel, Seen.add]

/- Informal: every event has an answer in every state, and so has every list of events. -/
theorem next_answers (s : Source) (event : Event) : ∃ s' seen, next s event = ok (s', seen) := by
  obtain ⟨started, cancelled⟩ := s
  cases event with
  | start => cases cancelled <;> simp [next, async_time.tick_source_state.TickSourceState.start]
  | cancel =>
    cases cancelled <;> cases started <;>
      simp [next, async_time.tick_source_state.TickSourceState.cancel,
        async_time.tick_source_cancel.TickSourceCancel.is_accepted]
  | tick demanded => cases demanded <;> simp [next, async_time.tick_source_state.TickSourceState.delivers_tick]

/- Informal: the events before the start and those after it follow each other. Induction on the first events. -/
theorem walk_goes_on (before after : List Event) (s middle last : Source) (first second : Seen)
    (one : walk s before = ok (middle, first)) (two : walk middle after = ok (last, second)) :
    walk s (before ++ after) = ok (last, first.add second) := by
  induction before generalizing s first with
  | nil =>
    simp only [walk, ok.injEq, Prod.mk.injEq] at one
    obtain ⟨rfl, rfl⟩ := one
    simp [two, Seen.add, Seen.none]
  | cons event rest ih =>
    obtain ⟨s', seen, moved⟩ := next_answers s event
    obtain ⟨s'', others, walked, _⟩ := walk_tells_the_holder_and_the_receiver rest s'
    have both : walk s (event :: rest) = ok (s'', seen.add others) := by simp [walk, moved, walked]
    rw [both] at one
    simp only [ok.injEq, Prod.mk.injEq] at one
    obtain ⟨rfl, rfl⟩ := one
    simp [walk, moved, ih s' others walked, Seen.add, Nat.add_assoc]

/- Informal: a source that starts once completes exactly once if its holder cancels it, before or after the start, and
otherwise never. -/
theorem a_cancelled_source_completes_once (before after : List Event) (early : hasStart before = false)
    (late : hasStart after = false) :
    ∃ s s' seen, async_time.tick_source_state.TickSourceState.new = ok s ∧
      walk s (before ++ .start :: after) = ok (s', seen) ∧
      seen.completions = (hasCancel before || hasCancel after).toNat := by
  obtain ⟨middle, first, one, waiting, cancelled, zero⟩ :=
    only_the_first_cancellation_completes before ⟨false, false⟩ early
  obtain ⟨last, second, two, _, _, completions⟩ :=
    only_the_first_cancellation_completes after ⟨true, middle.cancelled⟩ late
  have started : walk middle (.start :: after) =
      ok (last, Seen.add ⟨0, middle.cancelled.toNat, 0⟩ second) := by
    obtain ⟨s, c⟩ := middle
    cases c <;> simp_all [walk, next, async_time.tick_source_state.TickSourceState.start, completesAtStart]
  refine ⟨⟨false, false⟩, last, _, rfl, walk_goes_on before _ _ _ _ _ _ one started, ?_⟩
  simp only [Seen.add, zero, completions, cancelled]
  cases hasCancel before <;> cases hasCancel after <;> rfl

end StreamDomain.Proofs.TickSource

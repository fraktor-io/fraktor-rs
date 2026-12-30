import StreamDomain.Funs

/-
The batch of an actor that acknowledges elements, proved over the extracted `HeldBatch` for every batch size,
every count up to `usize::MAX`, and every list of events.

Sources: `stream_typed_row_writer_example_impl.qnt` in `crates/stream-typed/kernel/specs/impl/` (`flows`,
`completed`, `stored`, `nothingIsForgotten`) and its contract `stream_typed_row_writer_example_rules.qnt` in
`crates/stream-typed/kernel/specs/boundary/` (`contractHolds`, `workingHolds`, `outstanding`). The sink sends no
element while it waits for an acknowledgement, but it sends the completion at once when its buffer is empty
(Apache Pekko v2.0.0, `ActorRefBackpressureSinkStage.scala:87-99`).
-/

namespace StreamDomain.Proofs.HeldBatch

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Batch := buffering.held_batch.HeldBatch

theorem saturating_add_val (x y : Std.Usize) :
    (core.num.Usize.saturating_add x y).val = min Std.Usize.max (x.val + y.val) := by
  have largest : Std.UScalar.max .Usize = Std.Usize.max := Std.UScalar.max_USize_eq
  have bound : min Std.Usize.max (x.bv.toNat + y.bv.toNat) < 2 ^ Std.UScalarTy.Usize.numBits := by
    rw [← largest, Std.UScalar.max]
    exact Nat.lt_of_le_of_lt (Nat.min_le_left _ _) (Nat.sub_lt (Nat.two_pow_pos _) Nat.one_pos)
  simp only [core.num.Usize.saturating_add, Std.UScalar.saturating_add, Std.UScalar.val, BitVec.toNat_ofNat]
  rw [largest]
  exact Nat.mod_eq_of_lt bound

/- Informal: a new batch is empty, holds nothing, and has not finished, whatever its size is. -/
theorem new_batch_is_empty (size : Std.Usize) :
    ∃ b, buffering.held_batch.HeldBatch.new size = ok b ∧ b.size = size ∧ b.waiting.val = 0 ∧
      b.stored.val = 0 ∧ b.held = false ∧ b.completed = false := by
  simp [buffering.held_batch.HeldBatch.new]

/- Informal: an element raises the count by one, and its acknowledgement is held back exactly when the batch then
has at least `size` elements. -/
theorem element_is_held_iff_it_fills_the_batch (b : Batch) :
    ∃ b', buffering.held_batch.HeldBatch.add b = ok b' ∧
      b'.waiting.val = min Std.Usize.max (b.waiting.val + 1) ∧ (b'.held = true ↔ b.size.val ≤ b'.waiting.val) ∧
      b'.size = b.size ∧ b'.stored = b.stored ∧ b'.completed = b.completed := by
  have counted := saturating_add_val b.waiting 1#usize
  let count := core.num.Usize.saturating_add b.waiting 1#usize
  exact ⟨{ b with waiting := count, held := (count >= b.size) },
    by simp [buffering.held_batch.HeldBatch.add, lift, count], counted, by simp, rfl, rfl, rfl⟩

/- Informal: storing moves every waiting element to the stored ones and releases the acknowledgement. -/
theorem store_takes_the_whole_batch (b : Batch) :
    ∃ b', buffering.held_batch.HeldBatch.store b = ok b' ∧ b'.waiting.val = 0 ∧
      b'.stored.val = min Std.Usize.max (b.stored.val + b.waiting.val) ∧ b'.held = false ∧
      b'.size = b.size ∧ b'.completed = b.completed := by
  have counted := saturating_add_val b.stored b.waiting
  let sum := core.num.Usize.saturating_add b.stored b.waiting
  exact ⟨{ b with waiting := 0#usize, stored := sum, held := false },
    by simp [buffering.held_batch.HeldBatch.store, lift, sum], rfl, counted, rfl, rfl, rfl⟩

/- Informal: a completion changes no count and releases nothing. -/
theorem completion_keeps_the_batch (b : Batch) :
    ∃ b', buffering.held_batch.HeldBatch.complete b = ok b' ∧ b'.completed = true ∧ b'.held = b.held ∧
      b'.waiting = b.waiting ∧ b'.stored = b.stored ∧ b'.size = b.size :=
  ⟨_, rfl, rfl, rfl, rfl, rfl, rfl⟩

/- Informal: the receiver may finish exactly when no more elements arrive and it holds nothing back. -/
theorem finished_iff_completed_and_nothing_is_held (b : Batch) :
    ∃ finished held, buffering.held_batch.HeldBatch.is_finished b = ok finished ∧
      buffering.held_batch.HeldBatch.is_held b = ok held ∧ held = b.held ∧
      (finished = true ↔ b.completed = true ∧ held = false) := by
  cases done : b.completed <;>
    simp [buffering.held_batch.HeldBatch.is_finished, buffering.held_batch.HeldBatch.is_held, done]

/- Informal: the two numbers that a receiver reports are the counts of the batch. -/
theorem reported_numbers_are_the_counts (b : Batch) :
    buffering.held_batch.HeldBatch.impl.waiting b = ok b.waiting ∧
      buffering.held_batch.HeldBatch.impl.stored b = ok b.stored := ⟨rfl, rfl⟩

inductive Event
  | element
  | stored
  | completed

def next (b : Batch) : Event → Result Batch
  | .element => buffering.held_batch.HeldBatch.add b
  | .stored => buffering.held_batch.HeldBatch.store b
  | .completed => buffering.held_batch.HeldBatch.complete b

def walk (b : Batch) : List Event → Result Batch
  | [] => ok b
  | event :: rest => do
    let b' ← next b event
    walk b' rest

/-- The sink sends no element while the acknowledgement is held back. -/
def fed (b : Batch) (event : Event) : Result Batch :=
  match event, b.held with
  | .element, true => ok b
  | event, _ => next b event

def fedWalk (b : Batch) : List Event → Result Batch
  | [] => ok b
  | event :: rest => do
    let b' ← fed b event
    fedWalk b' rest

def elements : List Event → Nat
  | [] => 0
  | .element :: rest => elements rest + 1
  | _ :: rest => elements rest

/- Informal: one event keeps the sum of the counts, plus one for an element, up to `usize::MAX`. -/
theorem next_loses_no_element (b : Batch) (event : Event) :
    ∃ b', next b event = ok b' ∧
      min Std.Usize.max (b'.stored.val + b'.waiting.val) =
        min Std.Usize.max (b.stored.val + b.waiting.val + elements [event]) := by
  cases event with
  | element =>
    obtain ⟨b', done, waiting, _, _, stored, _⟩ := element_is_held_iff_it_fills_the_batch b
    exact ⟨b', done, by rw [stored, waiting]; simp only [elements]; grind⟩
  | stored =>
    obtain ⟨b', done, waiting, stored, _⟩ := store_takes_the_whole_batch b
    exact ⟨b', done, by rw [stored, waiting]; simp only [elements]; grind⟩
  | completed =>
    obtain ⟨b', done, _, _, waiting, stored, _⟩ := completion_keeps_the_batch b
    exact ⟨b', done, by rw [stored, waiting]; rfl⟩

/- Informal: after any events, the stored and the waiting elements are all that arrived, up to `usize::MAX`. No walk
fails. Induction on the events. -/
theorem no_element_is_lost (events : List Event) (b : Batch) :
    ∃ b', walk b events = ok b' ∧
      min Std.Usize.max (b'.stored.val + b'.waiting.val) =
        min Std.Usize.max (b.stored.val + b.waiting.val + elements events) := by
  induction events generalizing b with
  | nil => exact ⟨b, rfl, rfl⟩
  | cons event rest ih =>
    obtain ⟨middle, first, one⟩ := next_loses_no_element b event
    obtain ⟨last, others, all⟩ := ih middle
    refine ⟨last, by simp [walk, first, others], ?_⟩
    rw [all]
    cases event <;> simp only [elements] at one ⊢ <;> grind

/-- What `workingHolds` and `nothingIsForgotten` say about the batch. A batch of size zero is full with its first
element, as one of size one is. -/
def OneBatchWaits (b : Batch) : Prop :=
  b.waiting.val ≤ max b.size.val 1 ∧ (b.held = true ↔ b.waiting.val = max b.size.val 1)

/- Informal: the sink adds an element only below the limit, so the count reaches the limit at most, and it reaches it
exactly when the element is held back. -/
theorem fed_keeps_one_batch (b : Batch) (event : Event) (before : OneBatchWaits b) :
    ∃ b', fed b event = ok b' ∧ b'.size = b.size ∧ OneBatchWaits b' := by
  obtain ⟨bound, full⟩ := before
  cases event with
  | element =>
    cases held : b.held with
    | true => exact ⟨b, by simp [fed, held], rfl, bound, full⟩
    | false =>
      obtain ⟨b', done, waiting, holds, size, _⟩ := element_is_held_iff_it_fills_the_batch b
      refine ⟨b', by simp [fed, held, next, done], size, ?_⟩
      have room : b.waiting.val ≠ max b.size.val 1 := fun same => by simp [full.mpr same] at held
      have fits : b.size.val ≤ Std.Usize.max := by scalar_tac
      have one : 1 ≤ Std.Usize.max := by scalar_tac
      unfold OneBatchWaits
      rw [size, holds, waiting]
      grind
  | stored =>
    obtain ⟨b', done, waiting, _, released, size, _⟩ := store_takes_the_whole_batch b
    refine ⟨b', by simp [fed, next, done], size, ?_⟩
    unfold OneBatchWaits
    rw [size, waiting, released]
    grind
  | completed =>
    obtain ⟨b', done, _, held, waiting, _, size⟩ := completion_keeps_the_batch b
    refine ⟨b', by simp [fed, next, done], size, ?_⟩
    unfold OneBatchWaits
    rw [size, waiting, held]
    exact ⟨bound, full⟩

/- Informal: however the elements, the storage, and the completion interleave, at most one batch waits, and an
acknowledgement is held back exactly while a full one does. Induction on the events. -/
theorem at_most_one_batch_waits (size : Std.Usize) (events : List Event) :
    ∃ b b', buffering.held_batch.HeldBatch.new size = ok b ∧ fedWalk b events = ok b' ∧ b'.size = size ∧
      OneBatchWaits b' := by
  obtain ⟨b, made, sized, waiting, _, held, _⟩ := new_batch_is_empty size
  have start : OneBatchWaits b := by
    unfold OneBatchWaits
    rw [waiting, held]
    grind
  refine ⟨b, ?_⟩
  suffices walked : ∀ b : Batch, OneBatchWaits b →
      ∃ b', fedWalk b events = ok b' ∧ b'.size = b.size ∧ OneBatchWaits b' by
    obtain ⟨b', done, same, holds⟩ := walked b start
    exact ⟨b', made, done, same.trans sized, holds⟩
  clear start made sized waiting held
  induction events with
  | nil => exact fun b holds => ⟨b, rfl, rfl, holds⟩
  | cons event rest ih =>
    intro b holds
    obtain ⟨middle, first, same, kept⟩ := fed_keeps_one_batch b event holds
    obtain ⟨last, others, also, ends⟩ := ih middle kept
    exact ⟨last, by simp [fedWalk, first, others], also.trans same, ends⟩

end StreamDomain.Proofs.HeldBatch

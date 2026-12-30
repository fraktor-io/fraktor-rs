import RowWriterExample.Spec

/-! Sources: `stream_typed_row_writer_example_impl.qnt` in `crates/stream-typed/kernel/specs/impl/`, and its
contract `stream_typed_row_writer_example_rules.qnt` in `crates/stream-typed/kernel/specs/boundary/`.

* `completion_waits_for_the_disk`: `completeWhileHeld` and then `storeHeldBatch`.
* `completion_stores_the_rest`: `completeSource`.
* `failure_drops_what_the_disk_has_not_stored`: `failSource`, `failWhileHeld`.
* `stopped_writer_changes_nothing`: `lateStore`.
* `no_row_is_lost`: `contractHolds` for `stored`, `dropped` and `rows`.
* `at_most_one_batch_waits`: `workingHolds`, the bound of `outstanding`, and `nothingIsForgotten`.

The walk theorems hold for every size and every list of events. -/

namespace RowWriterExample

theorem completion_waits_for_the_disk (size rows stored : Nat) :
    next size (.working ⟨rows, stored, true, false⟩) .completed = .working ⟨rows, stored, true, true⟩ ∧
      next size (.working ⟨rows, stored, true, true⟩) .stored = .completed (stored + rows) := by
  simp [next, handled, unlessFinished]

theorem completion_stores_the_rest (size rows stored : Nat) :
    next size (.working ⟨rows, stored, false, false⟩) .completed = .completed (stored + rows) := by
  simp [next, handled, unlessFinished]

theorem failure_drops_what_the_disk_has_not_stored (size : Nat) (batch : Batch) :
    next size (.working batch) .failed = .failed batch.stored batch.rows := rfl

theorem stopped_writer_changes_nothing (size : Nat) (events : List Event) :
    (∀ stored, events.foldl (next size) (.completed stored) = .completed stored) ∧
      ∀ stored dropped, events.foldl (next size) (.failed stored dropped) = .failed stored dropped := by
  induction events with
  | nil => exact ⟨fun _ => rfl, fun _ _ => rfl⟩
  | cons _ _ ih => exact ih

theorem finishing_loses_no_row (batch : Batch) :
    accounted (unlessFinished batch) = batch.stored + batch.rows := by
  unfold unlessFinished
  split <;> rfl

theorem each_event_loses_no_row (size : Nat) (writer : Writer) (event : Event) :
    accounted (next size writer event) = accounted writer + takes writer event := by
  cases writer with
  | working batch =>
    cases event with
    | failed => rfl
    | row => exact finishing_loses_no_row _
    | stored => exact finishing_loses_no_row _
    | completed => exact finishing_loses_no_row _
  | completed stored => rfl
  | failed stored dropped => rfl

/-- What the writer has stored, dropped, or still waits to store is exactly what it has taken. -/
theorem no_row_is_lost (size : Nat) (events : List Event) (writer : Writer) :
    accounted (events.foldl (next size) writer) = accounted writer + taken size writer events := by
  induction events generalizing writer with
  | nil => rfl
  | cons event rest ih => rw [List.foldl_cons, ih, taken, each_event_loses_no_row, Nat.add_assoc]

theorem fed_keeps_one_batch (size : Nat) (writer : Writer) (event : Event)
    (before : OneBatchWaits size writer) : OneBatchWaits size (fed size writer event) := by
  cases writer with
  | completed stored => cases event <;> trivial
  | failed stored dropped => cases event <;> trivial
  | working batch =>
    obtain ⟨rows, stored, heldBack, completed⟩ := batch
    obtain ⟨bound, full, waits⟩ := before
    cases heldBack <;> cases completed <;> cases event <;>
      simp_all [fed, next, handled, unlessFinished, OneBatchWaits] <;> grind

/-- However the stream, the disk, and the end of the source interleave, at most one batch waits, and the
stream stands still exactly while a full one does. -/
theorem at_most_one_batch_waits (size : Nat) (events : List Event) :
    OneBatchWaits size (events.foldl (fed size) initial) := by
  have start : OneBatchWaits size initial := by
    simp [initial, OneBatchWaits]
    grind
  suffices walk : ∀ writer, OneBatchWaits size writer → OneBatchWaits size (events.foldl (fed size) writer) from
    walk initial start
  induction events with
  | nil => exact fun _ holds => holds
  | cons event rest ih => exact fun writer holds => ih _ (fed_keeps_one_batch size writer event holds)

end RowWriterExample

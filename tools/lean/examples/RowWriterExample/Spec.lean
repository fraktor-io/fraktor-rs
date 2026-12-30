/-! The decisions of `row_writer` and `RowBatch` in `examples/src/stream_typed_actor_sink_ack`, translated from
`stream_typed_row_writer_example_impl.qnt` for a batch of any size, with zero included, and any number of rows. -/

namespace RowWriterExample

/-- The rows that wait for the disk and the ones that it has stored, whether the writer holds an
acknowledgement back, and whether it knows that the stream has completed. -/
structure Batch where
  rows : Nat
  stored : Nat
  heldBack : Bool
  completed : Bool

/-- A writer that works, or the report with which it has stopped. -/
inductive Writer
  | working (batch : Batch)
  | completed (stored : Nat)
  | failed (stored dropped : Nat)

/-- The messages of the sink, and the answer of the disk. -/
inductive Event
  | row
  | stored
  | completed
  | failed

def initial : Writer := .working ⟨0, 0, false, false⟩

/-- A stream that has completed ends the writer unless a full batch still waits for the disk. -/
def unlessFinished (batch : Batch) : Writer :=
  if batch.completed && !batch.heldBack then .completed (batch.stored + batch.rows) else .working batch

def handled (size : Nat) (batch : Batch) : Event → Writer
  | .row =>
    unlessFinished { batch with
      rows := batch.rows + 1, heldBack := batch.heldBack || decide (size ≤ batch.rows + 1) }
  | .stored => unlessFinished { batch with rows := 0, stored := batch.stored + batch.rows, heldBack := false }
  | .completed => unlessFinished { batch with completed := true }
  | .failed => .failed batch.stored batch.rows

/-- A writer that has stopped handles nothing. -/
def next (size : Nat) (writer : Writer) (event : Event) : Writer :=
  match writer with
  | .working batch => handled size batch event
  | ended => ended

/-- The sink sends no row while the writer holds the acknowledgement back. -/
def fed (size : Nat) (writer : Writer) (event : Event) : Writer :=
  match writer, event with
  | .working ⟨rows, stored, true, completed⟩, .row => .working ⟨rows, stored, true, completed⟩
  | writer, event => next size writer event

/-- The rows that the writer has taken, whatever has become of them. -/
def accounted : Writer → Nat
  | .working batch => batch.stored + batch.rows
  | .completed stored => stored
  | .failed stored dropped => stored + dropped

/-- One for a row that reaches a working writer. -/
def takes : Writer → Event → Nat
  | .working _, .row => 1
  | _, _ => 0

/-- The rows that a writer takes among `events`: every one until it stops. -/
def taken (size : Nat) : Writer → List Event → Nat
  | _, [] => 0
  | writer, event :: rest => takes writer event + taken size (next size writer event) rest

/-- `contractHolds` for the rows that wait: at most one batch, and the stream stands still only for a full one. A
batch of size zero is full with its first row, as one of size one is. -/
def OneBatchWaits (size : Nat) : Writer → Prop
  | .working batch =>
    batch.rows ≤ max size 1 ∧ (batch.heldBack = true ↔ batch.rows = max size 1) ∧
      (batch.completed = true → batch.heldBack = true)
  | _ => True

end RowWriterExample

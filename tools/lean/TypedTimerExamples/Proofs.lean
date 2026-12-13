import HeavyQueueGuard
import TypedTimerExamples.Spec

/-! Quint sources and their pure rules:
* `typed_timer_buncher_example.qnt`: `add`, `full`, `noInitialFlush`.
* `typed_tail_chopping_example.qnt`: `tick`, `reply`, `timeoutAfterBackup`
  and `oneOutcome`. A reply stops the actor, and the stopped phase accepts no reply.
* `typed_mini_rate_limiter_example.qnt`: `full`, `acquire`, `nextPermit`,
  `tick` and `queueBounded`.

The Buncher guard requires a nonempty batch before it checks equality.
The deadline rules enumerate the three lookup phases. The limiter rejects
the length-two boundary and the refill consumes precisely the head. -/

namespace TypedTimerExamples

theorem firstItemStartsBatch (limit : Nat) : flushOnAdd 0 limit = false := by
  simp [flushOnAdd]

theorem sizeOneHoldsLaterItems (pending : Nat) (active : pending > 0) :
    flushOnAdd pending 1 = false := by
  cases pending with
  | zero => simp at active
  | succ n => simp [flushOnAdd]

theorem activeBatchFlushesAtSize (pending : Nat) (active : pending > 0) :
    flushOnAdd pending (pending + 1) = true := by
  simp [flushOnAdd, active]

theorem primaryDeadlineStartsBackup : afterDeadline .primary = .backup := rfl

theorem backupDeadlineStops : afterDeadline .backup = .stopped := rfl

theorem stoppedActorIgnoresFurtherDeadlinesAndReplies :
    afterDeadline .stopped = .stopped ∧ acceptsReply .stopped = false := ⟨rfl, rfl⟩

theorem queueRejectsAtCapacity : queueFull 2 = true := rfl

theorem acceptedWaiterStaysWithinCapacity (length : Nat) (bounded : length ≤ 2)
    (accepted : queueFull length = false) : length + 1 ≤ 2 := by
  have notFull : length ≠ 2 := by simpa [queueFull] using accepted
  exact Nat.succ_le_of_lt (Nat.lt_of_le_of_ne bounded notFull)

theorem refillGrantsOnlyOldest {α : Type} (head : α) (tail : List α) :
    refill (head :: tail) = ([head], tail) := rfl

theorem refillOfEmptyQueue {α : Type} : refill ([] : List α) = ([], []) := rfl

end TypedTimerExamples

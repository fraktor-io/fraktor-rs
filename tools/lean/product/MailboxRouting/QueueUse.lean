/-
Proofs about `QueueUseWord` (`crates/actor/domain/src/dispatch/mailbox/queue_use_word.rs`, #3553),
against the Spec translated from
`crates/actor/kernel/specs/interface/mailbox_type_owner_contract.qnt`:

| Quint spec | item | theorem |
|---|---|---|
| `mailbox_type_owner_contract.qnt` | an actor that has its queue | `queue_use_new_refines` |
| `mailbox_type_owner_contract.qnt` | `queue` | `queue_use_is_over_refines` |
| `mailbox_type_owner_contract.qnt` | `inside` | `queue_use_uses_refines` |
| `mailbox_type_owner_contract.qnt` | `entered` | `queue_use_entered_refines` |
| `mailbox_type_owner_contract.qnt` | `left` | `queue_use_left_refines` |
| `mailbox_type_owner_contract.qnt` | `closed` | `queue_use_released_refines` |
| `mailbox_type_owner_contract.qnt` | `aQueueInUseStays` | `queue_use_stays_while_in_use` |
| `mailbox_type_owner_contract.qnt` | `aClosedActorHasNoQueue` | `queue_use_goes_once` |

The word is `2 * inside + closed`, and every word of 32 bits stands for one state and no two for the
same (`queue_use_word_is_its_state`), so the theorems hold for all of them.

`CustomQueue` makes each step with one atomic operation. The word is therefore the new word after a
list of steps, in the order in which the atomic cell took them, and a theorem about every list of steps
holds for every interleaving of the threads.
-/
import RestartHistory.Funs
import MailboxRouting.Spec

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain
open MailboxRouting.Spec

abbrev RustQueueUseWord := dispatch.mailbox.queue_use_word.QueueUseWord

/-- What a word stands for. -/
def absQueueUse (w : RustQueueUseWord) : QueueUse :=
  { closed := decide (w.val % 2 = 1)
    inside := w.val / 2 }

/- Informal: no two words stand for the same state. -/
theorem queue_use_word_is_its_state (v w : RustQueueUseWord) (h : absQueueUse v = absQueueUse w) :
    v = w := by
  simp only [absQueueUse, QueueUse.mk.injEq, decide_eq_decide] at h
  obtain ⟨hclosed, hinside⟩ := h
  apply UScalar.eq_of_val_eq
  by_cases hv : v.val % 2 = 1
  · have hw := hclosed.mp hv
    scalar_tac
  · have hw : ¬ w.val % 2 = 1 := fun hw => hv (hclosed.mpr hw)
    scalar_tac

/-! ## Queries -/

/- Informal: only the word 1 says that the queue is gone. -/
theorem queue_use_gone_iff (w : RustQueueUseWord) : (absQueueUse w).hasQueue = false ↔ w.val = 1 := by
  simp only [absQueueUse, QueueUse.hasQueue, Bool.or_eq_false_iff, Bool.not_eq_false',
    decide_eq_true_eq, ne_eq]
  constructor
  · rintro ⟨hclosed, hinside⟩
    scalar_tac
  · intro h
    constructor <;> scalar_tac

/- Informal: the word is over exactly when the queue is gone. -/
theorem queue_use_is_over_refines (w : RustQueueUseWord) :
    dispatch.mailbox.queue_use_word.QueueUseWord.is_over w = ok (!(absQueueUse w).hasQueue) := by
  unfold dispatch.mailbox.queue_use_word.QueueUseWord.is_over
  simp only [global_simps]
  congr 1
  rw [Bool.eq_iff_iff, Bool.not_eq_true', queue_use_gone_iff, decide_eq_true_eq]
  constructor
  · intro h
    rw [h]
    decide
  · intro h
    exact UScalar.eq_of_val_eq (by simpa using h)

/- Informal: the bits from 1 up count the callers inside. -/
theorem queue_use_uses_refines (w : RustQueueUseWord) :
    dispatch.mailbox.queue_use_word.QueueUseWord.uses w ⦃ n => n.val = (absQueueUse w).inside ⦄ := by
  unfold dispatch.mailbox.queue_use_word.QueueUseWord.uses absQueueUse
  simp only [global_simps]
  step as ⟨n, hn⟩
  rw [hn]

/-! ## Steps -/

/- Informal: a new mailbox is open, and nobody is inside its queue. -/
theorem queue_use_new_refines :
    dispatch.mailbox.queue_use_word.QueueUseWord.new ⦃ w => absQueueUse w = QueueUse.start ⦄ := by
  unfold dispatch.mailbox.queue_use_word.QueueUseWord.new
  simp [absQueueUse, QueueUse.start]

/- Informal: a caller enters unless the queue is gone or the count is full. -/
theorem queue_use_entered_refines (w : RustQueueUseWord) :
    dispatch.mailbox.queue_use_word.QueueUseWord.entered w
      ⦃ o => o.map absQueueUse = (absQueueUse w).entered ⦄ := by
  unfold dispatch.mailbox.queue_use_word.QueueUseWord.entered
  rw [queue_use_is_over_refines]
  simp only [global_simps, bind_ok]
  cases hqueue : (absQueueUse w).hasQueue
  · simp [QueueUse.entered, hqueue]
  · simp only [Bool.not_true, Bool.false_eq_true, ite_false]
    step as ⟨limit, hlimit⟩
    · simp [U32.rMax]
    simp only [U32.rMax] at hlimit
    by_cases hfull : w > limit
    · have hcount : ¬ (absQueueUse w).inside < QueueUse.maxInside := by
        simp only [absQueueUse, QueueUse.maxInside]
        scalar_tac
      simp [hfull, hcount, QueueUse.entered]
    · simp only [hfull, ite_false]
      step as ⟨next, hnext⟩
      have hcount : (absQueueUse w).inside < QueueUse.maxInside := by
        simp only [absQueueUse, QueueUse.maxInside]
        scalar_tac
      have hclosed : next.val % 2 = w.val % 2 := by scalar_tac
      have hinside : next.val / 2 = w.val / 2 + 1 := by scalar_tac
      simp only [QueueUse.entered, hqueue, hcount, and_self, ite_true, Option.map_some]
      simp [absQueueUse, hclosed, hinside]

/- Informal: a caller leaves, and the word of a queue without callers stays. -/
theorem queue_use_left_refines (w : RustQueueUseWord) :
    dispatch.mailbox.queue_use_word.QueueUseWord.left w
      ⦃ w' => absQueueUse w' = (absQueueUse w).after .leave ⦄ := by
  unfold dispatch.mailbox.queue_use_word.QueueUseWord.left
  simp only [global_simps]
  by_cases hzero : w < 2#u32
  · have hinside : w.val / 2 = 0 := by scalar_tac
    simp only [hzero, ite_true, WP.spec_ok, absQueueUse, QueueUse.after, hinside]
  · simp only [hzero, ite_false]
    step as ⟨next, hnext⟩
    have hclosed : next.val % 2 = w.val % 2 := by scalar_tac
    have hinside : next.val / 2 = w.val / 2 - 1 := by scalar_tac
    simp [absQueueUse, QueueUse.after, hclosed, hinside]

/- Informal: a close keeps the callers that are inside, and a second one changes nothing. -/
theorem queue_use_released_refines (w : RustQueueUseWord) :
    dispatch.mailbox.queue_use_word.QueueUseWord.released w
      ⦃ w' => absQueueUse w' = (absQueueUse w).after .close ⦄ := by
  unfold dispatch.mailbox.queue_use_word.QueueUseWord.released
  simp only [global_simps]
  step as ⟨bit, hbit⟩
  by_cases hclosed : bit = 1#u32
  · have hval : w.val % 2 = 1 := by
      rw [hclosed] at hbit
      scalar_tac
    simp [hclosed, absQueueUse, QueueUse.after, hval]
  · have hval : w.val % 2 = 0 := by
      have hne : bit.val ≠ 1 := fun h => hclosed (UScalar.eq_of_val_eq (by simpa using h))
      scalar_tac
    simp only [hclosed, ite_false]
    step as ⟨next, hnext⟩
    have hbitSet : next.val % 2 = 1 := by scalar_tac
    have hinside : next.val / 2 = w.val / 2 := by scalar_tac
    simp [absQueueUse, QueueUse.after, hbitSet, hinside]

/-! ## Every order of the steps -/

/-- What the atomic shell does with the word in one step. An entry that is refused leaves it. -/
def queueUseStep (w : RustQueueUseWord) : QueueUseStep → Result RustQueueUseWord
  | .enter => do
    let o ← dispatch.mailbox.queue_use_word.QueueUseWord.entered w
    ok (o.getD w)
  | .leave => dispatch.mailbox.queue_use_word.QueueUseWord.left w
  | .close => dispatch.mailbox.queue_use_word.QueueUseWord.released w

theorem queue_use_step_refines (w : RustQueueUseWord) (s : QueueUseStep) :
    queueUseStep w s ⦃ w' => absQueueUse w' = (absQueueUse w).after s ⦄ := by
  cases s
  · unfold queueUseStep
    apply WP.spec_bind (queue_use_entered_refines w)
    intro o ho
    simp only [WP.spec_ok, QueueUse.after, ← ho]
    cases o <;> simp
  · exact queue_use_left_refines w
  · exact queue_use_released_refines w

/-- The word after a list of steps, in the order of the atomic cell. -/
def queueUseSteps (w : RustQueueUseWord) : List QueueUseStep → Result RustQueueUseWord
  | [] => ok w
  | s :: rest => do
    let next ← queueUseStep w s
    queueUseSteps next rest

/- Informal: no step ever fails, and any order of them follows the model. -/
theorem queue_use_steps_refine (steps : List QueueUseStep) (w : RustQueueUseWord) :
    queueUseSteps w steps ⦃ w' => absQueueUse w' = steps.foldl QueueUse.after (absQueueUse w) ⦄ := by
  induction steps generalizing w with
  | nil => simp [queueUseSteps]
  | cons s rest ih =>
    unfold queueUseSteps
    apply WP.spec_bind (queue_use_step_refines w s)
    intro next hnext
    apply WP.spec_mono (ih next)
    intro last hlast
    rw [hlast, hnext, List.foldl_cons]

/- Informal: a queue that is gone never comes back, and nobody enters it, whatever comes after. So the
one step that makes the word over is the only one, and its caller alone drops the queue. -/
theorem queue_use_goes_once (m : QueueUse) (h : m.hasQueue = false) (steps : List QueueUseStep) :
    m.entered = none ∧ steps.foldl QueueUse.after m = m := by
  have hentered : m.entered = none := by simp [QueueUse.entered, h]
  simp only [QueueUse.hasQueue, Bool.or_eq_false_iff, Bool.not_eq_false', decide_eq_false_iff_not,
    ne_eq, Decidable.not_not] at h
  obtain ⟨hclosed, hinside⟩ := h
  have hstep : ∀ s, m.after s = m := by
    intro s
    cases s
    · simp [QueueUse.after, hentered]
    · cases m
      simp_all [QueueUse.after]
    · cases m
      simp_all [QueueUse.after]
  refine ⟨hentered, ?_⟩
  induction steps with
  | nil => rfl
  | cons s rest ih => rw [List.foldl_cons, hstep s, ih]

/- Informal: the queue goes with a close that finds nobody inside, or with the last caller that leaves
a closed mailbox, and with no other step. -/
theorem queue_use_stays_while_in_use (m : QueueUse) (h : m.hasQueue = true) (s : QueueUseStep) :
    (m.after s).hasQueue = false ↔
      (s = .close ∧ m.inside = 0) ∨ (s = .leave ∧ m.closed = true ∧ m.inside = 1) := by
  obtain ⟨closed, inside⟩ := m
  cases s
  · simp only [QueueUse.after, QueueUse.entered, h, true_and]
    by_cases hfull : inside < QueueUse.maxInside
    · simp [hfull, QueueUse.hasQueue]
    · simp [hfull, h]
  · cases closed
    · simp [QueueUse.after, QueueUse.hasQueue]
    · have hinside : inside ≠ 0 := by simpa [QueueUse.hasQueue] using h
      simp only [QueueUse.after, QueueUse.hasQueue]
      simp
      scalar_tac
  · by_cases hinside : inside = 0 <;> simp [QueueUse.after, QueueUse.hasQueue, hinside]

/- Informal: whoever enters and leaves again changes nothing. -/
theorem queue_use_leave_undoes_enter (m next : QueueUse) (h : m.entered = some next) :
    next.after .leave = m := by
  unfold QueueUse.entered at h
  split at h
  · simp only [Option.some.injEq] at h
    simp [← h, QueueUse.after]
  · simp at h

end MailboxRouting.Proofs

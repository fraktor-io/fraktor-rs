/-
Source: `crates/actor/kernel/specs/interface/actor_event_bus_order_contract.qnt` (#109).
`blocksSequence` determines whether `stopWith`, `unsubscribeAll` or registration
of a stopped actor creates a gap. The `subscribe` and `unsubscribeWith` actions
gate watch changes on this state. `unsubscribeEmitsUnregisterDebug` excludes
unregister logs after the gap.
-/
import RestartHistory.Funs
import NotificationSequence.Spec

namespace NotificationSequence.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustSequence := event.notification_sequence.NotificationSequence

/-- Project the extracted sequence onto Quint's `sequenceBlocked`. -/
def blocked : RustSequence → Bool
  | .InOrder => false
  | .Blocked => true

/- Each incoming sequence has two possible classifier outcomes. Compare the
extracted successor with the Quint disjunction in all four cases. -/
theorem dissociation_refines (s : RustSequence) (removed : Bool) :
    ∃ next, event.notification_sequence.NotificationSequence.after_dissociation s removed = ok next ∧
      blocked next = Spec.blocksSequence (blocked s) removed := by
  cases s <;> cases removed <;> exact ⟨_, rfl, rfl⟩

/- Either outcome of a later classifier lookup leaves the missing number unfilled. -/
theorem blocking_is_permanent (removed : Bool) :
    event.notification_sequence.NotificationSequence.after_dissociation .Blocked removed = ok .Blocked := by
  cases removed <;> rfl

/- Register and Unregister use the same guard for a new or removed pair. -/
theorem watch_processing_refines (s : RustSequence) :
    event.notification_sequence.NotificationSequence.processes_notifications s =
      ok (Spec.processesNotification (blocked s)) := by
  cases s <;> rfl

/- Check both logging settings in each sequence state, including partial removal. -/
theorem unregister_debug_refines (s : RustSequence) (enabled : Bool) :
    event.notification_sequence.NotificationSequence.emits_unregister_debug s enabled =
      ok (Spec.unregisterDebug (blocked s) enabled) := by
  cases s <;> cases enabled <;> rfl

/- Classifier removal precedes Unregister. Even an initially ordered sequence
therefore suppresses that same removal's log and all later watch changes. -/
theorem classifier_removal_stashes_notifications (s : RustSequence) (enabled : Bool) :
    ∃ next, event.notification_sequence.NotificationSequence.after_dissociation s true = ok next ∧
      event.notification_sequence.NotificationSequence.processes_notifications next = ok false ∧
      event.notification_sequence.NotificationSequence.emits_unregister_debug next enabled = ok false := by
  cases s <;> cases enabled <;> exact ⟨_, rfl, rfl, rfl⟩

end NotificationSequence.Proofs

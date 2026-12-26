/-
The notification state in `crates/actor/kernel/specs/interface/actor_event_bus_order_contract.qnt`.
The kernel supplies membership of the removed actor in classifierKeys.
For a stopped subscriber, subscribe includes the newly added classifier.
-/
namespace NotificationSequence.Spec

/-- `blocksSequence` in `stopWith`, `unsubscribeAll` and `subscribe`. -/
def blocksSequence (blocked removedClassifier : Bool) : Bool :=
  blocked || removedClassifier

/-- The notification guard in `subscribe` and `unsubscribeWith` for a changed pair. -/
def processesNotification (blocked : Bool) : Bool := !blocked

/-- `unsubscribeEmitsUnregisterDebug` for a sent Unregister. The Quint model
observes the debug-enabled case. Disabling logging suppresses the observation. -/
def unregisterDebug (blocked debugEnabled : Bool) : Bool :=
  processesNotification blocked && debugEnabled

end NotificationSequence.Spec

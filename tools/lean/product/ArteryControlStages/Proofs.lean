-- SPDX-License-Identifier: Apache-2.0
import ArteryControlStages.Funs

open Aeneas Aeneas.Std Result
open fraktor_remote_kernel_domain.artery_control_stage.control_priority_decision
open fraktor_remote_kernel_domain.artery_control_stage.inbound_control_route

open fraktor_remote_kernel_domain.artery_control_stage.delivery_deadline

namespace ArteryControlStages

/-- Pekko v2.0.0 Control.scala:220-242. A fresh inlet element can use demand exactly when
the buffer is empty. The outlet waits only when neither producer has an element. -/
theorem outbound_arbitration (queued offered : Bool) :
    (next_outbound_slot queued offered = ok .EmitControl ↔ queued = true) ∧
    (next_outbound_slot queued offered = ok .EmitSysMsg ↔ offered = true ∧ queued = false) ∧
    (next_outbound_slot queued offered = ok .Wait ↔ offered = false ∧ queued = false) := by
  cases queued <;> cases offered <;> simp [next_outbound_slot]

/-- Pekko v2.0.0 Control.scala:134-157. Observer membership never affects which elements
reach the dispatcher. A control is consumed even when the observer list is empty. -/
theorem observer_isolation (control attached : Bool) :
    (route_inbound_control control attached = ok .ForwardToNextStage ↔ control = false) ∧
    (route_inbound_control control attached = ok .NotifyObservers ↔ attached = true ∧ control = true) ∧
    (route_inbound_control control attached = ok .DropUnobservedControl ↔ attached = false ∧ control = true) := by
  cases control <;> cases attached <;> simp [route_inbound_control]

/-- Pekko v2.0.0 SystemMessageDelivery.scala:295-300. A send is safe through the
deadline itself. An empty window never times out, regardless of the clock. -/
theorem expiry_requires_overdue_delivery (pending : Bool) (elapsed limit : I64) :
    (delivery_expired pending elapsed limit = ok false ↔
      pending = false ∨ elapsed ≤ limit) ∧
    (delivery_expired pending elapsed limit = ok true ↔
      pending = true ∧ limit < elapsed) := by
  cases pending <;> simp [delivery_expired, gt_iff_lt]

end ArteryControlStages

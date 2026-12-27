-- SPDX-License-Identifier: Apache-2.0
import ArteryControlStages.Funs

open Aeneas Aeneas.Std Result
open fraktor_remote_kernel_domain.artery_control_stage.control_priority_decision
open fraktor_remote_kernel_domain.artery_control_stage.inbound_control_route

open fraktor_remote_kernel_domain.artery_control_stage.delivery_deadline
open fraktor_remote_kernel_domain.artery_control_stage.incarnation_decision
open fraktor_remote_kernel_domain.artery_control_stage.unsequenced_decision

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

/-- Pekko v2.0.0 SystemMessageDelivery.scala:274-277. A handshake request goes out exactly when the
outlet has demand. It is never queued, and the resend queue has no influence. -/
theorem handshake_never_waits (available resending : Bool) :
    (route_unsequenced true available resending = ok .Push ↔ available = true) ∧
    (route_unsequenced true available resending = ok .Discard ↔ available = false) ∧
    route_unsequenced true available resending ≠ ok .Queue := by
  cases available <;> cases resending <;> simp [route_unsequenced]

/-- Pekko v2.0.0 SystemMessageDelivery.scala:284-291. No other message is lost, and one that goes out
at once overtakes nothing in the resend queue. -/
theorem other_messages_keep_order (available resending : Bool) :
    (route_unsequenced false available resending = ok .Push ↔ resending = false ∧ available = true) ∧
    (route_unsequenced false available resending = ok .Queue ↔ resending = true ∨ available = false) ∧
    route_unsequenced false available resending ≠ ok .Discard := by
  cases available <;> cases resending <;> simp [route_unsequenced]

/-- Pekko v2.0.0 SystemMessageDelivery.scala:246-254. Messages are given up exactly when numbers were
given out for another incarnation, in either direction. The first number belongs to the current peer. -/
theorem only_stale_numbering_is_cleared (numbered : Bool) (observed current : U32) :
    (incarnation_step numbered observed current = ok .Clear ↔ numbered = true ∧ observed ≠ current) ∧
    (incarnation_step numbered observed current = ok .Keep ↔ numbered = true ∧ observed = current) ∧
    (incarnation_step numbered observed current = ok .Adopt ↔ numbered = false) := by
  cases numbered <;> by_cases h : observed = current <;> simp [incarnation_step, h]

end ArteryControlStages

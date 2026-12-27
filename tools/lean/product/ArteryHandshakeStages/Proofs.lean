import ArteryHandshakeStages.Funs

open Aeneas.Std
open fraktor_remote_kernel_domain.artery_handshake_stage
open inbound_admission_decision termination_hint_decision

namespace ArteryHandshakeStages.Proofs

-- ArteryTransport.scala:918-934. Only the control reply starts a deadline.
theorem harmless_quarantine_only_on_control_stream (control sender : Bool) :
    on_termination_hint control sender = .ok .ReplyAndScheduleHarmlessQuarantine ↔
      control = true ∧ sender = true := by
  cases control <;> cases sender <;> simp [on_termination_hint]

-- ArteryTransport.scala:922-932. Missing senders cannot be acknowledged.
theorem reply_obligations (control sender : Bool) :
    (on_termination_hint control sender = .ok .LogMissingSender ↔ sender = false) ∧
    (on_termination_hint control sender = .ok .ReplyOnly ↔ sender = true ∧ control = false) := by
  cases control <;> cases sender <;> simp [on_termination_hint]

-- InboundQuarantineCheck.scala:43-76. Isolation holds on both kinds of stream.
theorem quarantined_origin_never_forwarded (known handshake control : Bool) :
    decide_inbound_gate known handshake true control ≠ .ok .Forward := by
  cases known <;> cases handshake <;> cases control <;> simp [decide_inbound_gate]

-- InboundHandshakeSpec.scala:95-113. No data is admitted before registration.
theorem non_handshake_dropped_before_completion (retired control : Bool) :
    decide_inbound_gate false false retired control = .ok .DropUnauthenticated := by
  cases retired <;> cases control <;> simp [decide_inbound_gate]

-- Handshake.scala:247-287,318-335 and InboundQuarantineCheck.scala:43-76.
theorem gate_obligations (known handshake retired control : Bool) :
    (decide_inbound_gate known handshake retired control = .ok .Forward ↔
      known = true ∧ retired = false ∧ handshake = false) ∧
    (decide_inbound_gate known handshake retired control = .ok .CompleteHandshake ↔ handshake = true) ∧
    (decide_inbound_gate known handshake retired control = .ok .DropAndNotifyQuarantined ↔
      known = true ∧ retired = true ∧ handshake = false) := by
  cases known <;> cases handshake <;> cases retired <;> cases control <;> simp [decide_inbound_gate]

-- InboundQuarantineCheck.scala:47-84. Neither a heartbeat nor a notice can trigger a reply.
theorem notice_suppression (harmless propagate heartbeat notice : Bool) :
    notify_quarantine harmless propagate heartbeat notice =
      .ok (decide (heartbeat = false ∧ notice = false ∧ (harmless = true → propagate = true))) := by
  cases harmless <;> cases propagate <;> cases heartbeat <;> cases notice <;> simp [notify_quarantine]

end ArteryHandshakeStages.Proofs

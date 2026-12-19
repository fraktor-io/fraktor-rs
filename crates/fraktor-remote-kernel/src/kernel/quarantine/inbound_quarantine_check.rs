// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Inbound quarantine filter stage and the inbound envelope metadata it inspects
//! (`InboundQuarantineCheck.scala:43-83`, `Codecs.scala:511-522`).
//!
//! Inbound quarantine filter stage (`InboundQuarantineCheck.scala:43-83`).

mod inbound_envelope_origin;
mod inbound_packet;
mod inbound_packet_kind;
mod inbound_quarantine_decision;
mod inbound_quarantine_envelope;
mod quarantine_origin_policy;

pub use inbound_envelope_origin::InboundEnvelopeOrigin;
pub use inbound_packet::InboundPacket;
pub use inbound_packet_kind::InboundPacketKind;
pub use inbound_quarantine_decision::InboundQuarantineDecision;
pub use inbound_quarantine_envelope::InboundQuarantineEnvelope;
pub use quarantine_origin_policy::QuarantineOriginPolicy;

/// Drops inbound envelopes from quarantined UIDs and decides whether to reply with `Quarantined`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboundQuarantineCheck;

impl InboundQuarantineCheck {
  /// Whether dropping `packet` under `policy` triggers a `Quarantined` control reply.
  ///
  /// Replies are suppressed for `Heartbeat` and `Quarantined` messages, and for harmlessly
  /// quarantined peers unless `propagate_harmless` is enabled
  /// (`InboundQuarantineCheck.scala:47-83`).
  #[must_use]
  pub const fn can_reply(policy: QuarantineOriginPolicy, packet: &InboundPacket) -> bool {
    matches!(packet.kind(), InboundPacketKind::Payload) && (packet.propagate_harmless() || !policy.is_harmless())
  }

  /// Evaluates `envelope` against the `policy` of its originating association.
  ///
  /// Envelopes from non-quarantined origins, including unknown origins before handshake
  /// completion (`InboundQuarantineCheck.scala:75-77`), are delivered. Envelopes from quarantined
  /// UIDs are dropped across all lanes (`Control`, `Ordinary`, `Large`) and trigger a
  /// `Quarantined` control reply only when [`Self::can_reply`] holds.
  #[must_use]
  pub const fn check(policy: QuarantineOriginPolicy, envelope: InboundQuarantineEnvelope) -> InboundQuarantineDecision {
    let delivered = !policy.is_quarantined();
    let replied = policy.is_quarantined() && Self::can_reply(policy, envelope.packet());
    InboundQuarantineDecision::new(envelope, delivered, replied)
  }
}

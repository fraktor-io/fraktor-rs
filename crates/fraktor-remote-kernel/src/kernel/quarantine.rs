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

//! Artery quarantine state machine, UID quarantine registry, and inbound quarantine check
//! (`ArteryTransport.scala:108-229,961-991`, `Association.scala:289-341,399-411,549-678,1210-1263`,
//! `InboundQuarantineCheck.scala:43-83`).

mod inbound_envelope_origin;
mod inbound_packet;
mod inbound_packet_kind;
mod inbound_quarantine_check;
mod inbound_quarantine_decision;
mod inbound_quarantine_envelope;
mod quarantine_association;
mod quarantine_notice;
mod quarantine_origin_policy;
mod quarantine_send_outcome;
mod quarantine_stream_state;

pub use inbound_envelope_origin::InboundEnvelopeOrigin;
pub use inbound_packet::InboundPacket;
pub use inbound_packet_kind::InboundPacketKind;
pub use inbound_quarantine_check::InboundQuarantineCheck;
pub use inbound_quarantine_decision::InboundQuarantineDecision;
pub use inbound_quarantine_envelope::InboundQuarantineEnvelope;
pub use quarantine_association::QuarantineAssociation;
pub use quarantine_notice::QuarantineNotice;
pub use quarantine_origin_policy::QuarantineOriginPolicy;
pub use quarantine_send_outcome::QuarantineSendOutcome;
pub use quarantine_stream_state::QuarantineStreamState;

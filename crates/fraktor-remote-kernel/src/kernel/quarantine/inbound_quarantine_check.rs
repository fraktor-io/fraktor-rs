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

mod decision;
mod envelope;
mod envelope_origin;
mod inbound_quarantine_check_value;
mod origin_policy;
mod packet;
mod packet_kind;

pub use decision::InboundQuarantineDecision;
pub use envelope::InboundQuarantineEnvelope;
pub use envelope_origin::InboundEnvelopeOrigin;
pub use inbound_quarantine_check_value::InboundQuarantineCheck;
pub use origin_policy::QuarantineOriginPolicy;
pub use packet::InboundPacket;
pub use packet_kind::InboundPacketKind;

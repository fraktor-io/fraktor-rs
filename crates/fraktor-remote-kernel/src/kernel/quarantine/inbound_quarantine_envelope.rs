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

//! Inbound envelope waiting for `InboundQuarantineCheck` (`Codecs.scala:511-522`,
//! `InboundQuarantineCheck.scala:43-76`).

use super::{InboundEnvelopeOrigin, InboundPacket, QuarantineOriginPolicy};

/// An inbound packet paired with its originating association binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboundQuarantineEnvelope {
  packet: InboundPacket,
  origin: InboundEnvelopeOrigin,
}

impl InboundQuarantineEnvelope {
  /// Wraps a packet arriving on the current association.
  #[must_use]
  pub const fn current(packet: InboundPacket) -> Self {
    Self { packet, origin: InboundEnvelopeOrigin::CurrentAssociation }
  }

  /// Creates an envelope with an explicit origin binding.
  #[must_use]
  pub const fn new(packet: InboundPacket, origin: InboundEnvelopeOrigin) -> Self {
    Self { packet, origin }
  }

  /// The packet carried by this envelope.
  #[must_use]
  pub const fn packet(&self) -> &InboundPacket {
    &self.packet
  }

  /// Origin association binding.
  #[must_use]
  pub const fn origin(&self) -> InboundEnvelopeOrigin {
    self.origin
  }

  /// Detaches this envelope from the current association, freezing `policy` if it still pointed
  /// at the live association.
  #[must_use]
  pub const fn detach(self, policy: QuarantineOriginPolicy) -> Self {
    match self.origin {
      | InboundEnvelopeOrigin::CurrentAssociation => {
        Self { packet: self.packet, origin: InboundEnvelopeOrigin::RemovedAssociation(policy) }
      },
      | InboundEnvelopeOrigin::RemovedAssociation(_) => self,
    }
  }
}

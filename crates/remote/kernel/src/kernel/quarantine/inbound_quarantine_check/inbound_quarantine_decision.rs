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

//! Result of `InboundQuarantineCheck` for one inbound envelope
//! (`InboundQuarantineCheck.scala:43-83`).

use fraktor_actor_kernel_domain::actor::Address;

use super::InboundQuarantineEnvelope;
use crate::kernel::{control::UniqueAddress, quarantine::Quarantined};

/// Outcome of checking one inbound envelope against its association's quarantine state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboundQuarantineDecision {
  envelope: InboundQuarantineEnvelope,
  delivered: bool,
  replied: bool,
}

impl InboundQuarantineDecision {
  /// Creates a quarantine check decision.
  #[must_use]
  pub const fn new(envelope: InboundQuarantineEnvelope, delivered: bool, replied: bool) -> Self {
    Self { envelope, delivered, replied }
  }

  /// The checked envelope with its origin binding preserved.
  #[must_use]
  pub const fn envelope(&self) -> &InboundQuarantineEnvelope {
    &self.envelope
  }

  /// Whether the envelope is forwarded downstream.
  #[must_use]
  pub const fn delivered(&self) -> bool {
    self.delivered
  }

  /// Whether a `Quarantined` control reply is sent back to the remote address.
  #[must_use]
  pub const fn replied(&self) -> bool {
    self.replied
  }

  /// Builds the `Quarantined` control reply when [`Self::replied`] is `true`, targeting
  /// `remote_address` with the dropped packet's `origin_uid`.
  #[must_use]
  pub fn quarantined_reply(&self, local_address: UniqueAddress, remote_address: Address) -> Option<Quarantined> {
    self
      .replied
      .then(|| Quarantined::new(local_address, UniqueAddress::new(remote_address, self.envelope.packet().origin_uid())))
  }
}

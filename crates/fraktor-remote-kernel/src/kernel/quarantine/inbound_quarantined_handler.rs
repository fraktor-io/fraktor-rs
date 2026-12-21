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

//! Inbound `Quarantined` control message handler (`ArteryTransport.scala:591-599`).

use fraktor_remote_kernel_domain::quarantine::QuarantinedNoticeDecision;

use super::{Quarantined, ThisActorSystemQuarantinedEvent};
use crate::kernel::control::UniqueAddress;

/// Handles inbound `Quarantined` control messages and publishes
/// [`ThisActorSystemQuarantinedEvent`] when the target matches the local [`UniqueAddress`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundQuarantinedHandler {
  local_address: UniqueAddress,
}

impl InboundQuarantinedHandler {
  /// Creates a handler bound to the local actor system's [`UniqueAddress`].
  #[must_use]
  pub const fn new(local_address: UniqueAddress) -> Self {
    Self { local_address }
  }

  /// Local actor system's [`UniqueAddress`] (address and UID).
  #[must_use]
  pub const fn local_address(&self) -> &UniqueAddress {
    &self.local_address
  }

  /// Evaluates an inbound `Quarantined` control message (`ArteryTransport.scala:591-599`).
  ///
  /// Delegates target matching to [`QuarantinedNoticeDecision::evaluate`], returning
  /// `Some(ThisActorSystemQuarantinedEvent)` only when `message.to()` equals
  /// [`Self::local_address`] (both address and UID). Notices targeting a different address or
  /// a stale incarnation UID are ignored.
  #[must_use]
  pub fn handle(&self, message: &Quarantined) -> Option<ThisActorSystemQuarantinedEvent> {
    let address_matches = message.to().address() == self.local_address.address();
    let decision = QuarantinedNoticeDecision::evaluate(address_matches, self.local_address.uid(), message.to().uid());
    decision
      .should_publish()
      .then(|| ThisActorSystemQuarantinedEvent::new(self.local_address.clone(), message.from().clone()))
  }

  /// Evaluates an inbound `Quarantined` control message and invokes `publish` if it targets the
  /// local system.
  ///
  /// Returns `true` when [`ThisActorSystemQuarantinedEvent`] was published.
  pub fn handle_with(&self, message: &Quarantined, publish: impl FnOnce(ThisActorSystemQuarantinedEvent)) -> bool {
    if let Some(event) = self.handle(message) {
      publish(event);
      true
    } else {
      false
    }
  }
}

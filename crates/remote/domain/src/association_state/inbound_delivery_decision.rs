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

//! Pure delivery decision for every inbound message that is not part of the handshake
//! (`Handshake.scala:318-335`, `InboundQuarantineCheck.scala:43-76`, `Association.scala:1178-1205`).

use super::UidQuarantineStatus;

/// Whether an inbound message, other than one of the handshake, is delivered.
///
/// Pekko knows an association by every UID that its peer has completed a handshake with, until the
/// registry removes the association. A message of an earlier UID is therefore delivered like one of
/// the current UID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboundDeliveryDecision {
  /// The UID is registered for an association and is not quarantined there.
  Deliver,
  /// The UID is not registered in `associationsByUid`: its handshake is not completed, or its
  /// association was removed.
  DropUnknownOrigin,
  /// The UID is quarantined (`harmless = false`).
  DropQuarantined,
  /// The UID is harmlessly quarantined (`harmless = true`).
  DropHarmlessQuarantined,
}

impl InboundDeliveryDecision {
  /// Decides about a message from its origin UID alone (`Codecs.scala:428`).
  ///
  /// `owner_status` is the quarantine status of that UID on the association that `associationsByUid` holds
  /// for it, or `None` when there is no such association. The UID need not be the current one of the peer,
  /// and the connection that carried the message is no input. The registration is checked before the
  /// quarantine, as `InboundHandshake` comes before `InboundQuarantineCheck` (`ArteryTransport.scala:961-969`).
  #[must_use]
  pub const fn evaluate(owner_status: Option<UidQuarantineStatus>) -> Self {
    match owner_status {
      | None => Self::DropUnknownOrigin,
      | Some(UidQuarantineStatus::NotQuarantined) => Self::Deliver,
      | Some(UidQuarantineStatus::HarmlessQuarantined) => Self::DropHarmlessQuarantined,
      | Some(UidQuarantineStatus::Quarantined) => Self::DropQuarantined,
    }
  }

  /// Whether the decision allows normal delivery.
  #[must_use]
  pub const fn is_delivered(&self) -> bool {
    matches!(self, Self::Deliver)
  }
}

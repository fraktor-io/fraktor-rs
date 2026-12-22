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

//! Pure inbound normal-message delivery decision combining registry UID ownership,
//! association peer UID, and quarantine state (`Association.scala:1184-1204`,
//! `InboundQuarantineCheck.scala:31-55`, `Handshake.scala:318-335`).

use super::UidQuarantineStatus;

/// Whether an inbound user message from `origin_uid` on `connection_association` is delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboundDeliveryDecision {
  /// The UID is owned by `connection_association`, matches the active `peer_uid`, and is not
  /// quarantined.
  Deliver,
  /// The UID is not registered in `associationsByUid`, or does not match the active `peer_uid`
  /// (for example before handshake completion or after an incarnation update).
  DropUnknownOrigin,
  /// The UID is owned by a different remote association (cross-association UID collision).
  DropUidOwnerMismatch,
  /// The UID is quarantined (`harmless = false`).
  DropQuarantined,
  /// The UID is harmlessly quarantined (`harmless = true`).
  DropHarmlessQuarantined,
}

impl InboundDeliveryDecision {
  /// Evaluates whether a normal inbound message from `origin_uid` arriving on
  /// `connection_association` may be delivered.
  #[must_use]
  pub const fn evaluate(
    origin_uid: u64,
    connection_association: u32,
    registered_owner: Option<u32>,
    peer_uid: Option<u64>,
    quarantine_status: UidQuarantineStatus,
  ) -> Self {
    match registered_owner {
      | None => Self::DropUnknownOrigin,
      | Some(owner) if owner != connection_association => Self::DropUidOwnerMismatch,
      | Some(_) => match quarantine_status {
        | UidQuarantineStatus::Quarantined => Self::DropQuarantined,
        | UidQuarantineStatus::HarmlessQuarantined => Self::DropHarmlessQuarantined,
        | UidQuarantineStatus::NotQuarantined => match peer_uid {
          | Some(peer) if peer == origin_uid => Self::Deliver,
          | _ => Self::DropUnknownOrigin,
        },
      },
    }
  }

  /// Whether the decision allows normal delivery.
  #[must_use]
  pub const fn is_delivered(&self) -> bool {
    matches!(self, Self::Deliver)
  }
}

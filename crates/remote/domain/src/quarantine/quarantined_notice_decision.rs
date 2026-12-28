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

//! Pure publication decision for inbound `Quarantined` control notices
//! (`ArteryTransport.scala:591-599`).

/// Publication outcome when an inbound `Quarantined` control notice arrives on the control lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantinedNoticeDecision {
  /// Both the target address and target incarnation UID match the local system; publish
  /// `ThisActorSystemQuarantinedEvent`.
  Publish,
  /// Either the target address or the target incarnation UID differs from the local system;
  /// ignore the notice without publishing.
  Ignore,
}

impl QuarantinedNoticeDecision {
  /// Evaluates whether an inbound `Quarantined` notice targeting `target_uid` (with
  /// `address_matches` indicating `message.to().address() == local.address()`) publishes
  /// `ThisActorSystemQuarantinedEvent` for the local incarnation `local_uid`.
  #[must_use]
  pub const fn evaluate(address_matches: bool, local_uid: u64, target_uid: u64) -> Self {
    if address_matches && target_uid == local_uid {
      Self::Publish
    } else {
      Self::Ignore
    }
  }

  /// Whether this decision publishes `ThisActorSystemQuarantinedEvent`.
  #[must_use]
  pub const fn should_publish(self) -> bool {
    matches!(self, Self::Publish)
  }
}

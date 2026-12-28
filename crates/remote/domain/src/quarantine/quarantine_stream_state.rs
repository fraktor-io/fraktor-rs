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

//! Stream lifecycle state of an association under quarantine
//! (`Association.scala:624-678,1210-1263`).

/// Lifecycle state of the outbound lanes for an association.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineStreamState {
  /// Outbound lanes are active and able to send permitted traffic.
  Active,
  /// Outbound lanes were stopped after the idle deadline while quarantine markers remain retained.
  Idle,
  /// The association was removed from the transport registry after the unused deadline.
  Removed,
}

impl QuarantineStreamState {
  /// Whether the association parks a new inbound envelope before `InboundQuarantineCheck`: a
  /// removed association is detached from the registry and parks nothing, and a live one parks
  /// only into an empty slot.
  #[must_use]
  pub const fn admits_inbound(self, slot_occupied: bool) -> bool {
    match self {
      | QuarantineStreamState::Active | QuarantineStreamState::Idle => !slot_occupied,
      | QuarantineStreamState::Removed => false,
    }
  }
}

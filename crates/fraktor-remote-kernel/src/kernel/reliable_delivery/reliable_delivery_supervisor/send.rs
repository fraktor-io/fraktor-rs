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

//! Outbound send envelope handled by `ReliableDeliverySupervisor`.

/// Outbound message envelope passed through `ReliableDeliverySupervisor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliverySend {
  /// Opaque message identifier.
  pub message_id: u64,
  /// Whether this envelope carries a system message.
  pub is_system: bool,
  /// Assigned sequence number, if any.
  pub seq: Option<u64>,
}

impl DeliverySend {
  /// Creates a system-message send without an assigned sequence number.
  #[must_use]
  pub const fn system(message_id: u64) -> Self {
    Self { message_id, is_system: true, seq: None }
  }

  /// Creates an ordinary user-message send.
  #[must_use]
  pub const fn user(message_id: u64) -> Self {
    Self { message_id, is_system: false, seq: None }
  }

  /// Returns a copy with the given sequence number attached.
  #[must_use]
  pub const fn with_seq(mut self, seq: u64) -> Self {
    self.seq = Some(seq);
    self
  }

  /// Returns a copy with any sequence number cleared (used for dead-letter delivery on stop).
  #[must_use]
  pub const fn without_seq(mut self) -> Self {
    self.seq = None;
    self
  }
}

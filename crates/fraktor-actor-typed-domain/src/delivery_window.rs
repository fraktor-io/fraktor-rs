// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Cumulative demand and acknowledgements for a single local producer.

/// Highest sequence requested from the producer and the last acknowledgement
/// advertised to it. Before the first delivery only sequence one is allowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliveryWindow {
  /// Last sequence confirmed to the producer.
  pub confirmed: u64,
  /// Inclusive upper bound on the producer's sequence numbers.
  pub through: u64,
  /// First sequence of the current consumer session. A restarted consumer starts at
  /// the first unconfirmed sequence instead of one.
  pub first: u64,
}

impl DeliveryWindow {
  /// The producer may send one initial message before receiving a request.
  pub const INITIAL: Self = Self { confirmed: 0, through: 1, first: 1 };

  /// Opens the configured window when the consumer receives the first message.
  #[must_use]
  pub const fn open(size: u32) -> Self {
    Self { confirmed: 0, through: size as u64, first: 1 }
  }

  /// Opens the configured window for a restarted consumer whose first unconfirmed sequence is `first`.
  #[must_use]
  pub const fn open_at(first: u64, size: u32) -> Self {
    Self { confirmed: 0, through: first.saturating_sub(1).saturating_add(size as u64), first }
  }

  /// Returns the next sequence only while demand remains.
  #[must_use]
  pub const fn next(self, sent: u64) -> Option<u64> {
    if sent < self.through {
      Some(sent + 1)
    } else {
      None
    }
  }

  /// Advertises the first confirmation, then extends demand by half a window
  /// whenever that many slots remain.
  #[must_use]
  pub const fn confirm(self, seq: u64, size: u32) -> Self {
    let half = (size / 2) as u64;
    if seq == self.first && seq <= self.through {
      Self { confirmed: seq, through: self.through, first: self.first }
    } else if seq <= self.through && self.through - seq == half {
      Self { confirmed: seq, through: self.through.saturating_add(size as u64 - half), first: self.first }
    } else {
      self
    }
  }

  /// Applies a consumer request, keeping the highest confirmation and the highest
  /// requested limit, so a late request from a replaced consumer never lowers demand.
  #[must_use]
  pub const fn apply_request(self, request: Self) -> Self {
    let confirmed = if request.confirmed > self.confirmed { request.confirmed } else { self.confirmed };
    let through = if request.through > self.through { request.through } else { self.through };
    Self { confirmed, through, first: request.first }
  }

  /// Applies an acknowledgement, which confirms `seq` without requesting more demand.
  /// A late acknowledgement never lowers the confirmation.
  #[must_use]
  pub const fn acknowledge(self, seq: u64) -> Self {
    let confirmed = if seq > self.confirmed { seq } else { self.confirmed };
    Self { confirmed, through: self.through, first: self.first }
  }
}

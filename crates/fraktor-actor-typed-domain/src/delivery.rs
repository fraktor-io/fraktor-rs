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

/// Highest sequence accepted by the consumer and the last acknowledgement
/// advertised to the producer. Before the first delivery only sequence one is allowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliveryWindow {
  /// Last sequence confirmed to the producer.
  pub confirmed: u64,
  /// Inclusive upper bound on the producer's sequence numbers.
  pub through:   u64,
}

impl DeliveryWindow {
  /// The producer may send one initial message before receiving a request.
  pub const INITIAL: Self = Self { confirmed: 0, through: 1 };

  /// Opens the configured window when the consumer receives the first message.
  #[must_use]
  pub const fn open(size: u32) -> Self {
    Self { confirmed: 0, through: size as u64 }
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
    if seq <= self.through && self.through - seq == half {
      Self { confirmed: seq, through: self.through.saturating_add(size as u64 - half) }
    } else if seq == 1 {
      Self { confirmed: seq, through: self.through }
    } else {
      self
    }
  }
}

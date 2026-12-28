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

//! What a consumer controller requests from its producer controller.

/// Highest sequence requested from the producer and the last acknowledgement
/// advertised to it.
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

  /// Opens the configured window at `seq` for a consumer that associates
  /// without resending. Only a message that is marked as the `first` one makes
  /// its confirmation advertise at once, so an unmarked one leaves no first
  /// sequence (`ConsumerControllerImpl.scala:376-391, 565-575`).
  #[must_use]
  pub const fn open_without_resend(seq: u64, size: u32, first: bool) -> Self {
    let window = Self::open_at(seq, size);
    if first {
      window
    } else {
      Self { first: 0, ..window }
    }
  }

  /// Requests half a window, rounded down, after the last message that arrived.
  /// A consumer that does not ask for a resend retries its request this way
  /// (`ConsumerControllerImpl.scala:726`).
  #[must_use]
  pub const fn retry_without_resend(self, received: u64, size: u32) -> Self {
    Self { through: received.saturating_add((size / 2) as u64), ..self }
  }

  /// Advertises the first confirmation, then extends demand by half a window,
  /// rounded down, whenever that many slots remain.
  ///
  /// For a window of zero, `through < first`, so confirming the first message
  /// still advertises `confirmed = first > through`, matching Pekko
  /// `ConsumerControllerImpl.scala:565-574` so the controller fails when
  /// constructing `Request`.
  #[must_use]
  pub const fn confirm(self, seq: u64, size: u32) -> Self {
    let half = (size / 2) as u64;
    if seq == self.first {
      Self { confirmed: seq, through: self.through, first: self.first }
    } else if seq <= self.through && self.through - seq == half {
      Self { confirmed: seq, through: self.through.saturating_add(half), first: self.first }
    } else {
      self
    }
  }

  /// Extends demand by half a window, rounded down, when that many slots remain
  /// after the chunk `seq`, which does not complete its message. Nothing is
  /// confirmed. Returns the window to request, or nothing when no request is due
  /// (`ConsumerControllerImpl.scala:508-526`).
  #[must_use]
  pub const fn collect(self, seq: u64, size: u32) -> Option<Self> {
    let half = (size / 2) as u64;
    if seq <= self.through && self.through - seq == half {
      Some(Self { through: self.through.saturating_add(half), ..self })
    } else {
      None
    }
  }

  /// Returns whether this window satisfies Pekko's `Request` precondition
  /// `confirmedSeqNr <= requestUpToSeqNr` (`ProducerControllerImpl.scala:102-108`).
  #[must_use]
  pub const fn is_request_valid(self) -> bool {
    self.confirmed <= self.through
  }
}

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

//! Pure outbound delivery window for `SystemMessageDelivery`
//! (`SystemMessageDelivery.scala:51-76,96-118,179-213,243-283`).

use super::SeqNo;

/// Pure sequence-number window governing unacknowledged system messages and buffer capacity.
///
/// Tracks `acked` (highest cumulatively acknowledged sequence number), `highest` (highest
/// allocated sequence number), and `capacity` (`system-message-buffer-size`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DeliveryWindow {
  acked: SeqNo,
  highest: SeqNo,
  capacity: u64,
}

impl DeliveryWindow {
  /// Creates an empty delivery window with the given `system-message-buffer-size` capacity.
  #[must_use]
  pub const fn new(capacity: u64) -> Self {
    Self { acked: SeqNo::ZERO, highest: SeqNo::ZERO, capacity }
  }

  /// Highest cumulatively acknowledged sequence number.
  #[must_use]
  pub const fn acked(&self) -> SeqNo {
    self.acked
  }

  /// Highest allocated sequence number in the current incarnation.
  #[must_use]
  pub const fn highest(&self) -> SeqNo {
    self.highest
  }

  /// Configured `system-message-buffer-size` limit.
  #[must_use]
  pub const fn capacity(&self) -> u64 {
    self.capacity
  }

  /// Number of unacknowledged messages currently retained in the window.
  #[must_use]
  pub const fn unacknowledged_count(&self) -> u64 {
    self.highest.distance_from(self.acked)
  }

  /// Returns `true` when no unacknowledged messages remain.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.highest.is_at_most(self.acked)
  }

  /// Returns `true` when the unacknowledged buffer has reached `system-message-buffer-size`.
  ///
  /// When full, offering another system message must quarantine the peer and route the
  /// overflow message to dead letters instead of allocating a new sequence number.
  #[must_use]
  pub const fn is_full(&self) -> bool {
    self.unacknowledged_count() >= self.capacity
  }

  /// Allocates the next monotonic sequence number if capacity permits.
  ///
  /// Returns `None` when the window is full (overflow quarantine trigger) or `highest`
  /// has reached `u64::MAX`.
  #[must_use]
  pub const fn try_allocate(self) -> Option<(Self, SeqNo)> {
    if self.is_full() {
      return None;
    }
    let Some(next) = self.highest.next() else {
      return None;
    };
    Some((Self { acked: self.acked, highest: next, capacity: self.capacity }, next))
  }

  /// Applies a cumulative `Ack(reply_seq)` or `Nack(reply_seq)` to the window.
  ///
  /// Releases only the prefix `acked < reply_seq <= highest`. Stale replies
  /// (`reply_seq <= acked`) and future replies (`reply_seq > highest`) leave the window
  /// unchanged and return `advanced = false`.
  #[must_use]
  pub const fn apply_reply(self, reply_seq: SeqNo) -> (Self, bool) {
    if reply_seq.is_at_most(self.highest) && reply_seq.is_after(self.acked) {
      (Self { acked: reply_seq, highest: self.highest, capacity: self.capacity }, true)
    } else {
      (self, false)
    }
  }

  /// Clears all unacknowledged entries and resets sequence numbering for a new incarnation
  /// or quarantine clear, returning the reset window and the number of discarded entries.
  #[must_use]
  pub const fn clear(self) -> (Self, u64) {
    let discarded = self.unacknowledged_count();
    (Self::new(self.capacity), discarded)
  }

  /// Returns `true` when a `ClearSystemMessageDelivery(announced_incarnation)` notice
  /// should clear a stage whose last observed incarnation is `observed_incarnation`.
  #[must_use]
  pub const fn should_clear_for_incarnation(observed_incarnation: u32, announced_incarnation: u32) -> bool {
    announced_incarnation <= observed_incarnation
  }

  /// Returns `true` when an inbound reply UID matches the current known peer UID.
  #[must_use]
  pub const fn is_reply_uid_valid(peer_uid: u64, reply_uid: u64) -> bool {
    reply_uid == peer_uid
  }
}

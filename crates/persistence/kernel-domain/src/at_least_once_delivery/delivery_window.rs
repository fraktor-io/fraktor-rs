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

//! Issued delivery ids and the unconfirmed count (`AtLeastOnceDelivery.scala:263-319`).

/// Counts the deliveries an at-least-once sender has issued and not yet seen confirmed.
///
/// The caller keeps the table of unconfirmed messages; this value decides the next
/// delivery id, enforces the unconfirmed cap, and keeps the count consistent with confirms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryWindow {
  last_delivery_id: u64,
  unconfirmed: u64,
  max_unconfirmed: u64,
}

impl DeliveryWindow {
  /// Constructs a window that has issued nothing and allows `max_unconfirmed` open deliveries.
  #[must_use]
  pub const fn new(max_unconfirmed: u64) -> Self {
    Self { last_delivery_id: 0, unconfirmed: 0, max_unconfirmed }
  }

  /// Returns the id of the latest delivery, or `0` before the first one.
  #[must_use]
  pub const fn last_delivery_id(self) -> u64 {
    self.last_delivery_id
  }

  /// Returns the number of deliveries not yet confirmed.
  #[must_use]
  pub const fn unconfirmed(self) -> u64 {
    self.unconfirmed
  }

  /// Returns the maximum number of unconfirmed deliveries allowed at once.
  #[must_use]
  pub const fn max_unconfirmed(self) -> u64 {
    self.max_unconfirmed
  }

  /// Restores a window from a delivery snapshot (`AtLeastOnceDelivery.scala:371-377`).
  ///
  /// As in Pekko, any `last_delivery_id` and `unconfirmed` count is accepted as-is, even when
  /// `unconfirmed` exceeds `last_delivery_id` or `max_unconfirmed`; [`Self::deliver_with_existing`]
  /// refuses until enough deliveries are confirmed.
  #[must_use]
  pub const fn restore(last_delivery_id: u64, unconfirmed: u64, max_unconfirmed: u64) -> Self {
    Self { last_delivery_id, unconfirmed, max_unconfirmed }
  }

  /// Issues the next delivery, whose id is the new `last_delivery_id`, assuming that id is not
  /// already present in the caller's unconfirmed table.
  ///
  /// Returns `None` when the unconfirmed count has reached the cap, where Pekko throws
  /// `MaxUnconfirmedMessagesExceededException`, or when the id would pass `u64::MAX`.
  #[must_use]
  pub const fn deliver(self) -> Option<Self> {
    self.deliver_with_existing(false)
  }

  /// Issues the next delivery (`AtLeastOnceDelivery.scala:271-288`), where `replaces_existing`
  /// indicates whether the caller's unconfirmed table already holds `last_delivery_id + 1` (for
  /// example after restoring a snapshot with an id above `current_delivery_id`).
  ///
  /// When `replaces_existing` is `true`, replacing the entry leaves `unconfirmed` unchanged;
  /// otherwise `unconfirmed` increases by one.
  #[must_use]
  pub const fn deliver_with_existing(self, replaces_existing: bool) -> Option<Self> {
    if self.unconfirmed >= self.max_unconfirmed {
      return None;
    }
    match self.last_delivery_id.checked_add(1) {
      | Some(last_delivery_id) => {
        let unconfirmed = if replaces_existing { self.unconfirmed } else { self.unconfirmed + 1 };
        Some(Self { last_delivery_id, unconfirmed, max_unconfirmed: self.max_unconfirmed })
      },
      | None => None,
    }
  }

  /// Confirms `delivery_id`, where `is_unconfirmed` tells whether the caller's table still holds it
  /// (`AtLeastOnceDelivery.scala:309-315`).
  ///
  /// Returns the window after the first confirm, or `None` for a duplicate or unknown id,
  /// which leaves the window unchanged.
  #[must_use]
  pub const fn confirm(self, _delivery_id: u64, is_unconfirmed: bool) -> Option<Self> {
    if is_unconfirmed && self.unconfirmed != 0 {
      Some(Self { unconfirmed: self.unconfirmed - 1, ..self })
    } else {
      None
    }
  }
}

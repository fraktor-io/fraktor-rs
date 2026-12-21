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

//! Sans-IO at-least-once delivery state machine (`AtLeastOnceDelivery.scala`).

use alloc::{collections::BTreeMap, vec::Vec};

use fraktor_persistence_domain::at_least_once_delivery::{DeliveryWindow, RedeliveryPolicy};

use super::{DeliveryError, DeliverySnapshot, RedeliveryTick, UnconfirmedDelivery};

struct PendingDelivery<D, M> {
  destination: D,
  message: M,
  sent_at: u64,
  attempts: u64,
}

/// Tracks unconfirmed deliveries, enforces max-unconfirmed caps, schedules redeliveries,
/// and preserves continuity across snapshot/restore restarts.
pub struct AtLeastOnceDelivery<D, M> {
  window: DeliveryWindow,
  policy: RedeliveryPolicy,
  unconfirmed: BTreeMap<u64, PendingDelivery<D, M>>,
}

impl<D, M> AtLeastOnceDelivery<D, M> {
  /// Creates an empty delivery table enforcing `max_unconfirmed` and `policy`.
  #[must_use]
  pub fn new(max_unconfirmed: u64, policy: RedeliveryPolicy) -> Self {
    Self { window: DeliveryWindow::new(max_unconfirmed), policy, unconfirmed: BTreeMap::new() }
  }

  /// Returns the latest issued delivery identifier, or `0` before any delivery.
  #[must_use]
  pub const fn last_delivery_id(&self) -> u64 {
    self.window.last_delivery_id()
  }

  /// Returns the current number of unconfirmed deliveries.
  #[must_use]
  pub const fn number_of_unconfirmed(&self) -> u64 {
    self.window.unconfirmed()
  }

  /// Returns the configured maximum number of unconfirmed deliveries.
  #[must_use]
  pub const fn max_unconfirmed(&self) -> u64 {
    self.window.max_unconfirmed()
  }

  /// Returns the underlying pure [`DeliveryWindow`].
  #[must_use]
  pub const fn window(&self) -> DeliveryWindow {
    self.window
  }

  /// Returns the configured [`RedeliveryPolicy`].
  #[must_use]
  pub const fn policy(&self) -> RedeliveryPolicy {
    self.policy
  }

  /// Returns the sorted identifiers of all currently unconfirmed deliveries.
  #[must_use]
  pub fn unconfirmed_ids(&self) -> Vec<u64> {
    self.unconfirmed.keys().copied().collect()
  }

  /// Issues a new delivery to `destination` at timestamp `now`.
  ///
  /// # Errors
  ///
  /// Returns [`DeliveryError::MaxUnconfirmedExceeded`] when `number_of_unconfirmed` has reached
  /// `max_unconfirmed`, or [`DeliveryError::DeliveryIdExhausted`] at `u64::MAX`.
  pub fn deliver(
    &mut self,
    destination: D,
    build_message: impl FnOnce(u64) -> M,
    now: u64,
  ) -> Result<UnconfirmedDelivery<D, M>, DeliveryError>
  where
    D: Clone,
    M: Clone,
  {
    let Some(next_window) = self.window.deliver() else {
      if self.window.unconfirmed() >= self.window.max_unconfirmed() {
        return Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed: self.window.max_unconfirmed() });
      }
      return Err(DeliveryError::DeliveryIdExhausted);
    };
    let delivery_id = next_window.last_delivery_id();
    let message = build_message(delivery_id);
    self.window = next_window;
    self.unconfirmed.insert(
      delivery_id,
      PendingDelivery { destination: destination.clone(), message: message.clone(), sent_at: now, attempts: 0 },
    );
    Ok(UnconfirmedDelivery { delivery_id, destination, message })
  }

  /// Confirms `delivery_id` idempotently.
  ///
  /// Returns `true` on the first confirmation of an active unconfirmed delivery and `false`
  /// for duplicate or unknown identifiers without altering state.
  pub fn confirm_delivery(&mut self, delivery_id: u64) -> bool {
    let is_unconfirmed = self.unconfirmed.contains_key(&delivery_id);
    let Some(next_window) = self.window.confirm(delivery_id, is_unconfirmed) else {
      return false;
    };
    self.unconfirmed.remove(&delivery_id);
    self.window = next_window;
    true
  }

  /// Advances one redelivery timer tick at timestamp `now`.
  ///
  /// Selects overdue unconfirmed deliveries ordered by oldest `sent_at` (breaking ties by
  /// ascending `delivery_id`) up to `burst_limit`, updates their `sent_at` to `now`, and emits
  /// each delivery in `warnings` once when its redelivery attempt matches `warn_after_attempts`.
  pub fn on_redeliver_tick(&mut self, now: u64) -> RedeliveryTick<D, M>
  where
    D: Clone,
    M: Clone,
  {
    if !self.policy.within_burst(0) {
      return RedeliveryTick { redeliveries: Vec::new(), warnings: Vec::new() };
    }
    let mut overdue: Vec<(u64, u64)> = self
      .unconfirmed
      .iter()
      .filter_map(|(&delivery_id, entry)| {
        self.policy.is_overdue(entry.sent_at, now).then_some((entry.sent_at, delivery_id))
      })
      .collect();
    overdue.sort_unstable();

    let mut redeliveries = Vec::new();
    let mut warnings = Vec::new();
    let mut redelivered = 0_u64;
    for (_, delivery_id) in overdue {
      if !self.policy.within_burst(redelivered) {
        break;
      }
      if let Some(entry) = self.unconfirmed.get_mut(&delivery_id) {
        entry.sent_at = now;
        entry.attempts = entry.attempts.saturating_add(1);
        let item =
          UnconfirmedDelivery { delivery_id, destination: entry.destination.clone(), message: entry.message.clone() };
        if self.policy.warns_at(entry.attempts) {
          warnings.push(item.clone());
        }
        redeliveries.push(item);
        redelivered = redelivered.saturating_add(1);
      }
    }
    RedeliveryTick { redeliveries, warnings }
  }

  /// Captures a snapshot of the current delivery id and all unconfirmed deliveries.
  #[must_use]
  pub fn get_delivery_snapshot(&self) -> DeliverySnapshot<D, M>
  where
    D: Clone,
    M: Clone,
  {
    let unconfirmed_deliveries = self
      .unconfirmed
      .iter()
      .map(|(&delivery_id, entry)| UnconfirmedDelivery {
        delivery_id,
        destination: entry.destination.clone(),
        message: entry.message.clone(),
      })
      .collect();
    DeliverySnapshot { current_delivery_id: self.window.last_delivery_id(), unconfirmed_deliveries }
  }

  /// Restores delivery state from `snapshot` at timestamp `now`, preserving monotonic delivery IDs
  /// and unconfirmed tracking across restarts.
  ///
  /// # Errors
  ///
  /// Returns [`DeliveryError::InvalidSnapshot`] if any entry has `delivery_id == 0`, exceeds
  /// `current_delivery_id`, duplicates another entry, or violates the configured unconfirmed cap.
  pub fn set_delivery_snapshot(&mut self, snapshot: DeliverySnapshot<D, M>, now: u64) -> Result<(), DeliveryError> {
    let count = u64::try_from(snapshot.unconfirmed_deliveries.len()).map_err(|_| DeliveryError::InvalidSnapshot)?;
    let Some(restored_window) =
      DeliveryWindow::restore(snapshot.current_delivery_id, count, self.window.max_unconfirmed())
    else {
      return Err(DeliveryError::InvalidSnapshot);
    };
    let mut restored_table = BTreeMap::new();
    for entry in snapshot.unconfirmed_deliveries {
      if entry.delivery_id == 0 || entry.delivery_id > snapshot.current_delivery_id {
        return Err(DeliveryError::InvalidSnapshot);
      }
      if restored_table.contains_key(&entry.delivery_id) {
        return Err(DeliveryError::InvalidSnapshot);
      }
      restored_table.insert(
        entry.delivery_id,
        PendingDelivery { destination: entry.destination, message: entry.message, sent_at: now, attempts: 0 },
      );
    }
    self.window = restored_window;
    self.unconfirmed = restored_table;
    Ok(())
  }
}

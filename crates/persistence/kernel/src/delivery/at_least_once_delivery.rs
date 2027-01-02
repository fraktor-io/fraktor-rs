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

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_persistence_domain::at_least_once_delivery::{DeliveryWindow, RedeliveryPolicy};

use super::{DeliveryError, DeliverySnapshot, RedeliveryTick, UnconfirmedDelivery};

/// What the sender keeps of a delivery. The destination and the message go one by one.
struct PendingDelivery<D, M> {
  destination: UserValue<D>,
  message: UserValue<M>,
  /// Time of the last send, or `None` if this sender has not sent the message yet.
  sent_at: Option<u64>,
  /// How often this sender has sent the message.
  sent_times: u64,
}

impl<D: Clone, M: Clone> PendingDelivery<D, M> {
  /// Copies the delivery. The copy of one value waits in a guard while the other one is copied.
  fn to_unconfirmed(&self, delivery_id: u64) -> UnconfirmedDelivery<D, M> {
    let destination = UserValue::new((*self.destination).clone());
    let message = UserValue::new((*self.message).clone());
    UnconfirmedDelivery { delivery_id, destination: destination.into_inner(), message: message.into_inner() }
  }
}

/// Tracks unconfirmed deliveries, enforces max-unconfirmed caps, schedules redeliveries,
/// and preserves continuity across snapshot/restore restarts.
///
/// A new value is in the recovery phase, like a Pekko actor before the end of its replay: the
/// replayed events call [`Self::deliver`] and [`Self::confirm_delivery`] as usual, but `deliver`
/// sends nothing. The caller ends the phase with [`Self::complete_recovery`]. The phase does not
/// begin again: for each new recovery, as after a restart, create a new value.
pub struct AtLeastOnceDelivery<D, M> {
  window: DeliveryWindow,
  policy: RedeliveryPolicy,
  recovering: bool,
  unconfirmed: DropOneByOne<BTreeMap<u64, PendingDelivery<D, M>>>,
}

impl<D, M> AtLeastOnceDelivery<D, M> {
  /// Creates an empty delivery table in the recovery phase, enforcing `max_unconfirmed` and `policy`.
  #[must_use]
  pub fn new(max_unconfirmed: u64, policy: RedeliveryPolicy) -> Self {
    Self {
      window: DeliveryWindow::new(max_unconfirmed),
      policy,
      recovering: true,
      unconfirmed: DropOneByOne::default(),
    }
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
  /// Returns the delivery that the caller must send. During recovery the delivery is only recorded
  /// and the result is `None`: a later event may confirm it, and otherwise
  /// [`Self::complete_recovery`] or a later tick sends it (`AtLeastOnceDelivery.scala:271-288`).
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
  ) -> Result<Option<UnconfirmedDelivery<D, M>>, DeliveryError>
  where
    D: Clone,
    M: Clone,
  {
    let (destination, build_message) = (UserValue::new(destination), UserValue::new(build_message));
    let replaces = self.window.last_delivery_id().checked_add(1).is_some_and(|id| self.unconfirmed.contains_key(&id));
    let Some(next_window) = self.window.deliver_with_existing(replaces) else {
      if self.window.unconfirmed() >= self.window.max_unconfirmed() {
        return Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed: self.window.max_unconfirmed() });
      }
      return Err(DeliveryError::DeliveryIdExhausted);
    };
    let delivery_id = next_window.last_delivery_id();
    let message = UserValue::new(build_message.into_inner()(delivery_id));
    self.window = next_window;
    let (sent_at, sent_times) = if self.recovering { (None, 0) } else { (Some(now), 1) };
    let entry = PendingDelivery { destination, message, sent_at, sent_times };
    let sent = (!self.recovering).then(|| entry.to_unconfirmed(delivery_id));
    drop(DropOneByOne(self.unconfirmed.insert(delivery_id, entry)));
    Ok(sent)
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
    drop(DropOneByOne(self.unconfirmed.remove(&delivery_id)));
    self.window = next_window;
    true
  }

  /// Ends the recovery phase at timestamp `now` and returns the first recorded deliveries to send,
  /// up to `burst_limit`; later ticks send the rest (`AtLeastOnceDelivery.scala:395-401`).
  ///
  /// Call it after the last replayed event and before the actor handles the end of its recovery, so
  /// that a delivery made there is sent (`Eventsourced.scala:788-806`). Do not call it when the
  /// recovery failed.
  pub fn complete_recovery(&mut self, now: u64) -> RedeliveryTick<D, M>
  where
    D: Clone,
    M: Clone,
  {
    self.recovering = false;
    self.on_redeliver_tick(now)
  }

  /// Advances one redelivery timer tick at timestamp `now`.
  ///
  /// Selects overdue unconfirmed deliveries by ascending `delivery_id`, up to `burst_limit`, and
  /// records them as sent at `now`. A delivery is also in `warnings` when it had already been sent
  /// `warn_after_attempts` times (`AtLeastOnceDelivery.scala:323-347`).
  ///
  /// A tick during recovery also sends: the deliveries recorded so far are due
  /// (`AtLeastOnceDelivery.scala:406-413`). Stop the timer before a recovery to avoid this.
  pub fn on_redeliver_tick(&mut self, now: u64) -> RedeliveryTick<D, M>
  where
    D: Clone,
    M: Clone,
  {
    let policy = self.policy;
    let mut redeliveries = DropOneByOne(Vec::new());
    let mut warnings = DropOneByOne(Vec::new());
    let mut redelivered = 0_u64;
    for (&delivery_id, entry) in self.unconfirmed.iter_mut() {
      if !policy.within_burst(redelivered) {
        break;
      }
      if !policy.is_overdue(entry.sent_at, now) {
        continue;
      }
      let sent_before = entry.sent_times;
      entry.sent_at = Some(now);
      entry.sent_times = sent_before.saturating_add(1);
      redeliveries.push(entry.to_unconfirmed(delivery_id));
      if policy.warns_at(sent_before) {
        warnings.push(entry.to_unconfirmed(delivery_id));
      }
      redelivered = redelivered.saturating_add(1);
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
    let mut unconfirmed_deliveries = DropOneByOne(Vec::with_capacity(self.unconfirmed.len()));
    for (&delivery_id, entry) in self.unconfirmed.iter() {
      unconfirmed_deliveries.push(entry.to_unconfirmed(delivery_id));
    }
    DeliverySnapshot { current_delivery_id: self.window.last_delivery_id(), unconfirmed_deliveries }
  }

  /// Restores delivery state from `snapshot`, preserving monotonic delivery IDs and unconfirmed
  /// tracking across restarts (`AtLeastOnceDelivery.scala:371-377`).
  ///
  /// As in Pekko, the snapshot is taken as-is without rejecting `delivery_id == 0`, ids above
  /// `current_delivery_id`, or duplicate ids (when two entries share an id, the last one is kept).
  /// The restored deliveries are due at once. The snapshot may hold more of them than the configured
  /// maximum; [`Self::deliver`] then refuses until enough are confirmed.
  pub fn set_delivery_snapshot(&mut self, snapshot: DeliverySnapshot<D, M>) {
    let mut restored_table = DropOneByOne(BTreeMap::new());
    for UnconfirmedDelivery { delivery_id, destination, message } in snapshot.unconfirmed_deliveries {
      let (destination, message) = (UserValue::new(destination), UserValue::new(message));
      let entry = PendingDelivery { destination, message, sent_at: None, sent_times: 0 };
      drop(DropOneByOne(restored_table.insert(delivery_id, entry)));
    }
    let count = u64::try_from(restored_table.len()).unwrap_or(u64::MAX);
    self.window = DeliveryWindow::restore(snapshot.current_delivery_id, count, self.window.max_unconfirmed());
    self.unconfirmed = restored_table;
  }
}

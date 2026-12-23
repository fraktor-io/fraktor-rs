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

//! Fan-in hub that merges any number of dynamically attached producers (`MergeHub`).

use alloc::{collections::VecDeque, vec::Vec};
use core::mem::take;

use fraktor_stream_kernel_domain::hub::ProducerDemand;

use crate::kernel::{
  hub::{HubPeerStatus, HubPoll, MergeHubProducer},
  sync::{Arc, LockCell},
};

/// Consumer side of a `MergeHub`, draining the elements of the [`producer`](Self::producer)s.
///
/// Dropping the hub shuts it down like [`cancel`](Self::cancel).
pub struct MergeHub<T> {
  state: Arc<LockCell<MergeHubState<T>>>,
}

impl<T: Send + 'static> MergeHub<T> {
  /// Creates a hub that buffers at most `per_producer_buffer_size` elements of each producer.
  ///
  /// The hub also refuses new producers at `max_total_buffer_size` buffered elements (`0`: no limit).
  /// Producers admitted before that go on up to their own limit, so the total can pass it.
  ///
  /// # Panics
  ///
  /// Panics when `per_producer_buffer_size` is zero.
  #[must_use]
  pub fn new(per_producer_buffer_size: usize, max_total_buffer_size: usize) -> Self {
    let new_demand = ProducerDemand::new(per_producer_buffer_size).expect("Buffer size must be positive");
    let state = MergeHubState {
      new_demand,
      max_total_buffer_size,
      producers: Vec::new(),
      registrations: VecDeque::new(),
      elements: VecDeque::new(),
      draining: false,
      stopped: false,
    };
    Self { state: Arc::new(LockCell::new(state)) }
  }

  /// Attaches a producer, completed at once while draining, shut down, or over the total buffer.
  #[must_use]
  pub fn producer(&self) -> MergeHubProducer<T> {
    let id = self.state.with(MergeHubState::admit);
    MergeHubProducer::new(self.state.clone(), id)
  }

  /// Attaches the producer that has waited longest, and returns whether there was one.
  pub fn process_registration(&self) -> bool {
    self.state.with(MergeHubState::process_registration)
  }

  /// Takes the next buffered element; completes the hub when it drains with no live producer.
  #[must_use]
  pub fn pull(&self) -> HubPoll<T> {
    self.state.with(MergeHubState::pull)
  }

  /// Starts draining (`DrainingControl.drainAndComplete`).
  pub fn drain_and_complete(&self) {
    self.state.with(|state| state.draining |= !state.stopped);
  }

  /// Shuts the hub down on consumer cancellation, completing every live producer.
  pub fn cancel(&self) {
    let discarded = self.state.with(MergeHubState::stop);
    drop(discarded);
  }

  /// Number of buffered elements.
  #[must_use]
  pub fn buffered(&self) -> usize {
    self.state.with(|state| state.elements.len())
  }

  /// Whether the hub has completed or been cancelled.
  #[must_use]
  pub fn is_stopped(&self) -> bool {
    self.state.with(|state| state.stopped)
  }
}

impl<T> Drop for MergeHub<T> {
  // Hub.scala:346-362: `postStop` runs however the operator ends.
  fn drop(&mut self) {
    let discarded = self.state.with(MergeHubState::stop);
    drop(discarded);
  }
}

struct ProducerState {
  status: HubPeerStatus,
  demand: ProducerDemand,
}

pub(crate) struct MergeHubState<T> {
  // The demand that every producer starts with.
  new_demand: ProducerDemand,
  max_total_buffer_size: usize,
  producers: Vec<ProducerState>,
  registrations: VecDeque<usize>,
  elements: VecDeque<(usize, T)>,
  draining: bool,
  stopped: bool,
}

impl<T> MergeHubState<T> {
  // Hub.scala:303, :384-398: no admission while draining, after shutdown, or with a full buffer.
  fn admit(&mut self) -> usize {
    let id = self.producers.len();
    let full = self.max_total_buffer_size > 0 && self.elements.len() >= self.max_total_buffer_size;
    let status = if self.draining || self.stopped || full {
      HubPeerStatus::Completed
    } else {
      self.registrations.push_back(id);
      HubPeerStatus::Pending
    };
    self.producers.push(ProducerState { status, demand: self.new_demand });
    id
  }

  fn process_registration(&mut self) -> bool {
    while let Some(id) = self.registrations.pop_front() {
      if matches!(self.producers[id].status, HubPeerStatus::Pending) {
        self.producers[id].status = HubPeerStatus::Active;
        return true;
      }
    }
    false
  }

  pub(crate) fn status(&self, id: usize) -> HubPeerStatus {
    self.producers[id].status.clone()
  }

  pub(crate) fn push(&mut self, id: usize, element: T) -> Result<(), T> {
    let producer = &mut self.producers[id];
    if self.stopped || !producer.status.is_active() {
      return Err(element);
    }
    let Some(demand) = producer.demand.take_one() else { return Err(element) };
    producer.demand = demand;
    self.elements.push_back((id, element));
    Ok(())
  }

  pub(crate) fn finish(&mut self, id: usize) {
    let status = &mut self.producers[id].status;
    if status.is_live() {
      *status = HubPeerStatus::Detached;
    }
  }

  // Hub.scala:257-261: draining completes once no producer is live and the buffer is empty.
  fn pull(&mut self) -> HubPoll<T> {
    if self.stopped {
      return HubPoll::Completed;
    }
    if let Some((id, element)) = self.elements.pop_front() {
      let demand = &mut self.producers[id].demand;
      *demand = demand.on_read();
      return HubPoll::Element(element);
    }
    if self.draining && !self.producers.iter().any(|producer| producer.status.is_live()) {
      self.stopped = true;
      return HubPoll::Completed;
    }
    HubPoll::Empty
  }

  // Hub.scala:346-362: the caller drops the discarded elements outside the lock.
  fn stop(&mut self) -> VecDeque<(usize, T)> {
    self.stopped = true;
    self.registrations.clear();
    for producer in self.producers.iter_mut().filter(|producer| producer.status.is_live()) {
      producer.status = HubPeerStatus::Completed;
    }
    take(&mut self.elements)
  }
}

#[cfg(test)]
#[path = "merge_hub_test.rs"]
mod tests;

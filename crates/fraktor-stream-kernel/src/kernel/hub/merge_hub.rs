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

use crate::kernel::{
  hub::{HubPeerStatus, HubPoll, MergeHubProducer},
  sync::{Arc, LockCell},
};

/// Consumer side of a `MergeHub`: producers attach with [`producer`](Self::producer) and the
/// single consumer drains their elements with [`pull`](Self::pull).
pub struct MergeHub<T> {
  state: Arc<LockCell<MergeHubState<T>>>,
}

impl<T: Send + 'static> MergeHub<T> {
  /// Creates a hub that refuses new producers while `max_total_buffer_size` elements are
  /// buffered; `0` disables the limit.
  #[must_use]
  pub fn new(max_total_buffer_size: usize) -> Self {
    let state = MergeHubState {
      max_total_buffer_size,
      producers: Vec::new(),
      registrations: VecDeque::new(),
      elements: VecDeque::new(),
      draining: false,
      stopped: false,
    };
    Self { state: Arc::new(LockCell::new(state)) }
  }

  /// Attaches a producer. It queues its registration, or is completed at once when the hub is
  /// draining, shut down, or over its total buffer.
  #[must_use]
  pub fn producer(&self) -> MergeHubProducer<T> {
    let id = self.state.with(MergeHubState::admit);
    MergeHubProducer::new(self.state.clone(), id)
  }

  /// Processes the oldest queued registration and returns whether there was one.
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

pub(crate) struct MergeHubState<T> {
  max_total_buffer_size: usize,
  producers: Vec<HubPeerStatus>,
  registrations: VecDeque<usize>,
  elements: VecDeque<T>,
  draining: bool,
  stopped: bool,
}

impl<T> MergeHubState<T> {
  // Hub.scala:303, :384-398: admission is refused while draining, after shutdown, or once the
  // total buffer is full (a zero limit disables that check).
  fn admit(&mut self) -> usize {
    let id = self.producers.len();
    let full = self.max_total_buffer_size > 0 && self.elements.len() >= self.max_total_buffer_size;
    if self.draining || self.stopped || full {
      self.producers.push(HubPeerStatus::Completed);
    } else {
      self.producers.push(HubPeerStatus::Pending);
      self.registrations.push_back(id);
    }
    id
  }

  fn process_registration(&mut self) -> bool {
    let Some(id) = self.registrations.pop_front() else { return false };
    if matches!(self.producers[id], HubPeerStatus::Pending) {
      self.producers[id] = HubPeerStatus::Active;
    }
    true
  }

  pub(crate) fn status(&self, id: usize) -> HubPeerStatus {
    self.producers[id].clone()
  }

  pub(crate) fn push(&mut self, id: usize, element: T) -> Result<(), T> {
    if self.stopped || !self.producers[id].is_active() {
      return Err(element);
    }
    self.elements.push_back(element);
    Ok(())
  }

  pub(crate) fn finish(&mut self, id: usize) {
    if self.producers[id].is_live() {
      self.producers[id] = HubPeerStatus::Detached;
    }
  }

  // Hub.scala:257-261: draining completes once no producer is live and the buffer is empty.
  fn pull(&mut self) -> HubPoll<T> {
    if self.stopped {
      return HubPoll::Completed;
    }
    if let Some(element) = self.elements.pop_front() {
      return HubPoll::Element(element);
    }
    if self.draining && !self.producers.iter().any(HubPeerStatus::is_live) {
      self.stopped = true;
      return HubPoll::Completed;
    }
    HubPoll::Empty
  }

  // Hub.scala:346-362: shutdown cancels queued registrations and active producers; the caller
  // drops the discarded elements outside the lock.
  fn stop(&mut self) -> VecDeque<T> {
    self.stopped = true;
    self.registrations.clear();
    for status in self.producers.iter_mut().filter(|status| status.is_live()) {
      *status = HubPeerStatus::Completed;
    }
    take(&mut self.elements)
  }
}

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

//! Fan-out hub that routes each element to one consumer chosen by a partitioner
//! (`PartitionHub`).

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::mem::take;

use crate::kernel::{
  error::StreamError,
  hub::{HubPeerStatus, HubPoll, PartitionHubConsumer},
  sync::{Arc, LockCell},
};

type Partitioner<T> = Box<dyn Fn(&[usize], &T) -> Option<usize> + Send + Sync>;

/// Producer side of a `PartitionHub`: consumers share one buffer of `buffer_size` elements.
pub struct PartitionHub<T> {
  state: Arc<LockCell<PartitionHubState<T>>>,
  partitioner: Partitioner<T>,
}

impl<T: Send + 'static> PartitionHub<T> {
  /// Creates a hub whose `partitioner` picks an attached consumer id per element, or `None` to drop it.
  ///
  /// # Panics
  ///
  /// Panics if `buffer_size` is zero.
  #[must_use]
  pub fn new(buffer_size: usize, partitioner: impl Fn(&[usize], &T) -> Option<usize> + Send + Sync + 'static) -> Self {
    assert!(buffer_size > 0, "buffer size must be positive");
    Self { state: Arc::new(LockCell::new(PartitionHubState::new(buffer_size))), partitioner: Box::new(partitioner) }
  }

  /// Attaches a consumer that takes the pending elements; an ended hub closes it at once.
  #[must_use]
  pub fn register(&self) -> PartitionHubConsumer<T> {
    let id = self.state.with(PartitionHubState::register);
    PartitionHubConsumer::new(self.state.clone(), id)
  }

  /// Offers `element` on a reserved slot, calling the partitioner off the lock; unrouted ones drop.
  ///
  /// # Errors
  ///
  /// Returns the element when the shared buffer is full or upstream already ended.
  pub fn offer(&self, element: T) -> Result<(), T> {
    if let Some((element, consumers)) = self.state.with(|state| state.admit(element))? {
      let reservation = Reservation(&self.state);
      let target = (self.partitioner)(&consumers, &element);
      let dropped = self.state.with(|state| state.route(element, target));
      drop((reservation, dropped));
    }
    Ok(())
  }

  /// Finishes upstream: consumers complete after draining, and a hub without consumers stops.
  pub fn complete(&self) {
    let discarded = self.state.with(PartitionHubState::finish_upstream);
    drop(discarded);
  }

  /// Fails the hub and every attached consumer, discarding all queued elements.
  pub fn fail(&self, error: StreamError) {
    let discarded = self.state.with(|state| state.fail(&error));
    drop(discarded);
  }

  /// Number of elements queued for consumers or waiting for the first one.
  #[must_use]
  pub fn buffered(&self) -> usize {
    self.state.with(|state| state.buffered())
  }

  /// Whether the hub has stopped after failure or after its last consumer completed.
  #[must_use]
  pub fn is_stopped(&self) -> bool {
    self.state.with(|state| state.stopped)
  }
}

// Releases the slot `admit` reserved, also when the partitioner panics.
struct Reservation<'a, T>(&'a LockCell<PartitionHubState<T>>);

impl<T> Drop for Reservation<'_, T> {
  fn drop(&mut self) {
    self.0.with(|state| state.reserved -= 1);
  }
}

struct PartitionPeer<T> {
  status: HubPeerStatus,
  queue: VecDeque<T>,
}

pub(crate) struct PartitionHubState<T> {
  buffer_size: usize,
  reserved: usize,
  peers: Vec<PartitionPeer<T>>,
  pending: VecDeque<T>,
  upstream: Option<Option<StreamError>>,
  stopped: bool,
}

impl<T> PartitionHubState<T> {
  const fn new(buffer_size: usize) -> Self {
    Self { buffer_size, reserved: 0, peers: Vec::new(), pending: VecDeque::new(), upstream: None, stopped: false }
  }

  fn buffered(&self) -> usize {
    self.pending.len() + self.peers.iter().map(|peer| peer.queue.len()).sum::<usize>()
  }

  // Hub.scala:1403-1418: the first consumer takes the pending elements.
  fn register(&mut self) -> usize {
    let (status, queue) = match &self.upstream {
      | None => (HubPeerStatus::Active, take(&mut self.pending)),
      | Some(failure) => (HubPeerStatus::closed_by(failure.as_ref()), VecDeque::new()),
    };
    self.peers.push(PartitionPeer { status, queue });
    self.peers.len() - 1
  }

  // Hub.scala:1339-1359: nothing is accepted while the buffer, reservations included, is full.
  fn admit(&mut self, element: T) -> Result<Option<(T, Vec<usize>)>, T> {
    if self.upstream.is_some() || self.buffered() + self.reserved >= self.buffer_size {
      return Err(element);
    }
    let active: Vec<usize> = (0..self.peers.len()).filter(|&id| self.peers[id].status.is_active()).collect();
    if active.is_empty() {
      self.pending.push_back(element);
      return Ok(None);
    }
    self.reserved += 1;
    Ok(Some((element, active)))
  }

  // Hub.scala:1353-1357: an id outside the attached consumers drops the element.
  fn route(&mut self, element: T, target: Option<usize>) -> Option<T> {
    let peer = target.and_then(|id| self.peers.get_mut(id)).filter(|peer| peer.status.is_active());
    let Some(peer) = peer else { return Some(element) };
    peer.queue.push_back(element);
    None
  }

  // Hub.scala:1537-1550: a consumer completes after reading what was queued before finish.
  pub(crate) fn poll(&mut self, id: usize) -> HubPoll<T> {
    let finishing = matches!(self.upstream, Some(None));
    let peer = &mut self.peers[id];
    if !peer.status.is_active() {
      return HubPoll::from_status(&peer.status);
    }
    if let Some(element) = peer.queue.pop_front() {
      return HubPoll::Element(element);
    }
    if !finishing {
      return HubPoll::Empty;
    }
    peer.status = HubPeerStatus::Completed;
    self.stop_if_drained();
    HubPoll::Completed
  }

  // Hub.scala:1422-1429: unregistering discards the consumer's queue.
  pub(crate) fn unregister(&mut self, id: usize) -> VecDeque<T> {
    let peer = &mut self.peers[id];
    if !peer.status.is_active() {
      return VecDeque::new();
    }
    peer.status = HubPeerStatus::Detached;
    let discarded = take(&mut peer.queue);
    self.stop_if_drained();
    discarded
  }

  fn stop_if_drained(&mut self) {
    self.stopped |= matches!(self.upstream, Some(None)) && !self.peers.iter().any(|peer| peer.status.is_active());
  }

  // Hub.scala:1370-1381: without consumers the hub stops at once and drops pending elements.
  fn finish_upstream(&mut self) -> VecDeque<T> {
    if self.upstream.is_some() {
      return VecDeque::new();
    }
    self.upstream = Some(None);
    self.stop_if_drained();
    if self.stopped {
      take(&mut self.pending)
    } else {
      VecDeque::new()
    }
  }

  // Hub.scala:1433-1475: failure fails every consumer and discards every queued element.
  fn fail(&mut self, error: &StreamError) -> Vec<VecDeque<T>> {
    if self.upstream.is_some() {
      return Vec::new();
    }
    let mut discarded = Vec::from([take(&mut self.pending)]);
    for peer in &mut self.peers {
      if peer.status.is_active() {
        peer.status = HubPeerStatus::Failed(error.clone());
      }
      discarded.push(take(&mut peer.queue));
    }
    (self.upstream, self.stopped) = (Some(Some(error.clone())), true);
    discarded
  }

  pub(crate) fn status(&self, id: usize) -> HubPeerStatus {
    self.peers[id].status.clone()
  }

  pub(crate) fn queued(&self, id: usize) -> usize {
    self.peers[id].queue.len()
  }
}

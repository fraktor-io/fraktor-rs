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

//! Fan-out hub that hands every element to all attached consumers (`BroadcastHub`).

use alloc::{collections::VecDeque, vec::Vec};
use core::mem::take;

use crate::kernel::{
  error::StreamError,
  hub::{BroadcastHubConsumer, HubPeerStatus},
  sync::{Arc, LockCell},
};

/// Producer side of a `BroadcastHub`, at most `buffer_size` elements ahead of its slowest consumer.
///
/// Dropping the hub stops it like [`stop`](Self::stop), also while consumers still have elements to
/// read after [`complete`](Self::complete).
pub struct BroadcastHub<T> {
  state: Arc<LockCell<BroadcastHubState<T>>>,
}

impl<T: Clone + Send + Sync + 'static> BroadcastHub<T> {
  /// Creates a hub buffering up to `buffer_size` elements.
  ///
  /// # Panics
  ///
  /// Panics unless `buffer_size` is a power of two below 4096 (`Hub.scala` requirement).
  #[must_use]
  pub fn new(buffer_size: usize) -> Self {
    assert!(buffer_size.is_power_of_two() && buffer_size < 4096, "buffer size must be a power of two below 4096");
    let state = BroadcastHubState {
      buffer_size,
      head: 0,
      elements: VecDeque::new(),
      peers: Vec::new(),
      pending: VecDeque::new(),
      upstream_done: false,
      closed: None,
    };
    Self { state: Arc::new(LockCell::new(state)) }
  }

  /// Registers a consumer, pending until processed or closed at once by a closed hub.
  #[must_use]
  pub fn register(&self) -> BroadcastHubConsumer<T> {
    let id = self.state.with(BroadcastHubState::register);
    BroadcastHubConsumer::new(self.state.clone(), id)
  }

  /// Starts pending consumers at the head, then calls `on_initialize(id, offset)` off the lock.
  pub fn process_registrations(&self, mut on_initialize: impl FnMut(usize, usize)) {
    let started = self.state.with(BroadcastHubState::activate_pending);
    for (id, offset) in started {
      on_initialize(id, offset);
    }
  }

  /// Publishes `element` to every consumer.
  ///
  /// # Errors
  ///
  /// Returns the element when the buffer is full, upstream finished, or the hub is closed.
  pub fn offer(&self, element: T) -> Result<(), T> {
    self.state.with(|state| state.offer(element))
  }

  /// Marks upstream as finished; each consumer completes once it reads past the last element.
  pub fn complete(&self) {
    self.state.with(|state| state.upstream_done |= state.closed.is_none());
  }

  /// Fails the hub and every pending and active consumer.
  pub fn fail(&self, error: StreamError) {
    let discarded = self.state.with(|state| state.close(Some(error)));
    drop(discarded);
  }

  /// Stops the hub, completing every pending and active consumer.
  pub fn stop(&self) {
    let discarded = self.state.with(|state| state.close(None));
    drop(discarded);
  }

  /// Number of buffered elements the slowest active consumer has not read.
  #[must_use]
  pub fn buffered(&self) -> usize {
    self.state.with(|state| state.elements.len())
  }

  /// Whether the hub has been stopped or failed.
  #[must_use]
  pub fn is_closed(&self) -> bool {
    self.state.with(|state| state.closed.is_some())
  }
}

impl<T> Drop for BroadcastHub<T> {
  // Hub.scala:813-852: `postStop` runs however the operator ends.
  fn drop(&mut self) {
    let discarded = self.state.with(|state| state.close(None));
    drop(discarded);
  }
}

struct BroadcastPeer {
  status: HubPeerStatus,
  offset: usize,
}

pub(crate) struct BroadcastHubState<T> {
  buffer_size: usize,
  head: usize,
  elements: VecDeque<Arc<T>>,
  peers: Vec<BroadcastPeer>,
  pending: VecDeque<usize>,
  upstream_done: bool,
  closed: Option<Option<StreamError>>,
}

impl<T> BroadcastHubState<T> {
  // Hub.scala:917-927: a closed hub completes or fails the registrant at once.
  fn register(&mut self) -> usize {
    let id = self.peers.len();
    let status = match &self.closed {
      | Some(failure) => HubPeerStatus::closed_by(failure.as_ref()),
      | None => {
        self.pending.push_back(id);
        HubPeerStatus::Pending
      },
    };
    self.peers.push(BroadcastPeer { status, offset: 0 });
    id
  }

  // Hub.scala:655-674: pending consumers start at the head of the buffer.
  fn activate_pending(&mut self) -> Vec<(usize, usize)> {
    let mut started = Vec::new();
    while let Some(id) = self.pending.pop_front() {
      let peer = &mut self.peers[id];
      if matches!(peer.status, HubPeerStatus::Pending) {
        (peer.status, peer.offset) = (HubPeerStatus::Active, self.head);
        started.push((id, self.head));
      }
    }
    started
  }

  // Hub.scala:623-626, :854-861: publishing stops while the slowest consumer holds a full buffer.
  fn offer(&mut self, element: T) -> Result<(), T> {
    if self.closed.is_some() || self.upstream_done || self.elements.len() >= self.buffer_size {
      return Err(element);
    }
    self.elements.push_back(Arc::new(element));
    Ok(())
  }

  // Hub.scala:712-723, :813-852: closing notifies pending and active consumers alike.
  fn close(&mut self, failure: Option<StreamError>) -> VecDeque<Arc<T>> {
    if self.closed.is_some() {
      return VecDeque::new();
    }
    for peer in self.peers.iter_mut().filter(|peer| peer.status.is_live()) {
      peer.status = HubPeerStatus::closed_by(failure.as_ref());
    }
    self.pending.clear();
    self.closed = Some(failure);
    take(&mut self.elements)
  }

  // Hub.scala:940-961, :801-811: the caller clones the read element and drops evictions off the lock.
  pub(crate) fn read(&mut self, id: usize) -> (Result<Arc<T>, HubPeerStatus>, VecDeque<Arc<T>>) {
    let tail = self.head + self.elements.len();
    let peer = &mut self.peers[id];
    if !peer.status.is_active() {
      return (Err(peer.status.clone()), VecDeque::new());
    }
    if peer.offset < tail {
      let element = self.elements[peer.offset - self.head].clone();
      peer.offset += 1;
      return (Ok(element), self.advance_head(None));
    }
    if self.upstream_done {
      peer.status = HubPeerStatus::Completed;
    }
    (Err(peer.status.clone()), VecDeque::new())
  }

  // Hub.scala:965-973, :676-688: with no consumer left the head moves to the leaver's offset.
  pub(crate) fn unregister(&mut self, id: usize) -> VecDeque<Arc<T>> {
    let peer = &mut self.peers[id];
    let was_active = peer.status.is_active();
    if peer.status.is_live() {
      peer.status = HubPeerStatus::Detached;
    }
    let leaving_offset = peer.offset;
    if was_active {
      self.advance_head(Some(leaving_offset))
    } else {
      VecDeque::new()
    }
  }

  // Hub.scala:756-768: the head follows the slowest active consumer.
  fn advance_head(&mut self, fallback: Option<usize>) -> VecDeque<Arc<T>> {
    let slowest = self.peers.iter().filter(|peer| peer.status.is_active()).map(|peer| peer.offset).min();
    let evict = slowest.or(fallback).unwrap_or(self.head).saturating_sub(self.head).min(self.elements.len());
    self.head += evict;
    self.elements.drain(..evict).collect()
  }

  pub(crate) fn status(&self, id: usize) -> HubPeerStatus {
    self.peers[id].status.clone()
  }
}

#[cfg(test)]
#[path = "broadcast_hub_test.rs"]
mod tests;

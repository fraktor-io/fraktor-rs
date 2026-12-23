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

use alloc::{boxed::Box, collections::VecDeque, format, vec::Vec};
use core::mem::take;

use fraktor_stream_kernel_domain::hub::{PartitionAdmission, PartitionIntake, PartitionRoute};

use crate::kernel::{
  error::StreamError,
  hub::{HubPeerStatus, HubPoll, PartitionHubSource},
  sync::{Arc, LockCell},
};

type Partitioner<T> = Box<dyn FnMut(&[usize], &T) -> Option<usize> + Send>;

/// Producer side of a `PartitionHub`: consumers share one buffer of `buffer_size` elements.
///
/// One operator drives the hub, so publishing takes `&mut self`: the partitioner sees one element
/// at a time, in the order of the offers. Consumers attach through [`source`](Self::source).
///
/// Dropping the hub stops it and completes its consumers at once, also while they still have elements
/// to read after [`complete`](Self::complete).
pub struct PartitionHub<T> {
  state: Arc<LockCell<PartitionHubState<T>>>,
  partitioner: Partitioner<T>,
}

impl<T: Send + 'static> PartitionHub<T> {
  /// Creates a hub that takes no element until `start_after_nr_of_consumers` consumers are
  /// attached.
  ///
  /// The `partitioner` picks one of the attached consumer ids for each element, or `None` to drop
  /// it. It is never called without an attached consumer. A panic or another id stops the hub.
  ///
  /// # Panics
  ///
  /// Panics if `buffer_size` is zero.
  #[must_use]
  pub fn new(
    start_after_nr_of_consumers: usize,
    buffer_size: usize,
    partitioner: impl FnMut(&[usize], &T) -> Option<usize> + Send + 'static,
  ) -> Self {
    let state = PartitionHubState {
      intake: PartitionIntake::new(start_after_nr_of_consumers, buffer_size).expect("buffer size must be positive"),
      peers: Vec::new(),
      left_before_attached: Vec::new(),
      pending: VecDeque::new(),
      phase: Phase::Open,
    };
    Self { state: Arc::new(LockCell::new(state)), partitioner: Box::new(partitioner) }
  }

  /// Handle through which consumers attach (the `Source` that the hub materializes to).
  #[must_use]
  pub fn source(&self) -> PartitionHubSource<T> {
    PartitionHubSource::new(self.state.clone())
  }

  /// Attaches the registered consumers, then routes the elements that waited for a consumer.
  pub fn process_registrations(&mut self) {
    let (waiting, consumers) = self.state.with(PartitionHubState::attach_pending);
    for element in waiting {
      if self.is_stopped() {
        break;
      }
      self.route(element, &consumers);
    }
  }

  /// Publishes `element`: routes it, or keeps it until a consumer is attached.
  ///
  /// Routing can stop the hub; [`failure`](Self::failure) then tells why.
  ///
  /// # Errors
  ///
  /// Returns the element when the shared buffer is full, too few consumers have been attached yet,
  /// or the hub has finished.
  pub fn offer(&mut self, element: T) -> Result<(), T> {
    if let Some((element, consumers)) = self.state.with(|state| state.admit(element))? {
      self.route(element, &consumers);
    }
    Ok(())
  }

  // The partitioner runs off the lock. A consumer that leaves meanwhile takes the element with it,
  // as if it had left right after the element was queued.
  fn route(&mut self, element: T, consumers: &[usize]) {
    let target = StreamError::catching(|| (self.partitioner)(consumers, &element));
    let discarded = self.state.with(|state| state.route(element, target, consumers));
    drop(discarded);
  }

  /// Finishes upstream: consumers complete after draining, and a hub without consumers stops.
  pub fn complete(&mut self) {
    let discarded = self.state.with(PartitionHubState::finish_upstream);
    drop(discarded);
  }

  /// Fails the hub and every consumer, discarding all queued elements.
  pub fn fail(&mut self, error: StreamError) {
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
    self.state.with(|state| matches!(state.phase, Phase::Stopped { .. }))
  }

  /// The error that stopped the hub: the one passed to [`fail`](Self::fail), a panic of the
  /// partitioner, or an id that the partitioner made up.
  #[must_use]
  pub fn failure(&self) -> Option<StreamError> {
    self.state.with(|state| match &state.phase {
      | Phase::Stopped { failure, .. } => failure.clone(),
      | Phase::Open | Phase::Finishing => None,
    })
  }
}

impl<T> Drop for PartitionHub<T> {
  // Hub.scala:1446-1475: `postStop` runs however the operator ends.
  fn drop(&mut self) {
    let discarded = self.state.with(PartitionHubState::shut_down);
    drop(discarded);
  }
}

struct PartitionPeer<T> {
  status: HubPeerStatus,
  queue: VecDeque<T>,
}

enum Phase {
  Open,
  // Upstream has finished and the attached consumers read what is queued for them.
  Finishing,
  // `consumers` is how the hub ends its consumers, also those that register later.
  Stopped { consumers: HubPeerStatus, failure: Option<StreamError> },
}

pub(crate) struct PartitionHubState<T> {
  intake: PartitionIntake,
  peers: Vec<PartitionPeer<T>>,
  // Consumers that left before the hub handled their registration.
  left_before_attached: Vec<usize>,
  pending: VecDeque<T>,
  phase: Phase,
}

impl<T> PartitionHubState<T> {
  fn buffered(&self) -> usize {
    self.pending.len() + self.peers.iter().map(|peer| peer.queue.len()).sum::<usize>()
  }

  fn attached(&self) -> Vec<usize> {
    (0..self.peers.len()).filter(|&id| self.peers[id].status.is_active()).collect()
  }

  // Hub.scala:1512-1524: a closed hub completes or fails the registrant at once.
  pub(crate) fn register(&mut self) -> usize {
    let status = match &self.phase {
      | Phase::Open => HubPeerStatus::Pending,
      | Phase::Finishing => HubPeerStatus::Completed,
      | Phase::Stopped { consumers, .. } => consumers.clone(),
    };
    self.peers.push(PartitionPeer { status, queue: VecDeque::new() });
    self.peers.len() - 1
  }

  // Hub.scala:1403-1430: the caller routes the returned elements like any other one. The `UnRegister` of
  // a consumer that has left meanwhile comes behind its registration, so that consumer counts, and it
  // takes the elements that the partitioner gives it.
  fn attach_pending(&mut self) -> (VecDeque<T>, Vec<usize>) {
    for peer in self.peers.iter_mut().filter(|peer| matches!(peer.status, HubPeerStatus::Pending)) {
      peer.status = HubPeerStatus::Active;
    }
    let mut attached = self.attached();
    attached.append(&mut self.left_before_attached);
    attached.sort_unstable();
    self.intake = self.intake.on_registrations(attached.len());
    let waiting = if self.intake.releases_waiting(attached.len()) { take(&mut self.pending) } else { VecDeque::new() };
    (waiting, attached)
  }

  fn admit(&mut self, element: T) -> Result<Option<(T, Vec<usize>)>, T> {
    let attached = self.peers.iter().filter(|peer| peer.status.is_active()).count();
    match self.intake.admit(matches!(self.phase, Phase::Open), self.buffered(), attached) {
      | PartitionAdmission::Refuse => Err(element),
      | PartitionAdmission::Wait => {
        self.pending.push_back(element);
        Ok(None)
      },
      | PartitionAdmission::Route => Ok(Some((element, self.attached()))),
    }
  }

  // Hub.scala:1353-1357, :1212-1236: an unknown id throws, which fails the operator. Its `postStop`
  // then completes the consumers (:1446-1475).
  fn route(
    &mut self,
    element: T,
    target: Result<Option<usize>, StreamError>,
    consumers: &[usize],
  ) -> (Option<T>, VecDeque<T>) {
    let error = match target.map(|chosen| self.judge(chosen, consumers)) {
      | Ok(PartitionRoute::Discard) => return (Some(element), VecDeque::new()),
      | Ok(PartitionRoute::Deliver(id)) => {
        self.peers[id].queue.push_back(element);
        return (None, VecDeque::new());
      },
      | Ok(PartitionRoute::Unknown(id)) => StreamError::from_message(format!("Invalid stream identifier: {id}")),
      | Err(error) => error,
    };
    (Some(element), self.stop(HubPeerStatus::Completed, Some(error)))
  }

  fn judge(&self, chosen: Option<usize>, consumers: &[usize]) -> PartitionRoute {
    let offered = chosen.is_some_and(|id| consumers.contains(&id));
    let attached = chosen.and_then(|id| self.peers.get(id)).is_some_and(|peer| peer.status.is_active());
    PartitionRoute::judge(chosen, offered, attached)
  }

  // Hub.scala:1537-1550: a consumer completes after reading what was queued before finish.
  pub(crate) fn poll(&mut self, id: usize) -> HubPoll<T> {
    let peer = &mut self.peers[id];
    if !peer.status.is_active() {
      return HubPoll::from_status(&peer.status);
    }
    if let Some(element) = peer.queue.pop_front() {
      return HubPoll::Element(element);
    }
    if matches!(self.phase, Phase::Finishing) {
      peer.status = HubPeerStatus::Completed;
      self.stop_if_drained();
    }
    HubPoll::from_status(&self.peers[id].status)
  }

  // Hub.scala:1422-1430: unregistering discards the consumer's queue.
  pub(crate) fn unregister(&mut self, id: usize) -> VecDeque<T> {
    let peer = &mut self.peers[id];
    if !peer.status.is_live() {
      return VecDeque::new();
    }
    if matches!(peer.status, HubPeerStatus::Pending) {
      self.left_before_attached.push(id);
    }
    peer.status = HubPeerStatus::Detached;
    let discarded = take(&mut peer.queue);
    self.stop_if_drained();
    discarded
  }

  // No element waits while the hub finishes, so there is nothing to discard.
  fn stop_if_drained(&mut self) {
    if matches!(self.phase, Phase::Finishing) && !self.peers.iter().any(|peer| peer.status.is_active()) {
      self.phase = Phase::Stopped { consumers: HubPeerStatus::Completed, failure: None };
    }
  }

  // Hub.scala:1370-1381: without consumers the hub stops at once and drops pending elements.
  fn finish_upstream(&mut self) -> VecDeque<T> {
    if !matches!(self.phase, Phase::Open) {
      return VecDeque::new();
    }
    if !self.peers.iter().any(|peer| peer.status.is_active()) {
      return self.stop(HubPeerStatus::Completed, None);
    }
    for peer in self.peers.iter_mut().filter(|peer| peer.status.is_live() && !peer.status.is_active()) {
      peer.status = HubPeerStatus::Completed;
    }
    self.phase = Phase::Finishing;
    VecDeque::new()
  }

  // Hub.scala:1433-1475: failure fails every consumer and discards every queued element. The error is
  // borrowed, so the caller drops one that an ended hub ignores off the lock.
  fn fail(&mut self, error: &StreamError) -> VecDeque<T> {
    if matches!(self.phase, Phase::Open) {
      self.stop(HubPeerStatus::Failed(error.clone()), Some(error.clone()))
    } else {
      VecDeque::new()
    }
  }

  fn shut_down(&mut self) -> VecDeque<T> {
    if matches!(self.phase, Phase::Stopped { .. }) {
      return VecDeque::new();
    }
    self.stop(HubPeerStatus::Completed, None)
  }

  fn stop(&mut self, consumers: HubPeerStatus, failure: Option<StreamError>) -> VecDeque<T> {
    let mut discarded = take(&mut self.pending);
    for peer in &mut self.peers {
      if peer.status.is_live() {
        peer.status = consumers.clone();
      }
      discarded.append(&mut peer.queue);
    }
    self.phase = Phase::Stopped { consumers, failure };
    discarded
  }

  pub(crate) fn status(&self, id: usize) -> HubPeerStatus {
    self.peers[id].status.clone()
  }

  pub(crate) fn queued(&self, id: usize) -> usize {
    self.peers[id].queue.len()
  }
}

#[cfg(test)]
#[path = "partition_hub_test.rs"]
mod tests;

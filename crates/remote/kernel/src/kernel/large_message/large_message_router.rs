// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Artery outbound multi-stream router (`Control`, `Ordinary`, `Large`) backed by typed
//! envelope queues and pure [`OutboundSendDecision`] routing (`Association.scala:172-200,380-520`).

use alloc::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  string::String,
  vec,
  vec::Vec,
};
use core::iter;

use fraktor_actor_kernel::kernel::collections::wildcard_index::WildcardIndex;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::association_state::{OutboundMessageKind, OutboundSendDecision};

use super::{LargeMessageError, StreamLaneDecision};
use crate::kernel::artery::artery_settings::ArterySettings;

#[cfg(test)]
#[path = "large_message_router_test.rs"]
mod tests;

/// Routes typed outbound envelopes `M` across control (`streamId = 1`), ordinary (`streamId = 2`),
/// and large-message (`streamId = 3`) lanes with independent frame budgets and non-starving queues.
#[derive(Debug, Clone)]
pub struct LargeMessageRouter<M> {
  priority_destinations: WildcardIndex<()>,
  large_destinations: WildcardIndex<()>,
  large_channel_enabled: bool,
  outbound_lanes: usize,
  maximum_frame_size: usize,
  maximum_large_frame_size: usize,
  cached_queue_index: BTreeMap<String, usize>,
  control_queue: DropOneByOne<VecDeque<M>>,
  large_queue: DropOneByOne<VecDeque<M>>,
  ordinary_queues: Vec<DropOneByOne<VecDeque<M>>>,
}

impl<M> LargeMessageRouter<M> {
  /// Control message stream identifier (`ArteryTransport.ControlStreamId`).
  pub const CONTROL_STREAM_ID: u8 = OutboundSendDecision::CONTROL_STREAM_ID;
  /// Ordinary message stream identifier (`ArteryTransport.OrdinaryStreamId`).
  pub const ORDINARY_STREAM_ID: u8 = OutboundSendDecision::ORDINARY_STREAM_ID;
  /// Large message stream identifier (`ArteryTransport.LargeStreamId`).
  pub const LARGE_STREAM_ID: u8 = OutboundSendDecision::LARGE_STREAM_ID;
  /// Control send-queue index (`Association.ControlQueueIndex`).
  pub const CONTROL_QUEUE_INDEX: usize = OutboundSendDecision::CONTROL_QUEUE_INDEX;
  /// Large-message send-queue index (`Association.LargeQueueIndex`).
  pub const LARGE_QUEUE_INDEX: usize = OutboundSendDecision::LARGE_QUEUE_INDEX;
  /// Base ordinary send-queue index (`Association.OrdinaryQueueIndex`).
  pub const ORDINARY_QUEUE_INDEX: usize = OutboundSendDecision::ORDINARY_QUEUE_INDEX;
  /// Minimum permitted frame size in bytes (`32 KiB`, `ArterySettings.scala:236,243`).
  pub const MIN_FRAME_SIZE: usize = 32 * 1024;

  /// Default ordinary frame size (`256 KiB`, `ArterySettings.scala:236`).
  pub const DEFAULT_MAX_FRAME_SIZE: usize = 256 * 1024;
  /// Default large-message frame size (`2 MiB`, `ArterySettings.scala:243`).
  pub const DEFAULT_MAX_LARGE_FRAME_SIZE: usize = 2 * 1024 * 1024;

  /// Creates a router with Pekko defaults (1 ordinary lane, 256 KiB ordinary / 2 MiB large limits).
  #[must_use]
  pub fn with_defaults() -> Self {
    Self {
      priority_destinations: WildcardIndex::new(),
      large_destinations: WildcardIndex::new(),
      large_channel_enabled: true,
      outbound_lanes: 1,
      maximum_frame_size: Self::DEFAULT_MAX_FRAME_SIZE,
      maximum_large_frame_size: Self::DEFAULT_MAX_LARGE_FRAME_SIZE,
      cached_queue_index: BTreeMap::new(),
      control_queue: DropOneByOne::default(),
      large_queue: DropOneByOne::default(),
      ordinary_queues: vec![DropOneByOne::default()],
    }
  }

  /// Creates a router with validated frame budgets and lane count.
  ///
  /// # Errors
  ///
  /// Returns an error when `outbound_lanes == 0`, either frame size is below 32 KiB, or a segment of a
  /// destination other than `**` itself ends with `**`.
  pub fn new(
    large_destinations: Vec<String>,
    outbound_lanes: usize,
    maximum_frame_size: usize,
    maximum_large_frame_size: usize,
  ) -> Result<Self, Box<LargeMessageError>> {
    if outbound_lanes == 0 {
      return Err(Box::new(LargeMessageError::InvalidLaneCount { outbound_lanes }));
    }
    for (setting, size) in
      [("maximum-frame-size", maximum_frame_size), ("maximum-large-frame-size", maximum_large_frame_size)]
    {
      if size < Self::MIN_FRAME_SIZE {
        return Err(Box::new(LargeMessageError::FrameSizeTooSmall { setting, size, min_size: Self::MIN_FRAME_SIZE }));
      }
    }
    let large_destinations = destination_index(&large_destinations)?;
    let mut ordinary_queues = Vec::with_capacity(outbound_lanes);
    for _ in 0..outbound_lanes {
      ordinary_queues.push(DropOneByOne::default());
    }
    Ok(Self {
      priority_destinations: WildcardIndex::new(),
      large_destinations,
      large_channel_enabled: true,
      outbound_lanes,
      maximum_frame_size,
      maximum_large_frame_size,
      cached_queue_index: BTreeMap::new(),
      control_queue: DropOneByOne::default(),
      large_queue: DropOneByOne::default(),
      ordinary_queues,
    })
  }

  /// Creates the router that the Artery settings describe. Without a large-message destination there
  /// is no large stream (`ArteryTransport.largeMessageChannelEnabled`).
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::InvalidDestination`] when a segment other than `**` itself ends with
  /// `**`.
  pub fn from_settings(settings: &ArterySettings) -> Result<Self, Box<LargeMessageError>> {
    let destinations = settings.values().large_message_destinations.clone();
    let has_large_stream = !destinations.is_empty();
    let advanced = settings.advanced().values();
    Self::new(destinations, advanced.outbound_lanes, advanced.maximum_frame_size, advanced.maximum_large_frame_size)
      .map(|router| router.with_large_channel_enabled(has_large_stream))
  }

  /// Configures priority message destination patterns routed onto the control stream
  /// (`Association.scala:486-488`). A pattern matches segment by segment, like the large-message
  /// destinations.
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::InvalidDestination`] when a segment other than `**` itself ends with
  /// `**`.
  pub fn with_priority_destinations(
    mut self,
    priority_destinations: Vec<String>,
  ) -> Result<Self, Box<LargeMessageError>> {
    self.priority_destinations = destination_index(&priority_destinations)?;
    self.cached_queue_index.clear();
    Ok(self)
  }

  /// Enables or disables the dedicated large-message stream (`ArteryTransport.largeMessageChannelEnabled`).
  #[must_use]
  pub fn with_large_channel_enabled(mut self, enabled: bool) -> Self {
    self.large_channel_enabled = enabled;
    self.cached_queue_index.clear();
    self
  }

  /// Returns the configured number of ordinary outbound lanes (`>= 1`).
  #[must_use]
  pub const fn outbound_lanes(&self) -> usize {
    self.outbound_lanes
  }

  /// Returns the cached send-queue index for `path`, if previously resolved.
  #[must_use]
  pub fn cached_send_queue_index(&self, path: &str) -> Option<usize> {
    self.cached_queue_index.get(path).copied()
  }

  /// Evaluates [`OutboundSendDecision`] for `kind` and `is_quarantined` using this router's
  /// priority destinations, large-message channel policy, and configured ordinary lane count.
  /// `lane_hash` selects the ordinary lane: the hash of the selection elements for an actor selection,
  /// the UID of the recipient path otherwise (`Association.scala:441-447,498-503`).
  #[must_use]
  pub fn evaluate_route(
    &self,
    kind: OutboundMessageKind,
    is_quarantined: bool,
    path: &str,
    lane_hash: u64,
  ) -> OutboundSendDecision {
    let is_priority = matches_destination(&self.priority_destinations, path);
    let is_large = matches_destination(&self.large_destinations, path);
    OutboundSendDecision::evaluate(
      kind,
      is_quarantined,
      is_priority,
      self.large_channel_enabled,
      is_large,
      self.outbound_lanes,
      lane_hash,
    )
  }

  /// Resolves and caches the target stream, queue index, and frame budget for a user destination.
  pub fn select_route(&mut self, path: &str, path_uid: u64) -> StreamLaneDecision {
    let queue_index = if let Some(&cached) = self.cached_queue_index.get(path) {
      cached
    } else {
      let is_priority = matches_destination(&self.priority_destinations, path);
      let is_large = matches_destination(&self.large_destinations, path);
      let computed = match OutboundSendDecision::evaluate(
        OutboundMessageKind::UserMessage,
        false,
        is_priority,
        self.large_channel_enabled,
        is_large,
        self.outbound_lanes,
        path_uid,
      ) {
        | OutboundSendDecision::Route { queue_index, .. } => queue_index,
        | OutboundSendDecision::DropQuarantined => Self::ORDINARY_QUEUE_INDEX,
      };
      self.cached_queue_index.insert(String::from(path), computed);
      computed
    };
    self.decision_for_queue_index(queue_index)
  }

  /// Validates the envelope payload against its routed stream's frame budget and enqueues `message`.
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::FrameExceedsBudget`] when `payload_len` exceeds the budget.
  pub fn enqueue(
    &mut self,
    path: &str,
    path_uid: u64,
    payload_len: usize,
    message: M,
  ) -> Result<StreamLaneDecision, Box<LargeMessageError>> {
    let decision = self.select_route(path, path_uid);
    self.enqueue_for_decision(decision, payload_len, message)
  }

  /// Validates `payload_len` against the control-stream frame budget and enqueues `message` on
  /// the control lane (`streamId = 1`, `queueIndex = 0`).
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::FrameExceedsBudget`] when `payload_len` exceeds `maximum_frame_size`.
  pub fn enqueue_control(
    &mut self,
    payload_len: usize,
    message: M,
  ) -> Result<StreamLaneDecision, Box<LargeMessageError>> {
    let decision = self.decision_for_queue_index(Self::CONTROL_QUEUE_INDEX);
    self.enqueue_for_decision(decision, payload_len, message)
  }

  /// Enqueues `message` directly onto `decision.queue_index()` after checking `payload_len`.
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::FrameExceedsBudget`] when `payload_len` exceeds the stream budget.
  pub fn enqueue_for_decision(
    &mut self,
    decision: StreamLaneDecision,
    payload_len: usize,
    message: M,
  ) -> Result<StreamLaneDecision, Box<LargeMessageError>> {
    if payload_len > decision.max_frame_size() {
      return Err(Box::new(LargeMessageError::FrameExceedsBudget {
        stream_id: decision.stream_id(),
        payload_len,
        max_frame_size: decision.max_frame_size(),
      }));
    }
    match decision.queue_index() {
      | Self::CONTROL_QUEUE_INDEX => self.control_queue.push_back(message),
      | Self::LARGE_QUEUE_INDEX => self.large_queue.push_back(message),
      | idx => self.ordinary_queues[idx - Self::ORDINARY_QUEUE_INDEX].push_back(message),
    }
    Ok(decision)
  }

  /// Puts a copy of `message` into the control queue, the large-message queue when that channel is
  /// enabled, and the queue of every ordinary lane. Returns the number of queues.
  pub(crate) fn enqueue_to_all(&mut self, message: &M) -> u32
  where
    M: Clone,
  {
    let large = self.large_channel_enabled.then_some(&mut self.large_queue);
    let queues = iter::once(&mut self.control_queue).chain(large).chain(&mut self.ordinary_queues);
    let mut sent = 0;
    for queue in queues {
      queue.push_back(message.clone());
      sent += 1;
    }
    sent
  }

  /// Builds a [`StreamLaneDecision`] for a previously computed `queue_index`.
  #[must_use]
  pub const fn decision_for_queue_index(&self, queue_index: usize) -> StreamLaneDecision {
    if queue_index == Self::CONTROL_QUEUE_INDEX {
      StreamLaneDecision::new(Self::CONTROL_STREAM_ID, queue_index, self.maximum_frame_size)
    } else if queue_index == Self::LARGE_QUEUE_INDEX {
      StreamLaneDecision::new(Self::LARGE_STREAM_ID, queue_index, self.maximum_large_frame_size)
    } else {
      StreamLaneDecision::new(Self::ORDINARY_STREAM_ID, queue_index, self.maximum_frame_size)
    }
  }

  /// Polls the next queued control-stream message (`streamId = 1`).
  pub fn poll_control(&mut self) -> Option<M> {
    self.control_queue.pop_front()
  }

  /// Polls the next queued ordinary message on `lane` (`streamId = 2`).
  pub fn poll_ordinary(&mut self, lane: usize) -> Option<M> {
    self.ordinary_queues.get_mut(lane).and_then(|queue| queue.pop_front())
  }

  /// Polls the next queued large message (`streamId = 3`).
  pub fn poll_large(&mut self) -> Option<M> {
    self.large_queue.pop_front()
  }

  /// Number of pending messages in the control queue.
  #[must_use]
  pub fn pending_control(&self) -> usize {
    self.control_queue.len()
  }

  /// Total number of pending messages across all ordinary lanes.
  #[must_use]
  pub fn pending_ordinary(&self) -> usize {
    self.ordinary_queues.iter().map(|queue| queue.len()).sum()
  }

  /// Number of pending messages in the large-message queue.
  #[must_use]
  pub fn pending_large(&self) -> usize {
    self.large_queue.len()
  }

  /// Drains all pending messages across control, large, and ordinary queues.
  pub fn drain_all(&mut self) -> Vec<M> {
    let mut out = Vec::with_capacity(self.pending_control() + self.pending_large() + self.pending_ordinary());
    out.extend(self.control_queue.drain(..));
    out.extend(self.large_queue.drain(..));
    for queue in &mut self.ordinary_queues {
      out.extend(queue.drain(..));
    }
    out
  }
}

/// Segments of an absolute path, without the empty one before the first `/`
/// (`ArterySettings.scala:74-78`).
fn path_segments(path: &str) -> Vec<&str> {
  path.trim_end_matches('/').split('/').skip(1).collect()
}

fn destination_index(patterns: &[String]) -> Result<WildcardIndex<()>, Box<LargeMessageError>> {
  let mut index = WildcardIndex::new();
  for pattern in patterns {
    index
      .insert_mut(&path_segments(pattern), ())
      .map_err(|error| Box::new(LargeMessageError::InvalidDestination(error)))?;
  }
  Ok(index)
}

fn matches_destination(destinations: &WildcardIndex<()>, path: &str) -> bool {
  !destinations.is_empty() && destinations.find(&path_segments(path)).is_some()
}

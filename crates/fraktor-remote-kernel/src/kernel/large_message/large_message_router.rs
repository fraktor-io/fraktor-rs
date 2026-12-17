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

//! Artery outbound lane router with dedicated large-message stream (`streamId = 3`).

use alloc::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  string::String,
  vec,
  vec::Vec,
};

use super::{LargeMessageError, StreamLaneDecision};

/// Routes outbound messages across ordinary (`streamId = 2`) and large-message (`streamId = 3`)
/// lanes with independent frame budgets and non-starving queues.
#[derive(Debug, Clone)]
pub struct LargeMessageRouter {
  large_destinations: Vec<String>,
  outbound_lanes: usize,
  maximum_frame_size: usize,
  maximum_large_frame_size: usize,
  cached_queue_index: BTreeMap<String, usize>,
  large_queue: VecDeque<(String, usize)>,
  ordinary_queues: Vec<VecDeque<(String, usize)>>,
}

impl LargeMessageRouter {
  /// Ordinary message stream identifier (`ArteryTransport.OrdinaryStreamId`).
  pub const ORDINARY_STREAM_ID: u8 = 2;
  /// Large message stream identifier (`ArteryTransport.LargeStreamId`).
  pub const LARGE_STREAM_ID: u8 = 3;
  /// Large-message send-queue index (`Association.LargeQueueIndex`).
  pub const LARGE_QUEUE_INDEX: usize = 1;
  /// Base ordinary send-queue index (`Association.OrdinaryQueueIndex`).
  pub const ORDINARY_QUEUE_INDEX: usize = 2;
  /// Minimum permitted frame size in bytes (`32 KiB`, `ArterySettings.scala:236,243`).
  pub const MIN_FRAME_SIZE: usize = 32 * 1024;

  /// Creates a router with validated frame budgets and lane count.
  ///
  /// # Errors
  ///
  /// Returns an error when `outbound_lanes == 0` or either frame size is below 32 KiB.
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
    Ok(Self {
      large_destinations,
      outbound_lanes,
      maximum_frame_size,
      maximum_large_frame_size,
      cached_queue_index: BTreeMap::new(),
      large_queue: VecDeque::new(),
      ordinary_queues: vec![VecDeque::new(); outbound_lanes],
    })
  }

  /// Returns the cached send-queue index for `path`, if previously resolved.
  #[must_use]
  pub fn cached_send_queue_index(&self, path: &str) -> Option<usize> {
    self.cached_queue_index.get(path).copied()
  }

  /// Resolves and caches the target stream, queue index, and frame budget for `path`.
  pub fn select_route(&mut self, path: &str, path_uid: u64) -> StreamLaneDecision {
    let queue_index = if let Some(&cached) = self.cached_queue_index.get(path) {
      cached
    } else {
      let computed = if matches_any(&self.large_destinations, path) {
        Self::LARGE_QUEUE_INDEX
      } else {
        let lane = usize::try_from(path_uid % (self.outbound_lanes as u64)).unwrap_or(0);
        Self::ORDINARY_QUEUE_INDEX + lane
      };
      self.cached_queue_index.insert(String::from(path), computed);
      computed
    };
    if queue_index == Self::LARGE_QUEUE_INDEX {
      StreamLaneDecision::new(Self::LARGE_STREAM_ID, queue_index, self.maximum_large_frame_size)
    } else {
      StreamLaneDecision::new(Self::ORDINARY_STREAM_ID, queue_index, self.maximum_frame_size)
    }
  }

  /// Validates the payload against its routed stream's frame budget and enqueues it.
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::FrameExceedsBudget`] when `payload_len` exceeds the budget.
  pub fn enqueue(
    &mut self,
    path: &str,
    path_uid: u64,
    payload_len: usize,
  ) -> Result<StreamLaneDecision, Box<LargeMessageError>> {
    let decision = self.select_route(path, path_uid);
    if payload_len > decision.max_frame_size() {
      return Err(Box::new(LargeMessageError::FrameExceedsBudget {
        stream_id: decision.stream_id(),
        payload_len,
        max_frame_size: decision.max_frame_size(),
      }));
    }
    let item = (String::from(path), payload_len);
    if decision.queue_index() == Self::LARGE_QUEUE_INDEX {
      self.large_queue.push_back(item);
    } else {
      self.ordinary_queues[decision.queue_index() - Self::ORDINARY_QUEUE_INDEX].push_back(item);
    }
    Ok(decision)
  }

  /// Polls the next queued ordinary message on `lane` (`streamId = 2`).
  pub fn poll_ordinary(&mut self, lane: usize) -> Option<(String, usize)> {
    self.ordinary_queues.get_mut(lane).and_then(VecDeque::pop_front)
  }

  /// Polls the next queued large message (`streamId = 3`).
  pub fn poll_large(&mut self) -> Option<(String, usize)> {
    self.large_queue.pop_front()
  }

  /// Total number of pending messages across all ordinary lanes.
  #[must_use]
  pub fn pending_ordinary(&self) -> usize {
    self.ordinary_queues.iter().map(VecDeque::len).sum()
  }

  /// Number of pending messages in the large-message queue.
  #[must_use]
  pub fn pending_large(&self) -> usize {
    self.large_queue.len()
  }
}

fn matches_any(patterns: &[String], path: &str) -> bool {
  patterns.iter().any(|p| p.strip_suffix('*').map_or_else(|| path == p, |prefix| path.starts_with(prefix)))
}

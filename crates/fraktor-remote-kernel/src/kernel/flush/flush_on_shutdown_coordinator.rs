// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Shutdown flush coordinator with `Flush`/`FlushAck` deduplication and draining
//! (`FlushOnShutdown.scala:43-101`).

use alloc::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  vec::Vec,
};

use super::FlushShutdownState;

/// Coordinates Artery flush-on-shutdown across remote associations (`FlushOnShutdown`).
#[derive(Debug, Clone, Default)]
pub struct FlushOnShutdownCoordinator {
  state: FlushShutdownState,
  pending_messages: BTreeMap<u64, VecDeque<Vec<u8>>>,
  delivered_messages: BTreeMap<u64, Vec<Vec<u8>>>,
  remaining_acks: BTreeMap<u64, u32>,
  flushed_uids: BTreeSet<u64>,
  flush_sent_count: u32,
}

impl FlushOnShutdownCoordinator {
  /// Creates a new coordinator in [`FlushShutdownState::Idle`].
  #[must_use]
  pub const fn new() -> Self {
    Self {
      state: FlushShutdownState::Idle,
      pending_messages: BTreeMap::new(),
      delivered_messages: BTreeMap::new(),
      remaining_acks: BTreeMap::new(),
      flushed_uids: BTreeSet::new(),
      flush_sent_count: 0,
    }
  }

  /// Current shutdown flush lifecycle state.
  #[must_use]
  pub const fn state(&self) -> FlushShutdownState {
    self.state
  }

  /// Enqueues an outbound message for `uid` prior to shutdown.
  pub fn enqueue_message(&mut self, uid: u64, payload: Vec<u8>) -> bool {
    if self.state != FlushShutdownState::Idle {
      return false;
    }
    self.pending_messages.entry(uid).or_default().push_back(payload);
    true
  }

  /// Initiates deduplicated shutdown flushing for `(uid, expected_acks)` associations.
  pub fn initiate_shutdown(&mut self, associations: &[(u64, u32)]) -> Vec<u64> {
    if self.state != FlushShutdownState::Idle {
      return Vec::new();
    }
    let mut emitted = Vec::new();
    for &(uid, expected_acks) in associations {
      if expected_acks == 0 || !self.flushed_uids.insert(uid) {
        continue;
      }
      self.remaining_acks.insert(uid, expected_acks);
      self.flush_sent_count = self.flush_sent_count.saturating_add(1);
      emitted.push(uid);
    }
    self.state =
      if self.remaining_acks.is_empty() { FlushShutdownState::Completed } else { FlushShutdownState::Flushing };
    emitted
  }

  /// Records a `FlushAck` from `uid`, ignoring unexpected or duplicate acknowledgements.
  pub fn on_flush_ack(&mut self, uid: u64) -> FlushShutdownState {
    if self.state != FlushShutdownState::Flushing {
      return self.state;
    }
    let Some(&acks_remaining) = self.remaining_acks.get(&uid) else {
      return self.state;
    };
    if acks_remaining <= 1 {
      self.remaining_acks.remove(&uid);
      if let Some(queue) = self.pending_messages.remove(&uid) {
        self.delivered_messages.entry(uid).or_default().extend(queue);
      }
    } else {
      self.remaining_acks.insert(uid, acks_remaining - 1);
    }
    if self.remaining_acks.is_empty() {
      self.state = FlushShutdownState::Completed;
    }
    self.state
  }

  /// Signals that the shutdown flush timeout elapsed (`FlushOnShutdown.scala:94-99`).
  pub fn on_timeout(&mut self) -> FlushShutdownState {
    if self.state == FlushShutdownState::Flushing {
      self.state = FlushShutdownState::TimedOut;
    }
    self.state
  }

  /// Total remaining `FlushAck` count across all active associations.
  #[must_use]
  pub fn total_remaining_acks(&self) -> u32 {
    self.remaining_acks.values().copied().sum()
  }

  /// Total number of deduplicated flush notifications emitted.
  #[must_use]
  pub const fn flush_sent_count(&self) -> u32 {
    self.flush_sent_count
  }

  /// Messages drained and delivered for `uid` during shutdown flush.
  #[must_use]
  pub fn delivered_for(&self, uid: u64) -> &[Vec<u8>] {
    self.delivered_messages.get(&uid).map_or(&[], Vec::as_slice)
  }
}

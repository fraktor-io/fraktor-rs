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

//! Per-entity write serialization and response-order preservation across persistence IDs.

use alloc::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  string::String,
  vec,
  vec::Vec,
};
use core::mem;

use fraktor_persistence_port::journal::{JournalWriteBatch, WriteResult};

use super::write_decisions::decisions_per_batch;

struct QueuedWrite {
  batch_id: u64,
  batch: JournalWriteBatch,
}

/// Serializes journal writes per persistence ID while preserving response order across IDs.
#[derive(Default)]
pub struct WriteCoordinator {
  queues: BTreeMap<String, VecDeque<QueuedWrite>>,
  order: VecDeque<String>,
  in_flight_ids: BTreeSet<String>,
  dispatched: Vec<(String, u64)>,
}

impl WriteCoordinator {
  /// Creates an empty write coordinator.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Enqueues an atomic write batch for its owning `persistence_id`.
  pub fn enqueue(&mut self, batch_id: u64, batch: JournalWriteBatch) {
    let pid = String::from(batch.persistence_id());
    let entry = self.queues.entry(pid.clone()).or_default();
    if entry.is_empty() {
      self.order.push_back(pid);
    }
    entry.push_back(QueuedWrite { batch_id, batch });
  }

  /// Drains at most one pending batch per distinct persistence ID into a single journal write call.
  ///
  /// Returns an empty vector if a previously dispatched wave is still awaiting [`Self::complete`].
  /// Any persistence ID with an active in-flight write is skipped until [`Self::complete`] runs.
  #[must_use]
  pub fn take_ready_batches(&mut self, max_batches: usize) -> Vec<JournalWriteBatch> {
    if !self.dispatched.is_empty() {
      return Vec::new();
    }
    let mut out = Vec::new();
    let mut deferred = VecDeque::new();
    while out.len() < max_batches {
      let Some(pid) = self.order.pop_front() else {
        break;
      };
      if self.in_flight_ids.contains(&pid) {
        deferred.push_back(pid);
        continue;
      }
      let Some(queue) = self.queues.get_mut(&pid) else {
        continue;
      };
      if let Some(queued) = queue.pop_front() {
        self.in_flight_ids.insert(pid.clone());
        self.dispatched.push((pid.clone(), queued.batch_id));
        out.push(queued.batch);
        if !queue.is_empty() {
          deferred.push_back(pid);
        } else {
          self.queues.remove(&pid);
        }
      }
    }
    while let Some(pid) = deferred.pop_front() {
      self.order.push_back(pid);
    }
    out
  }

  /// Maps a [`WriteResult`] back to `(persistence_id, batch_id, WriteResult)` in the exact order
  /// batches were dispatched, releasing per-ID serialization locks.
  ///
  /// Each result answers a write of that one batch, so a failure of the whole call stays apart from
  /// a rejection of the batch. Pass it to [`crate::lifecycle::PersistentActor::on_write_result`].
  #[must_use]
  pub fn complete(&mut self, result: WriteResult) -> Vec<(String, u64, WriteResult)> {
    let dispatched = mem::take(&mut self.dispatched);
    for (pid, _) in &dispatched {
      self.in_flight_ids.remove(pid);
    }
    match result.and_then(|decisions| decisions_per_batch(decisions, dispatched.len())) {
      | Ok(decisions) => dispatched
        .into_iter()
        .zip(decisions)
        .map(|((pid, batch_id), decision)| (pid, batch_id, Ok(vec![decision])))
        .collect(),
      | Err(err) => dispatched.into_iter().map(|(pid, batch_id)| (pid, batch_id, Err(err.clone()))).collect(),
    }
  }

  /// Returns `true` if `persistence_id` currently has a write in flight.
  #[must_use]
  pub fn is_in_flight(&self, persistence_id: &str) -> bool {
    self.in_flight_ids.contains(persistence_id)
  }
}

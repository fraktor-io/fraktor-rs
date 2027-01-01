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

//! Deterministic in-memory [`JournalPort`] with fault injection and pending-future hooks.

use std::{
  collections::BTreeMap,
  ops::RangeInclusive,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_persistence_domain::{OffsetSequence, QueryCursor};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  read_journal::{QueryPage, ReadJournalEnvelope, ReadJournalOffset},
};

use crate::{
  fault::{JournalFault, WakeGate},
  memory::{pending_port_future::StoreControl, query_window::QueryWindow, PendingPortFuture},
};

struct StoredEvent {
  offset: u64,
  record: JournalRecord,
}

/// What the journal keeps of one persistence ID. A deletion of its events leaves the numbers.
#[derive(Default)]
struct Entity {
  /// Offset of its first event.
  created: u64,
  highest: u64,
  events: Vec<StoredEvent>,
}

#[derive(Default)]
struct JournalState {
  offsets: OffsetSequence,
  entities: BTreeMap<String, Entity>,
  control: StoreControl<JournalFault>,
}

impl JournalState {
  /// Stores the events of one batch under the next global offsets.
  fn append(&mut self, persistence_id: String, rows: Vec<JournalRecord>) -> Result<(), JournalError> {
    let Some(highest) = rows.iter().map(|row| row.sequence_nr).max() else {
      return Ok(());
    };
    let reserved = u64::try_from(rows.len()).ok().and_then(|count| self.offsets.reserve(count));
    let (first, offsets) = reserved.ok_or_else(|| JournalError::Rejected("journal offsets exhausted".into()))?;
    self.offsets = offsets;
    let entity = self.entities.entry(persistence_id).or_insert_with(|| Entity { created: first, ..Entity::default() });
    entity.highest = entity.highest.max(highest);
    entity.events.extend((first..).zip(rows).map(|(offset, record)| StoredEvent { offset, record }));
    Ok(())
  }
}

/// Deterministic in-memory [`JournalPort`] that replays the events of several
/// writers in the order of their writes, with injected faults.
///
/// A clone shares the events, the faults and the gates. An
/// [`InMemoryReadJournal`](super::InMemoryReadJournal) queries the events.
#[derive(Clone, Default)]
pub struct InMemoryJournal {
  state: Arc<Mutex<JournalState>>,
}

impl InMemoryJournal {
  /// Creates an empty in-memory journal with immediate future completion.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Configures the number of auto-waking pending polls before each operation completes.
  #[must_use]
  pub fn with_pending_polls(self, polls: usize) -> Self {
    self.set_pending_polls(polls);
    self
  }

  /// Updates the number of auto-waking pending polls before each operation completes.
  pub fn set_pending_polls(&self, polls: usize) {
    self.lock_state().control.set_pending_polls(polls);
  }

  /// Arms a manual [`WakeGate`] for the next constructed journal future.
  pub fn arm_gate(&self, gate: WakeGate) {
    self.lock_state().control.arm_gate(gate);
  }

  /// Enqueues a one-shot [`JournalFault`] applied on the next matching operation poll.
  pub fn inject_fault(&self, fault: JournalFault) {
    self.lock_state().control.inject_fault(fault);
  }

  /// Returns the number of stored records currently retained for `persistence_id`.
  #[must_use]
  pub fn raw_record_count(&self, persistence_id: &str) -> usize {
    self.lock_state().entities.get(persistence_id).map_or(0, |entity| entity.events.len())
  }

  fn lock_state(&self) -> MutexGuard<'_, JournalState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn exec_write(&self, batches: Vec<JournalWriteBatch>) -> WriteResult {
    let mut state = self.lock_state();
    let fault = state
      .control
      .pop_fault(|f| matches!(f, JournalFault::WriteFail(_) | JournalFault::RejectBatch { .. }))
      .into_inner();
    if let Some(JournalFault::WriteFail(err)) = fault {
      return Err(err);
    }
    let rejected = match fault {
      | Some(JournalFault::RejectBatch { batch_index, reason }) => Some((batch_index, reason)),
      | _ => None,
    };
    let mut decisions = Vec::with_capacity(batches.len());
    for (idx, batch) in batches.into_iter().enumerate() {
      if let Some((target, ref reason)) = rejected {
        if idx == target {
          decisions.push(Err(JournalError::Rejected(reason.clone().into())));
          continue;
        }
      }
      let pid = batch.persistence_id().to_owned();
      decisions.push(state.append(pid, batch.into_records()));
    }
    Ok(decisions)
  }

  fn exec_replay(
    &self,
    persistence_id: &str,
    window: RangeInclusive<u64>,
    max: u64,
    mut recovery_callback: RecoveryCallback,
  ) -> Result<(), JournalError> {
    let (events, fault) = {
      let mut state = self.lock_state();
      let stored = state.entities.get(persistence_id).into_iter().flat_map(|entity| &entity.events);
      let events: Vec<JournalRecord> = stored
        .map(|event| &event.record)
        .filter(|event| !event.deleted && window.contains(&event.sequence_nr))
        .take(usize::try_from(max).unwrap_or(usize::MAX))
        .cloned()
        .collect();
      (events, state.control.pop_fault(|fault| matches!(fault, JournalFault::ReplayFailAfter { .. })).into_inner())
    };
    let Some(JournalFault::ReplayFailAfter { prefix_len, cause }) = fault else {
      return events.into_iter().try_for_each(recovery_callback);
    };
    events.into_iter().take(prefix_len).try_for_each(&mut recovery_callback)?;
    Err(cause)
  }

  fn exec_delete(&self, pid: &str, to_seq: u64) -> Result<(), JournalError> {
    let mut state = self.lock_state();
    if let Some(JournalFault::DeleteFail(err)) =
      state.control.pop_fault(|f| matches!(f, JournalFault::DeleteFail(_))).into_inner()
    {
      return Err(err);
    }
    if let Some(entity) = state.entities.get_mut(pid) {
      entity.events.retain(|event| event.record.sequence_nr > to_seq);
    }
    Ok(())
  }

  fn exec_read_highest(&self, pid: &str) -> Result<u64, JournalError> {
    let mut state = self.lock_state();
    if let Some(JournalFault::ReadHighestFail(err)) =
      state.control.pop_fault(|f| matches!(f, JournalFault::ReadHighestFail(_))).into_inner()
    {
      return Err(err);
    }
    Ok(state.entities.get(pid).map_or(0, |entity| entity.highest))
  }

  /// Of two events with one number the later one counts, as a second write replaces the first under its
  /// key in `LeveldbStore.scala:180-184`.
  pub(crate) fn query_by_id(&self, pid: &str, from: u64, to: u64, limit: usize) -> QueryPage<ReadJournalEnvelope, u64> {
    let state = self.lock_state();
    let Some(entity) = state.entities.get(pid) else {
      return QueryPage { rows: Vec::new(), highest: 0 };
    };
    let stored = entity.events.iter().filter(|event| !event.record.deleted);
    let found: BTreeMap<u64, &StoredEvent> = stored
      .filter(|event| QueryCursor::in_range(from, event.record.sequence_nr, to))
      .map(|event| (event.record.sequence_nr, event))
      .collect();
    QueryPage { rows: found.into_values().take(limit).map(envelope).collect(), highest: entity.highest }
  }

  /// Reads the events with `tag` in the order of their writes.
  pub(crate) fn query_by_tag(
    &self,
    tag: &str,
    window: QueryWindow,
  ) -> QueryPage<ReadJournalEnvelope, ReadJournalOffset> {
    let state = self.lock_state();
    let stored = state.entities.values().flat_map(|entity| &entity.events);
    let tagged = stored.filter(|event| !event.record.deleted && event.record.tags.iter().any(|name| name == tag));
    window.page(tagged.map(|event| (event.offset, event)), envelope)
  }

  /// Reads the names after `cursor` in their own order. A name stays when its events are deleted.
  pub(crate) fn query_names(
    &self,
    cursor: Option<&str>,
    to: u64,
    limit: usize,
  ) -> QueryPage<String, ReadJournalOffset> {
    let state = self.lock_state();
    let highest = state.entities.values().map(|entity| entity.created).max().unwrap_or(0);
    let after = |pid: &str| cursor.is_some_and(|cursor| pid > cursor);
    let names = state.entities.iter().filter(|(pid, entity)| {
      QueryCursor::advances(cursor.is_none(), entity.created != 0, after(pid), false, entity.created > to)
    });
    let rows = names.take(limit).map(|(pid, _)| pid.clone()).collect();
    QueryPage { rows, highest: ReadJournalOffset::from_position(highest) }
  }
}

fn envelope(StoredEvent { offset, record }: &StoredEvent) -> ReadJournalEnvelope {
  ReadJournalEnvelope {
    offset: ReadJournalOffset::from_position(*offset),
    persistence_id: record.persistence_id.to_string(),
    sequence_nr: record.sequence_nr,
    payload: record.payload.clone(),
    serializer_id: record.serializer_id,
    manifest: record.manifest.to_string(),
    timestamp_millis: record.timestamp_millis,
    tags: record.tags.clone(),
  }
}

impl JournalPort for InMemoryJournal {
  type WriteFuture<'a> = PendingPortFuture<'a, WriteResult>;
  type ReplayFuture<'a> = PendingPortFuture<'a, Result<(), JournalError>>;
  type DeleteFuture<'a> = PendingPortFuture<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = PendingPortFuture<'a, Result<u64, JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_write(batches))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || {
      self.exec_replay(persistence_id, from_sequence_nr..=to_sequence_nr, max, recovery_callback)
    })
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_delete(persistence_id, to_sequence_nr))
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, _from_seq: u64) -> Self::HighestSeqNrFuture<'a> {
    let (polls, gate) = self.lock_state().control.take_schedule();
    PendingPortFuture::new(polls, gate, move || self.exec_read_highest(persistence_id))
  }
}

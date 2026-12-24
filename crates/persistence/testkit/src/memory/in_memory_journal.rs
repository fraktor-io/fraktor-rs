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
  sync::{Mutex, MutexGuard},
};

use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};

use crate::{
  fault::{JournalFault, WakeGate},
  memory::{pending_port_future::StoreControl, PendingPortFuture},
};

#[derive(Default)]
struct JournalState {
  records: BTreeMap<String, Vec<JournalRecord>>,
  highest: BTreeMap<String, u64>,
  control: StoreControl<JournalFault>,
}

/// Deterministic in-memory [`JournalPort`] that replays the events of several
/// writers in the order of their writes, with injected faults.
#[derive(Default)]
pub struct InMemoryJournal {
  state: Mutex<JournalState>,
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

  /// Returns the total raw record count (including deleted markers) stored for `persistence_id`.
  #[must_use]
  pub fn raw_record_count(&self, persistence_id: &str) -> usize {
    self.lock_state().records.get(persistence_id).map_or(0, Vec::len)
  }

  fn lock_state(&self) -> MutexGuard<'_, JournalState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn exec_write(&self, batches: Vec<JournalWriteBatch>) -> WriteResult {
    let mut state = self.lock_state();
    let fault = state.control.pop_fault(|f| matches!(f, JournalFault::WriteFail(_) | JournalFault::RejectBatch { .. }));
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
      let rows = batch.into_records();
      if let Some(max_seq) = rows.iter().map(|r| r.sequence_nr).max() {
        let entry = state.highest.entry(pid.clone()).or_insert(0);
        *entry = (*entry).max(max_seq);
      }
      state.records.entry(pid).or_default().extend(rows);
      decisions.push(Ok(()));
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
      let stored = state.records.get(persistence_id).into_iter().flatten();
      let events: Vec<JournalRecord> = stored
        .filter(|event| !event.deleted && window.contains(&event.sequence_nr))
        .take(usize::try_from(max).unwrap_or(usize::MAX))
        .cloned()
        .collect();
      (events, state.control.pop_fault(|fault| matches!(fault, JournalFault::ReplayFailAfter { .. })))
    };
    let Some(JournalFault::ReplayFailAfter { prefix_len, cause }) = fault else {
      return events.into_iter().try_for_each(recovery_callback);
    };
    events.into_iter().take(prefix_len).try_for_each(&mut recovery_callback)?;
    Err(cause)
  }

  fn exec_delete(&self, pid: &str, to_seq: u64) -> Result<(), JournalError> {
    let mut state = self.lock_state();
    if let Some(JournalFault::DeleteFail(err)) = state.control.pop_fault(|f| matches!(f, JournalFault::DeleteFail(_))) {
      return Err(err);
    }
    if let Some(rows) = state.records.get_mut(pid) {
      for row in rows.iter_mut().filter(|r| r.sequence_nr <= to_seq) {
        row.deleted = true;
      }
    }
    Ok(())
  }

  fn exec_read_highest(&self, pid: &str) -> Result<u64, JournalError> {
    let mut state = self.lock_state();
    if let Some(JournalFault::ReadHighestFail(err)) =
      state.control.pop_fault(|f| matches!(f, JournalFault::ReadHighestFail(_)))
    {
      return Err(err);
    }
    Ok(state.highest.get(pid).copied().unwrap_or(0))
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

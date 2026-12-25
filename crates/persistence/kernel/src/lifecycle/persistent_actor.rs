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

//! Sans-IO persistent actor lifecycle state machine.

use alloc::{collections::VecDeque, vec, vec::Vec};
use core::num::{NonZeroU64, NonZeroUsize};

use fraktor_persistence_domain::{
  effector::{CommandDecision, EffectorEvent, EffectorPhase},
  event_sourcing::{SequenceNr, SnapshotSelectionCriteria},
  journal_failure::PendingRestart,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, JournalWriteBatch, WriteResult, WriterUuid},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection},
};

use crate::replay::{ReplayFilter, ReplayFilterIssue, ReplayPager, ReplayResult};

use super::{
  write_decisions::decisions_per_batch, PersistenceCommand, PersistenceConfig, PersistenceOutcome, RestartError,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryStage {
  Idle,
  AwaitingSnapshot,
  AwaitingSnapshotDecision { snapshot_seq: u64 },
  AwaitingHighestSeqNr,
  Replaying,
  Done,
}

#[derive(Clone, Debug)]
struct InFlightWrite {
  session_id: u64,
  batch_id: u64,
  records: Vec<JournalRecord>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SnapshotDue {
  sequence_nr: u64,
  /// `true` for a periodic retention snapshot; `false` for a post-recovery snapshot
  /// (`SnapshotWithoutRetention`, `ReplayingEvents.scala:324-329`).
  with_retention: bool,
}

const DEFAULT_MAX_OLD_WRITERS: NonZeroUsize = NonZeroUsize::new(10).expect("not zero");

/// Sans-IO event-sourced actor coordinating recovery, stashing, writes, and retention.
pub struct PersistentActor<M> {
  config: PersistenceConfig,
  phase: EffectorPhase,
  recovery_stage: RecoveryStage,
  session_id: u64,
  next_batch_id: u64,
  last_sequence_nr: SequenceNr,
  journal_highest: u64,
  pager: Option<ReplayPager>,
  active_recovery_batch_id: Option<u64>,
  filter: ReplayFilter,
  stash: VecDeque<M>,
  in_flight_write: Option<InFlightWrite>,
  writer: WriterUuid,
  write_restarts: u32,
  pending_restart: Option<PendingRestart>,
  /// Sequence number of the snapshot that retention or recovery waits for. A later one answers, too.
  snapshot_due: Option<SnapshotDue>,
  /// Count of events replayed during the current recovery (`ReplayingEvents.scala:145, 325`).
  replayed_events: u64,
  /// Skips a period that ends before the retention of an earlier one did
  /// (`retentionInProgress`, `BehaviorSetup.scala:201-303`).
  retention_in_progress: bool,
}

impl<M> PersistentActor<M> {
  /// Creates a new persistent actor starting in [`EffectorPhase::INITIAL`].
  ///
  /// `config` can serve many incarnations. `writer` identifies this one, so pass a new value each
  /// time. A reused value lets a later recovery apply a late record of the earlier incarnation.
  #[must_use]
  pub fn new(config: PersistenceConfig, writer: WriterUuid) -> Self {
    let filter =
      ReplayFilter::from_non_zero(config.replay_filter_mode, config.replay_window_size, DEFAULT_MAX_OLD_WRITERS);
    Self {
      config,
      phase: EffectorPhase::INITIAL,
      recovery_stage: RecoveryStage::Idle,
      session_id: 1,
      next_batch_id: 1,
      last_sequence_nr: SequenceNr::ZERO,
      journal_highest: 0,
      pager: None,
      active_recovery_batch_id: None,
      filter,
      stash: VecDeque::new(),
      in_flight_write: None,
      writer,
      write_restarts: 0,
      pending_restart: None,
      snapshot_due: None,
      replayed_events: 0,
      retention_in_progress: false,
    }
  }

  /// Returns the current lifecycle phase.
  #[must_use]
  pub const fn phase(&self) -> EffectorPhase {
    self.phase
  }

  /// Returns the actor's current sequence number position.
  #[must_use]
  pub const fn last_sequence_nr(&self) -> u64 {
    self.last_sequence_nr.value()
  }

  /// Returns the journal high-water mark observed during recovery.
  #[must_use]
  pub const fn journal_highest_sequence_nr(&self) -> u64 {
    self.journal_highest
  }

  /// Returns the number of invalid replayed records found in the latest recovery.
  ///
  /// Report a non-zero count to the operator: records are missing from the recovered state in
  /// [`ReplayFilterMode::RepairByDiscardOld`](crate::replay::ReplayFilterMode::RepairByDiscardOld),
  /// and are applied out of order in [`ReplayFilterMode::Warn`](crate::replay::ReplayFilterMode::Warn).
  #[must_use]
  pub const fn replay_warnings(&self) -> u64 {
    self.filter.warnings()
  }

  /// Returns the undrained invalid-event diagnostics recorded during the latest recovery.
  #[must_use]
  pub fn replay_issues(&self) -> &[ReplayFilterIssue] {
    self.filter.issues()
  }

  /// Drains and returns invalid-event diagnostics recorded during recovery so the host can log
  /// them (`ReplayFilter.scala:92-103, 181-185`).
  #[must_use]
  pub fn drain_replay_issues(&mut self) -> Vec<ReplayFilterIssue> {
    self.filter.drain_issues()
  }

  /// Returns the active session identifier used to reject stale replies.
  #[must_use]
  pub const fn session_id(&self) -> u64 {
    self.session_id
  }

  /// Returns the restart that the actor waits for after a failed write, if any.
  ///
  /// [`Self::phase`] is [`EffectorPhase::Stopping`] both while the actor waits for a restart and
  /// after a requested stop. Only the first one has a pending restart.
  #[must_use]
  pub const fn pending_restart(&self) -> Option<PendingRestart> {
    self.pending_restart
  }

  /// Hands over the stashed commands of an actor that stops, in the order of their arrival.
  ///
  /// Call it after [`PersistenceCommand::StopActor`]. Before that, and while a restart is pending,
  /// it returns nothing, because the actor can still handle the commands. Pekko returns them to the
  /// mailbox, where they become dead letters (`Eventsourced.scala:309-313`). Commands that are not
  /// taken disappear together with the actor.
  #[must_use = "commands that are not reported disappear without a trace"]
  pub fn take_unhandled(&mut self) -> Vec<M> {
    let stops = matches!(self.phase, EffectorPhase::Stopping | EffectorPhase::Stopped);
    if !stops || self.pending_restart.is_some() {
      return Vec::new();
    }
    self.stash.drain(..).collect()
  }

  /// Returns the number of commands currently stashed.
  #[must_use]
  pub fn stashed_len(&self) -> usize {
    self.stash.len()
  }

  /// Returns `true` while [`RetentionCriteria`](fraktor_persistence_domain::event_sourcing::RetentionCriteria)
  /// asks for a snapshot. Save one of the current state, and report the result to
  /// [`Self::on_snapshot_saved`].
  ///
  /// Events that complete a period ask for no snapshot while the deletions for an earlier one run. The
  /// next period covers the skipped one (`Running.scala:816-830`).
  #[must_use]
  pub const fn snapshot_recommended(&self) -> bool {
    self.snapshot_due.is_some()
  }

  /// Starts recovery, emitting initial storage commands.
  ///
  /// For [`fraktor_persistence_domain::event_sourcing::Recovery::None`], snapshot loading and
  /// event replay are skipped while the journal high-water mark is still queried so sequence
  /// numbers are never reused.
  pub fn start(&mut self) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    if self.recovery_stage != RecoveryStage::Idle {
      return (Vec::new(), Vec::new());
    }
    let criteria = self.config.recovery.snapshot_criteria();
    if criteria == SnapshotSelectionCriteria::NONE {
      self.recovery_stage = RecoveryStage::AwaitingHighestSeqNr;
      let cmd = self.read_highest_cmd();
      return (Vec::new(), vec![cmd]);
    }
    self.recovery_stage = RecoveryStage::AwaitingSnapshot;
    let batch_id = self.alloc_batch_id();
    self.active_recovery_batch_id = Some(batch_id);
    let selection = SnapshotSelection {
      min_sequence_nr: criteria.min_sequence_nr(),
      max_sequence_nr: criteria.max_sequence_nr(),
      min_timestamp_millis: criteria.min_timestamp(),
      max_timestamp_millis: criteria.max_timestamp(),
    };
    (
      Vec::new(),
      vec![PersistenceCommand::LoadSnapshot {
        session_id: self.session_id,
        batch_id,
        persistence_id: self.config.persistence_id.clone(),
        selection,
      }],
    )
  }

  /// Handles the snapshot store load response, rejecting stale sessions.
  ///
  /// `session_id` is unique only within this actor. Never pass a reply to another actor.
  pub fn on_snapshot_loaded(
    &mut self,
    session_id: u64,
    result: Result<Option<SnapshotRecord>, SnapshotError>,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    if session_id != self.session_id || self.recovery_stage != RecoveryStage::AwaitingSnapshot {
      return (Vec::new(), Vec::new());
    }
    self.active_recovery_batch_id = None;
    match result {
      | Err(_) if self.config.snapshot_is_optional => {
        self.recovery_stage = RecoveryStage::AwaitingHighestSeqNr;
        let cmd = self.read_highest_cmd();
        (Vec::new(), vec![cmd])
      },
      | Err(err) => {
        self.phase = EffectorPhase::Stopped;
        self.recovery_stage = RecoveryStage::Done;
        (vec![PersistenceOutcome::SnapshotLoadFailed(err)], vec![PersistenceCommand::StopActor])
      },
      | Ok(Some(record))
        if self.config.recovery.snapshot_criteria().matches(record.sequence_nr, record.timestamp_millis) =>
      {
        self.recovery_stage = RecoveryStage::AwaitingSnapshotDecision { snapshot_seq: record.sequence_nr };
        (vec![PersistenceOutcome::SnapshotOffer(record)], Vec::new())
      },
      | Ok(_) => {
        self.recovery_stage = RecoveryStage::AwaitingHighestSeqNr;
        let cmd = self.read_highest_cmd();
        (Vec::new(), vec![cmd])
      },
    }
  }

  /// Records whether the actor accepted the offered snapshot, then begins tail recovery.
  pub fn accept_snapshot(&mut self, accepted: bool) -> Vec<PersistenceCommand> {
    let RecoveryStage::AwaitingSnapshotDecision { snapshot_seq } = self.recovery_stage else {
      return Vec::new();
    };
    if accepted {
      self.last_sequence_nr = SequenceNr::new(snapshot_seq);
    }
    self.recovery_stage = RecoveryStage::AwaitingHighestSeqNr;
    vec![self.read_highest_cmd()]
  }

  /// Handles the journal's highest sequence number reply, starting paged replay or finishing recovery.
  ///
  /// `session_id` is unique only within this actor. Never pass a reply to another actor.
  pub fn on_highest_sequence_nr(
    &mut self,
    session_id: u64,
    result: Result<u64, JournalError>,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    if session_id != self.session_id || self.recovery_stage != RecoveryStage::AwaitingHighestSeqNr {
      return (Vec::new(), Vec::new());
    }
    self.active_recovery_batch_id = None;
    let highest = match result {
      | Ok(h) => h,
      | Err(err) => return self.fail_recovery(err),
    };
    self.journal_highest = highest;
    let effective_to = self.config.recovery.to_sequence_nr().min(highest);
    let Some(from_seq) = self.last_sequence_nr.next() else {
      return self.finish_recovery();
    };
    if from_seq.value() > effective_to || self.config.recovery.replay_max() == 0 {
      return self.finish_recovery();
    }
    let batch_id = self.alloc_batch_id();
    let page_size = self.config.replay_page_size.max(1);
    let pager = ReplayPager::new(
      self.config.persistence_id.clone(),
      self.session_id,
      batch_id,
      from_seq.value(),
      effective_to,
      self.config.recovery.replay_max(),
      page_size,
    );
    let Some(next_cmd) = pager.next_read() else {
      return self.finish_recovery();
    };
    self.active_recovery_batch_id = Some(batch_id);
    self.pager = Some(pager);
    self.recovery_stage = RecoveryStage::Replaying;
    (Vec::new(), vec![next_cmd])
  }

  /// Handles one bounded replay page result, preserving writer filter semantics and stale rejection.
  ///
  /// `session_id` is unique only within this actor. Never pass a reply to another actor.
  pub fn on_replay_page(
    &mut self,
    session_id: u64,
    batch_id: u64,
    result: ReplayResult,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    if self.recovery_stage != RecoveryStage::Replaying {
      return (Vec::new(), Vec::new());
    }
    let Some(pager) = self.pager.as_mut() else {
      return (Vec::new(), Vec::new());
    };
    let Some(accepted) = pager.accept_page(session_id, batch_id, result) else {
      return (Vec::new(), Vec::new());
    };
    let closed = pager.is_closed();
    match accepted {
      | Ok(rows) => self.handle_replay_rows(rows, closed),
      | Err(failure) => self.handle_replay_failure(failure.prefix, failure.cause),
    }
  }

  /// Acknowledges the last replay page and returns the next [`PersistenceCommand::ReplayPage`], if any.
  pub fn ack_replay_batch(&mut self, session_id: u64, batch_id: u64) -> Option<PersistenceCommand> {
    if self.recovery_stage != RecoveryStage::Replaying {
      return None;
    }
    let pager = self.pager.as_mut()?;
    if !pager.ack_batch(session_id, batch_id) {
      return None;
    }
    pager.next_read()
  }

  /// Routes an incoming command according to [`EffectorPhase::on_command_with_backlog`], keeping
  /// FIFO order behind any commands still waiting in the stash.
  pub fn on_command(&mut self, command: M) -> PersistenceOutcome<M> {
    let capacity = self.config.stash_capacity.map(NonZeroU64::get);
    match self.phase.on_command_with_backlog(self.stash.len() as u64, capacity) {
      | CommandDecision::Handle => PersistenceOutcome::CommandReady(command),
      | CommandDecision::Stash => {
        self.stash.push_back(command);
        PersistenceOutcome::CommandStashed
      },
      | CommandDecision::Overflow => self.handle_stash_overflow(command),
      | CommandDecision::Discard => PersistenceOutcome::CommandDiscarded(command),
    }
  }

  fn handle_stash_overflow(&mut self, command: M) -> PersistenceOutcome<M> {
    let next = self.phase.on_stash_overflow(self.config.stash_overflow_strategy);
    if next == EffectorPhase::Stopped {
      self.recovery_stage = RecoveryStage::Done;
      self.pager = None;
      self.active_recovery_batch_id = None;
      self.in_flight_write = None;
      self.pending_restart = None;
    }
    self.phase = next;
    PersistenceOutcome::StashOverflow(command)
  }

  /// Pops the next stashed command in FIFO order when the actor is in [`EffectorPhase::Ready`].
  pub fn pop_stashed(&mut self) -> Option<M> {
    if self.phase != EffectorPhase::Ready {
      return None;
    }
    self.stash.pop_front()
  }

  /// Begins persisting a batch of events in [`EffectorPhase::Ready`], assigning monotonic sequence numbers.
  ///
  /// When `events` is empty and the actor is ready, no journal write is emitted and the actor stays
  /// in [`EffectorPhase::Ready`], returning `Ok(None)` (`Eventsourced.scala:427, 475`).
  ///
  /// # Errors
  ///
  /// Returns [`JournalError`] if the actor is not ready, sequence numbers would overflow
  /// `u64::MAX`, or a record has a mismatched `persistence_id`.
  pub fn persist(&mut self, mut events: Vec<JournalRecord>) -> Result<Option<PersistenceCommand>, JournalError> {
    if self.phase != EffectorPhase::Ready || self.in_flight_write.is_some() {
      return Err(JournalError::Unavailable("actor is not ready to persist".into()));
    }
    if events.is_empty() {
      return Ok(None);
    }
    let mut cursor = self.last_sequence_nr;
    for record in &mut events {
      cursor = cursor.next().ok_or(JournalError::InvalidSequence { expected_min: u64::MAX, actual: u64::MAX })?;
      record.sequence_nr = cursor.value();
      record.writer_uuid = self.writer.as_str().into();
    }
    let batch = JournalWriteBatch::new(self.config.persistence_id.clone(), events.clone())?;
    let next_phase = self
      .phase
      .on_event(EffectorEvent::PersistStarted)
      .ok_or_else(|| JournalError::Unavailable("illegal persist transition".into()))?;
    self.phase = next_phase;
    let batch_id = self.alloc_batch_id();
    self.in_flight_write = Some(InFlightWrite { session_id: self.session_id, batch_id, records: events });
    Ok(Some(PersistenceCommand::WriteBatch { session_id: self.session_id, batch_id, batches: vec![batch] }))
  }

  /// Handles the journal's response to an in-flight write, rejecting stale or late replies.
  ///
  /// `session_id` is unique only within this actor. Never pass a reply to another actor.
  pub fn on_write_result(
    &mut self,
    session_id: u64,
    batch_id: u64,
    result: WriteResult,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    let Some(in_flight) = self.in_flight_write.as_ref() else {
      return (Vec::new(), Vec::new());
    };
    if in_flight.session_id != session_id || in_flight.batch_id != batch_id {
      return (Vec::new(), Vec::new());
    }
    let Some(in_flight) = self.in_flight_write.take() else {
      return (Vec::new(), Vec::new());
    };
    match result {
      | Ok(decisions) => match decisions_per_batch(decisions, 1) {
        | Ok(decisions) => self.handle_write_decision(in_flight, decisions.into_iter().collect()),
        | Err(cause) => self.handle_uncertain_write_failure(cause),
      },
      | Err(cause) => self.handle_uncertain_write_failure(cause),
    }
  }

  /// Handles an operation timeout during recovery or persistence, invalidating the session against late replies.
  ///
  /// `session_id` is unique only within this actor. Never pass a reply to another actor.
  pub fn on_timeout(
    &mut self,
    session_id: u64,
    batch_id: u64,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    if session_id != self.session_id {
      return (Vec::new(), Vec::new());
    }
    if let Some(ref in_flight) = self.in_flight_write {
      if in_flight.batch_id == batch_id {
        self.in_flight_write = None;
        return self.handle_uncertain_write_failure(JournalError::Unavailable("journal write timed out".into()));
      }
    }
    if self.active_recovery_batch_id == Some(batch_id) {
      self.session_id = self.session_id.saturating_add(1);
      return self.fail_recovery(JournalError::Unavailable("recovery timed out".into()));
    }
    (Vec::new(), Vec::new())
  }

  /// Starts recovery again as `writer`, once the delay of [`Self::pending_restart`] has passed.
  ///
  /// The stashed commands and the number of restarts are kept. Every event is recovered again, so
  /// discard the state of the failed incarnation first.
  ///
  /// The journal may still store the failed write after this recovery. Replay discards that record
  /// only if it sees an earlier record of the same writer. If it sees none, because the journal was
  /// empty, a snapshot or a deletion covers them, or the failed write was the first one of its
  /// writer, replay takes the late record for a newer writer and discards the records stored before
  /// it from that number on. Pekko behaves in the same way. A journal prevents this by following
  /// the recommendation of `JournalPort::read_highest_sequence_nr`.
  ///
  /// # Errors
  ///
  /// Returns [`RestartError::NotPending`] if no restart is pending, and
  /// [`RestartError::SameWriter`] if `writer` is the writer of the failed incarnation. The actor
  /// does not change in either case.
  pub fn restart(
    &mut self,
    writer: WriterUuid,
  ) -> Result<(Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>), RestartError> {
    if self.pending_restart.is_none() {
      return Err(RestartError::NotPending);
    }
    if writer == self.writer {
      return Err(RestartError::SameWriter);
    }
    self.writer = writer;
    self.pending_restart = None;
    self.phase = EffectorPhase::INITIAL;
    self.recovery_stage = RecoveryStage::Idle;
    self.last_sequence_nr = SequenceNr::ZERO;
    self.journal_highest = 0;
    self.pager = None;
    self.active_recovery_batch_id = None;
    self.filter = ReplayFilter::from_non_zero(
      self.config.replay_filter_mode,
      self.config.replay_window_size,
      DEFAULT_MAX_OLD_WRITERS,
    );
    self.in_flight_write = None;
    self.snapshot_due = None;
    self.replayed_events = 0;
    self.retention_in_progress = false;
    Ok(self.start())
  }

  /// Handles a snapshot save completion and emits the deletion that retention asks for next.
  ///
  /// A snapshot that [`Self::snapshot_recommended`] did not ask for deletes nothing
  /// (`Running.scala:918-946`). For a failed save, retention deletes nothing and waits for the next
  /// period (`Running.scala:950-954`). The host of the store deletes the snapshot itself (`SnapshotStore.scala:80-84`).
  ///
  /// With `delete_events_on_snapshot`, the deletion is [`PersistenceCommand::DeleteMessages`]. Report its
  /// result to [`Self::on_messages_deleted`], which then deletes the older snapshots. Otherwise, it is
  /// [`PersistenceCommand::DeleteSnapshots`], whose result goes to [`Self::on_snapshots_deleted`].
  ///
  /// `session_id` is unique only within this actor. Never pass a reply to another actor.
  pub fn on_snapshot_saved(
    &mut self,
    session_id: u64,
    sequence_nr: u64,
    result: Result<(), SnapshotError>,
    only_one_snapshot: bool,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    if session_id == 0 || session_id > self.session_id {
      return (Vec::new(), Vec::new());
    }
    let due = self.snapshot_due.filter(|due| sequence_nr >= due.sequence_nr);
    if due.is_some() {
      self.snapshot_due = None;
    }
    let with_retention = due.is_some_and(|entry| entry.with_retention);
    if let Err(err) = result {
      self.retention_in_progress &= !with_retention;
      return (vec![PersistenceOutcome::SnapshotSaveFailed(err)], Vec::new());
    }
    let saved = vec![PersistenceOutcome::SnapshotSaved { sequence_nr }];
    if !with_retention {
      return (saved, Vec::new());
    }
    let retention = self.config.retention;
    let snapshots = retention
      .snapshots_to_delete_after_save(sequence_nr, only_one_snapshot)
      .map(|upper| self.delete_snapshots(upper));
    let events = retention.events_to_delete(sequence_nr, only_one_snapshot).filter(|upper| *upper > 0).map(|upper| {
      PersistenceCommand::DeleteMessages {
        session_id: self.session_id,
        persistence_id: self.config.persistence_id.clone(),
        to_sequence_nr: upper,
      }
    });
    let deletions: Vec<_> = snapshots.into_iter().chain(events).collect();
    // An answer from before a restart may have ended the wait already (`BehaviorSetup.scala:235-249`).
    self.retention_in_progress &= !deletions.is_empty();
    (saved, deletions)
  }

  /// Handles the result of [`PersistenceCommand::DeleteMessages`], and returns the deletion of the
  /// snapshots that the remaining events do not need. Report the result of that deletion to
  /// [`Self::on_snapshots_deleted`].
  ///
  /// A failed deletion keeps every snapshot, because the events that were to go still need them. A
  /// result that arrives during recovery is ignored (`ReplayingSnapshot.scala:157-162`,
  /// `ReplayingEvents.scala:215-216, 253-257`).
  #[must_use]
  pub fn on_messages_deleted(
    &mut self,
    session_id: u64,
    to_sequence_nr: u64,
    result: &Result<(), JournalError>,
    only_one_snapshot: bool,
  ) -> Option<PersistenceCommand> {
    let recovering = matches!(self.phase, EffectorPhase::Recovering { .. });
    if recovering || session_id == 0 || session_id > self.session_id {
      return None;
    }
    let upper = result
      .is_ok()
      .then(|| self.config.retention.snapshots_to_delete_after_events(to_sequence_nr, only_one_snapshot))
      .flatten();
    if upper.is_none() {
      self.retention_in_progress = false;
    }
    upper.map(|upper| self.delete_snapshots(upper))
  }

  /// Handles the result of [`PersistenceCommand::DeleteSnapshots`], whether it succeeded or failed.
  ///
  /// Retention asks for no further snapshot until then (`Running.scala:1085-1093`).
  pub fn on_snapshots_deleted(&mut self, session_id: u64) {
    if session_id != 0 && session_id <= self.session_id {
      self.retention_in_progress = false;
    }
  }

  fn delete_snapshots(&self, max_sequence_nr: u64) -> PersistenceCommand {
    PersistenceCommand::DeleteSnapshots {
      session_id: self.session_id,
      persistence_id: self.config.persistence_id.clone(),
      selection: SnapshotSelection {
        min_sequence_nr: 0,
        max_sequence_nr,
        min_timestamp_millis: 0,
        max_timestamp_millis: u64::MAX,
      },
    }
  }

  /// Requests graceful stop, deferring [`PersistenceCommand::StopActor`] while recovery or persistence is in flight.
  ///
  /// The actor handles no stashed command after the request. To handle them before stopping, as
  /// Pekko's typed API does (`Running.scala:882-886, 1020-1023`), request the stop once
  /// [`Self::stashed_len`] is zero. To stop at once, take the rest with [`Self::take_unhandled`].
  pub fn request_stop(&mut self) -> Option<PersistenceCommand> {
    let next = self.phase.on_event(EffectorEvent::StopRequested)?;
    self.pending_restart = None;
    self.phase = next;
    if next == EffectorPhase::Stopping {
      Some(PersistenceCommand::StopActor)
    } else {
      None
    }
  }

  /// Completes termination once the actor is in [`EffectorPhase::Stopping`].
  pub fn mark_terminated(&mut self) -> Option<PersistenceOutcome<M>> {
    let next = self.phase.on_event(EffectorEvent::Terminated)?;
    self.pending_restart = None;
    self.phase = next;
    Some(PersistenceOutcome::Stopped)
  }

  fn handle_replay_rows(
    &mut self,
    rows: Vec<JournalRecord>,
    closed: bool,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    let mut outcomes = Vec::new();
    for row in rows {
      if row.deleted {
        continue;
      }
      match self.filter.push(row) {
        | Ok(emitted) => self.emit_recovered(emitted, &mut outcomes),
        | Err(err) => {
          let (fail_outcomes, fail_cmds) = self.fail_recovery(err);
          outcomes.extend(fail_outcomes);
          return (outcomes, fail_cmds);
        },
      }
    }
    if closed {
      let flushed = self.filter.flush();
      self.emit_recovered(flushed, &mut outcomes);
      let (done_outcomes, done_cmds) = self.finish_recovery();
      outcomes.extend(done_outcomes);
      return (outcomes, done_cmds);
    }
    (outcomes, Vec::new())
  }

  fn handle_replay_failure(
    &mut self,
    prefix: Vec<JournalRecord>,
    cause: JournalError,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    let mut outcomes = Vec::new();
    for row in prefix {
      if row.deleted {
        continue;
      }
      match self.filter.push(row) {
        | Ok(emitted) => self.emit_recovered(emitted, &mut outcomes),
        | Err(filter_err) => {
          let (fail_outcomes, fail_cmds) = self.fail_recovery(filter_err);
          outcomes.extend(fail_outcomes);
          return (outcomes, fail_cmds);
        },
      }
    }
    let surviving = self.filter.flush();
    self.emit_recovered(surviving, &mut outcomes);
    let (fail_outcomes, fail_cmds) = self.fail_recovery(cause);
    outcomes.extend(fail_outcomes);
    (outcomes, fail_cmds)
  }

  fn emit_recovered(&mut self, records: Vec<JournalRecord>, outcomes: &mut Vec<PersistenceOutcome<M>>) {
    for record in records {
      self.replayed_events = self.replayed_events.saturating_add(1);
      if record.sequence_nr > self.last_sequence_nr.value() {
        self.last_sequence_nr = SequenceNr::new(record.sequence_nr);
      }
      outcomes.push(PersistenceOutcome::RecoveredEvent(record));
    }
  }

  fn finish_recovery(&mut self) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    self.recovery_stage = RecoveryStage::Done;
    self.pager = None;
    self.active_recovery_batch_id = None;
    let position = self.journal_highest.max(self.last_sequence_nr.value());
    self.last_sequence_nr = SequenceNr::new(position);
    let mut cmds = Vec::new();
    if let Some(next) = self.phase.on_event(EffectorEvent::RecoveryCompleted) {
      self.phase = next;
      if next == EffectorPhase::Stopping {
        cmds.push(PersistenceCommand::StopActor);
      } else if next == EffectorPhase::Ready && self.config.retention.snapshot_after_recovery(self.replayed_events) {
        self.snapshot_due = Some(SnapshotDue { sequence_nr: position, with_retention: false });
      }
    }
    (
      vec![PersistenceOutcome::RecoveryCompleted {
        highest_sequence_nr: self.journal_highest,
        last_sequence_nr: position,
      }],
      cmds,
    )
  }

  fn fail_recovery(&mut self, err: JournalError) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    self.recovery_stage = RecoveryStage::Done;
    self.pager = None;
    self.active_recovery_batch_id = None;
    self.phase = EffectorPhase::Stopped;
    (vec![PersistenceOutcome::RecoveryFailed(err)], vec![PersistenceCommand::StopActor])
  }

  fn handle_write_decision(
    &mut self,
    in_flight: InFlightWrite,
    decision: Result<(), JournalError>,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    match decision {
      | Ok(()) => {
        self.write_restarts = 0;
        let mut outcomes = Vec::with_capacity(in_flight.records.len());
        let mut ends_period = false;
        for record in in_flight.records {
          let seq = record.sequence_nr;
          self.last_sequence_nr = SequenceNr::new(seq);
          ends_period |= self.config.retention.snapshot_when(seq);
          outcomes.push(PersistenceOutcome::Persisted { sequence_nr: seq, record });
        }
        if ends_period && !self.retention_in_progress && !self.snapshot_due.is_some_and(|due| due.with_retention) {
          self.snapshot_due = Some(SnapshotDue { sequence_nr: self.last_sequence_nr(), with_retention: true });
          self.retention_in_progress = true;
        }
        let cmds = self.complete_persist_phase();
        (outcomes, cmds)
      },
      | Err(reason) => {
        let mut outcomes = Vec::with_capacity(in_flight.records.len());
        // Report each event of the rejected batch in sequence order and advance last_sequence_nr
        // so rejected numbers are never reused (`AsyncWriteJournal.scala:287-296`, `Eventsourced.scala:357-360, 893-900`).
        for record in in_flight.records {
          let seq = record.sequence_nr;
          self.last_sequence_nr = SequenceNr::new(seq);
          outcomes.push(PersistenceOutcome::PersistRejected { sequence_nr: seq, reason: reason.clone() });
        }
        let cmds = self.complete_persist_phase();
        (outcomes, cmds)
      },
    }
  }

  fn complete_persist_phase(&mut self) -> Vec<PersistenceCommand> {
    if let Some(next) = self.phase.on_event(EffectorEvent::PersistCompleted) {
      self.phase = next;
      if next == EffectorPhase::Stopping {
        return vec![PersistenceCommand::StopActor];
      }
    }
    Vec::new()
  }

  fn handle_uncertain_write_failure(
    &mut self,
    cause: JournalError,
  ) -> (Vec<PersistenceOutcome<M>>, Vec<PersistenceCommand>) {
    self.session_id = self.session_id.saturating_add(1);
    let stop_pending = matches!(self.phase, EffectorPhase::Persisting { stop_requested: true });
    let restart = self.config.journal_failure_policy.next_restart(self.write_restarts, stop_pending);
    let (phase, command) = match restart {
      | Some(PendingRestart { attempt, delay }) => {
        self.write_restarts = attempt;
        (EffectorPhase::Stopping, PersistenceCommand::ScheduleBackoff { attempt, delay })
      },
      | None => (EffectorPhase::Stopped, PersistenceCommand::StopActor),
    };
    self.pending_restart = restart;
    self.phase = phase;
    (vec![PersistenceOutcome::PersistFailed { cause, uncertain_commit: true }], vec![command])
  }

  fn read_highest_cmd(&mut self) -> PersistenceCommand {
    let batch_id = self.alloc_batch_id();
    self.active_recovery_batch_id = Some(batch_id);
    PersistenceCommand::ReadHighestSequenceNr {
      session_id: self.session_id,
      batch_id,
      persistence_id: self.config.persistence_id.clone(),
      from_sequence_nr: self.last_sequence_nr.value(),
    }
  }

  fn alloc_batch_id(&mut self) -> u64 {
    let id = self.next_batch_id;
    self.next_batch_id = self.next_batch_id.saturating_add(1);
    id
  }
}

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

//! Four-phase Pekko `EventSourcedBehavior` host driving recovery, command handling, persistence,
//! snapshotting, and retention directly against shared `/system` plugin actors.

use alloc::{boxed::Box, format, sync::Arc, vec::Vec};
use core::{any::Any, mem};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError, drop_one_by_one::DropOneByOne, message::Message, UserValue,
};
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_kernel::{
  adapter::typed::TypedActorContextOps,
  behavior::{Behavior, Behaviors, DeathPactError, ExtensibleBehavior, Signal},
  context::{ActorContext, EffectorScope},
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  journal::protocol::{
    DeleteMessagesFailure, DeleteMessagesSuccess, ReplayBatchResponse, ReplayResponse, WriteResponse,
  },
  permitter::RecoveryPermitGranted,
  snapshot::protocol::{
    delete_many::{DeleteSnapshotsFailure, DeleteSnapshotsSuccess},
    DeleteSnapshotFailure, DeleteSnapshotSuccess, LoadSnapshotFailed, LoadSnapshotResult, SaveSnapshotFailure,
    SaveSnapshotSuccess, SnapshotMetadata as KernelSnapshotMetadata,
  },
};
use fraktor_persistence_port::snapshot::SnapshotSelection;

use crate::{
  internal::{
    ack_replay_batch, cancel_replay, delete_events, delete_snapshots, deliver_config_signal,
    deliver_config_signal_logged, deliver_failed_write_signal, drop_input, from_snapshot_selection,
    handle_typed_stash_overflow, load_snapshot, recovery_bounds, replay_events, return_recovery_permit, save_snapshot,
    start_recovery_timer, try_return_recovery_permit, AdmitOutcome, ContinuationBehavior, EffectorCell,
    IncarnationReply, Input, PersistContinuation, RecoveryTickEvent, SignalGuard, SnapshotAfterPersist,
    StoredContinuation,
  },
  signal::{DeletionTarget, EffectorSignal, EventSourcedSignal, SnapshotMetadata},
  EffectorError, EventRejectedError, EventSourcedEffector, JournalFailureError, RecoveryTimedOutError,
};

type OnRecovered<S, E, M> =
  dyn Fn(&mut dyn ActorContext<M>, &S, EventSourcedEffector<S, E, M>) -> Result<Behavior<M>, ActorError> + Send + Sync;

/// Hosts the aggregate across Pekko's four phases (`RequestingRecoveryPermit`,
/// `ReplayingSnapshot`, `ReplayingEvents`, `Running`) directly on `/system` plugin actors.
pub(crate) struct EffectorHost<S, E, M: 'static> {
  cell: Arc<EffectorCell<S, E, M>>,
  effector: EventSourcedEffector<S, E, M>,
  on_recovered: Arc<OnRecovered<S, E, M>>,
}

impl<S, E, M> EffectorHost<S, E, M>
where
  S: Clone + Send + Sync + 'static,
  E: Send + 'static,
  M: Send + 'static,
{
  pub(crate) fn new(
    cell: Arc<EffectorCell<S, E, M>>,
    effector: EventSourcedEffector<S, E, M>,
    on_recovered: Arc<OnRecovered<S, E, M>>,
  ) -> Self {
    Self { cell, effector, on_recovered }
  }

  fn is_protocol_message(message: &Message) -> bool {
    message.is::<IncarnationReply>()
      || message.is::<RecoveryPermitGranted>()
      || message.is::<RecoveryTickEvent>()
      || message.is::<LoadSnapshotResult>()
      || message.is::<LoadSnapshotFailed>()
      || message.is::<ReplayBatchResponse>()
      || message.is::<ReplayResponse>()
      || message.is::<WriteResponse>()
      || message.is::<SaveSnapshotSuccess>()
      || message.is::<SaveSnapshotFailure>()
      || message.is::<DeleteMessagesSuccess>()
      || message.is::<DeleteMessagesFailure>()
      || message.is::<DeleteSnapshotsSuccess>()
      || message.is::<DeleteSnapshotsFailure>()
      || message.is::<DeleteSnapshotSuccess>()
      || message.is::<DeleteSnapshotFailure>()
  }

  /// Handles classic protocol messages sent by `/system/recoveryPermitter`, `/system/<journal>`,
  /// `/system/<snapshotStore>`, and the recovery timeout scheduler.
  fn handle_protocol(&self, ctx: &mut dyn ActorContext<M>, message: &Message) -> Result<Behavior<M>, ActorError> {
    if let Some(reply) = message.downcast_ref::<IncarnationReply>() {
      if reply.actor_instance_id != self.cell.setup.writer.instance_id {
        return Ok(Behaviors::same());
      }
      if let Some(result) = self.handle_snapshot_protocol(ctx, &reply.payload) {
        return result;
      }
      if let Some(result) = self.handle_delete_protocol(ctx, &reply.payload) {
        return result;
      }
      return Ok(Behaviors::same());
    }
    if message.is::<RecoveryPermitGranted>() {
      return self.on_recovery_permit_granted(ctx);
    }
    if let Some(tick) = message.downcast_ref::<RecoveryTickEvent>() {
      return self.on_recovery_tick(ctx, *tick);
    }
    if let Some(batch) = message.downcast_ref::<ReplayBatchResponse>() {
      if batch.actor_instance_id != self.cell.setup.writer.instance_id {
        return Ok(Behaviors::same());
      }
      return self.on_replay_response(ctx, &batch.response);
    }
    if message.is::<ReplayResponse>() {
      return Ok(Behaviors::same());
    }
    if let Some(response) = message.downcast_ref::<WriteResponse>() {
      return self.on_write_response(ctx, response);
    }
    // Unwrapped snapshot or delete replies carry no incarnation id; ignore them so stale
    // responses cannot cross restarts.
    Ok(Behaviors::same())
  }

  fn handle_snapshot_protocol(
    &self,
    ctx: &mut dyn ActorContext<M>,
    message: &Message,
  ) -> Option<Result<Behavior<M>, ActorError>> {
    if let Some(result) = message.downcast_ref::<LoadSnapshotResult>() {
      return Some(self.on_load_snapshot_result(ctx, result));
    }
    if let Some(failed) = message.downcast_ref::<LoadSnapshotFailed>() {
      return Some(self.on_load_snapshot_failed(ctx, failed));
    }
    if let Some(saved) = message.downcast_ref::<SaveSnapshotSuccess>() {
      return Some(self.on_save_snapshot_success(ctx, &saved.metadata));
    }
    if let Some(failed) = message.downcast_ref::<SaveSnapshotFailure>() {
      return Some(self.on_save_snapshot_failure(ctx, &failed.metadata, &failed.cause));
    }
    None
  }

  fn handle_delete_protocol(
    &self,
    ctx: &mut dyn ActorContext<M>,
    message: &Message,
  ) -> Option<Result<Behavior<M>, ActorError>> {
    if let Some(deleted) = message.downcast_ref::<DeleteMessagesSuccess>() {
      return Some(self.on_delete_messages_success(ctx, deleted.to_sequence_nr));
    }
    if let Some(failed) = message.downcast_ref::<DeleteMessagesFailure>() {
      return Some(self.on_delete_messages_failure(ctx, failed.to_sequence_nr, &failed.cause));
    }
    if let Some(deleted) = message.downcast_ref::<DeleteSnapshotsSuccess>() {
      return Some(self.on_delete_snapshots_success(ctx, deleted.criteria));
    }
    if let Some(failed) = message.downcast_ref::<DeleteSnapshotsFailure>() {
      return Some(self.on_delete_snapshots_failure(ctx, failed.criteria, &failed.cause));
    }
    if let Some(deleted) = message.downcast_ref::<DeleteSnapshotSuccess>() {
      return Some(self.on_delete_snapshot_success(ctx, &deleted.metadata));
    }
    if let Some(failed) = message.downcast_ref::<DeleteSnapshotFailure>() {
      return Some(self.on_delete_snapshot_failure(ctx, &failed.metadata, &failed.cause));
    }
    None
  }

  /// Phase 1 -> Phase 2 (`RequestingRecoveryPermit.scala:56-57,84-89`).
  fn on_recovery_permit_granted(&self, ctx: &mut dyn ActorContext<M>) -> Result<Behavior<M>, ActorError> {
    if !self.cell.enter_replaying_snapshot() {
      return_recovery_permit(&self.cell);
      return Ok(Behaviors::same());
    }
    if let Err(cause) = start_recovery_timer(ctx, &self.cell, true) {
      return self.fail_snapshot_recovery(ctx, cause);
    }
    load_snapshot(&self.cell);
    Ok(Behaviors::same())
  }

  /// Phase 2 (`ReplayingSnapshot.scala:163-197`).
  fn on_load_snapshot_result(
    &self,
    ctx: &mut dyn ActorContext<M>,
    result: &LoadSnapshotResult,
  ) -> Result<Behavior<M>, ActorError> {
    if !self.cell.is_replaying_snapshot() {
      return Ok(Behaviors::unhandled());
    }
    let seq_nr = match &result.snapshot {
      | Some(selected) => {
        let mut decoded = Err(ActorError::message("snapshot adapter did not run"));
        let caught = execution_host().catch(&mut || {
          decoded = self.cell.setup.config.snapshot_adapter.adapt_from_journal(&selected.snapshot);
        });
        match caught.map_err(ActorError::from_panic_payload).and(decoded) {
          | Ok(state) => {
            self.cell.store_recovering_state(state);
            selected.metadata.sequence_nr
          },
          | Err(cause) => return self.fail_snapshot_recovery(ctx, cause),
        }
      },
      | None => 0,
    };
    self.transition_to_replaying_events(ctx, seq_nr, result.to_sequence_nr)
  }

  /// Phase 2 (`ReplayingSnapshot.scala:199-209`).
  fn on_load_snapshot_failed(
    &self,
    ctx: &mut dyn ActorContext<M>,
    failed: &LoadSnapshotFailed,
  ) -> Result<Behavior<M>, ActorError> {
    if !self.cell.is_replaying_snapshot() {
      return Ok(Behaviors::unhandled());
    }
    if self.cell.setup.snapshot_is_optional {
      ctx.log().info(&format!(
        "Snapshot load error for persistenceId [{}]. Replaying all events since snapshot-is-optional=true",
        self.cell.setup.config.persistence.persistence_id
      ));
      let (_, to_sequence_nr, _) = recovery_bounds(self.cell.setup.config.persistence.recovery);
      return self.transition_to_replaying_events(ctx, 0, to_sequence_nr);
    }
    self.fail_snapshot_recovery(ctx, failed.cause.clone())
  }

  fn transition_to_replaying_events(
    &self,
    ctx: &mut dyn ActorContext<M>,
    seq_nr: u64,
    to_sequence_nr: u64,
  ) -> Result<Behavior<M>, ActorError> {
    self.cell.cancel_recovery_timer();
    if self.cell.enter_replaying_events(seq_nr) {
      if let Err(cause) = start_recovery_timer(ctx, &self.cell, false) {
        return self.fail_event_recovery(ctx, cause);
      }
      replay_events(&self.cell, seq_nr.saturating_add(1), to_sequence_nr);
    }
    Ok(Behaviors::same())
  }

  /// Phase 2 & 3 timeout handling (`ReplayingSnapshot.scala:135-142`, `ReplayingEvents.scala:238-251`).
  fn on_recovery_tick(
    &self,
    ctx: &mut dyn ActorContext<M>,
    tick: RecoveryTickEvent,
  ) -> Result<Behavior<M>, ActorError> {
    if tick.actor_instance_id != self.cell.setup.writer.instance_id
      || !self.cell.is_current_timer_generation(tick.generation)
    {
      return Ok(Behaviors::same());
    }
    if tick.snapshot {
      if self.cell.is_replaying_snapshot() {
        let msg =
          format!("Recovery timed out, didn't get snapshot within {:?}", self.cell.setup.recovery_event_timeout);
        return self.fail_snapshot_recovery(ctx, RecoveryTimedOutError::new(msg).into());
      }
      return Ok(Behaviors::same());
    }
    match self.cell.check_and_reset_replay_progress() {
      | Some(true) => Ok(Behaviors::same()),
      | Some(false) => {
        let msg = format!(
          "Replay timed out, didn't get event within [{:?}], highest sequence number seen [{}]",
          self.cell.setup.recovery_event_timeout,
          self.cell.seq_nr()
        );
        self.fail_event_recovery(ctx, RecoveryTimedOutError::new(msg).into())
      },
      | None => Ok(Behaviors::same()),
    }
  }

  /// Phase 3 (`ReplayingEvents.scala:131-223`).
  fn on_replay_response(
    &self,
    ctx: &mut dyn ActorContext<M>,
    response: &ReplayResponse,
  ) -> Result<Behavior<M>, ActorError> {
    if !self.cell.is_replaying_events() {
      return Ok(Behaviors::same());
    }
    match response {
      | ReplayResponse::ReplayedMessage(repr) => self.apply_replayed_message(ctx, repr),
      | ReplayResponse::ReplayBatchReady { replay_id } => {
        self.cell.mark_event_seen();
        ack_replay_batch(&self.cell, *replay_id);
        Ok(Behaviors::same())
      },
      | ReplayResponse::RecoverySuccess { highest_sequence_nr } => {
        self.on_recovery_completed(ctx, *highest_sequence_nr)
      },
      | ReplayResponse::ReplayMessagesFailure { cause } => self.fail_event_recovery(ctx, cause.clone()),
    }
  }

  /// Applies the events that the event adapter makes of a stored one (`ReplayingEvents.scala:138-199`).
  ///
  /// Pekko forgets an event after the event handler. So each event goes by itself, and a panic of its
  /// drop neither fails the recovery nor takes the place of the failure of the handler.
  fn apply_replayed_message(
    &self,
    ctx: &mut dyn ActorContext<M>,
    repr: &PersistentRepr,
  ) -> Result<Behavior<M>, ActorError> {
    let mut decoded = Err(ActorError::message("event adapter did not run"));
    let caught = execution_host().catch(&mut || {
      decoded = self.cell.setup.config.adapter.adapt_from_journal(&repr.payload, &repr.manifest);
    });
    let adapted = caught.map_err(ActorError::from_panic_payload).and(decoded);
    self.cell.mark_replayed_message(repr.sequence_nr, adapted.as_ref().ok().map(Vec::len));
    let events = match adapted {
      | Ok(events) => events,
      | Err(cause) => return self.fail_event_recovery(ctx, cause),
    };
    for event in DropOneByOne(events) {
      // The state has the event now, and the end of it fails no recovery.
      let event = UserValue::new(event);
      self.cell.record_replayed_event();
      if let Err(cause) = self.fold_replayed_event(&event, repr.sequence_nr) {
        return self.fail_event_recovery(ctx, cause);
      }
    }
    Ok(Behaviors::same())
  }

  fn fold_replayed_event(&self, event: &E, sequence_nr: u64) -> Result<(), ActorError> {
    let mut state = self.cell.take_for_replay();
    let config = &self.cell.setup.config;
    let caught = execution_host().catch(&mut || {
      state = state.take().map(|current| (config.apply_event)(current, event, sequence_nr));
    });
    if let Err(payload) = caught {
      // Unwinding consumed the previous state. Rebuild a signal state without letting a
      // second panic replace the replay failure or interrupt permit return (#3166).
      let restored = execution_host().catch(&mut || {
        state = Some((config.initial_state)());
      });
      if let (Ok(()), Some(initial)) = (restored, state) {
        self.cell.store_recovering_state(initial);
      }
      return Err(ActorError::from_panic_payload(payload));
    }
    self.cell.store_recovering_state(state.ok_or(EffectorError::NotReady)?);
    Ok(())
  }

  /// Phase 3 -> Phase 4 (`ReplayingEvents.scala:292-335`).
  fn on_recovery_completed(
    &self,
    ctx: &mut dyn ActorContext<M>,
    highest_journal_seq_nr: u64,
  ) -> Result<Behavior<M>, ActorError> {
    let Some((_, events_replayed)) = self.cell.finish_replaying_events(highest_journal_seq_nr) else {
      return Ok(Behaviors::same());
    };
    self.cell.cancel_recovery_timer();
    try_return_recovery_permit(&self.cell);

    let signal = EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted);
    if let Err(cause) = deliver_config_signal(ctx, &self.cell, &signal, false) {
      return self.fail_recovery_after_signal(ctx, cause);
    }

    if self.cell.received_poison_pill() && self.cell.is_idle_for_stop() {
      return Ok(Behaviors::stopped());
    }

    let first = {
      let state = self.cell.state().ok_or(EffectorError::NotReady)?;
      let made = EffectorScope::with_current(ctx, &Behaviors::same(), |ctx| {
        (self.on_recovered)(ctx, &state, self.effector.clone())
      });
      EffectorScope::with_current(ctx, &Behaviors::same(), |ctx| {
        let initial = made?.validate_as_initial();
        initial.start(ctx).map(Behavior::validate_as_initial)
      })?
    };

    // Snapshot after recovery when at least one retention period was replayed (#2495, ReplayingEvents.scala:324-329).
    if self.cell.setup.config.persistence.retention.snapshot_after_recovery(events_replayed) {
      self.cell.set_current(first);
      self.cell.enter_storing_snapshot(
        SnapshotAfterPersist::SnapshotWithoutRetention,
        DropOneByOne::default(),
        DropOneByOne::default(),
      );
      // No `HandlingCommands` has set the number yet, so the signals before the first command read the
      // initial one (`Running.scala:256`, `ReplayingEvents.scala:324-327`).
      self.cell.set_current_seq_nr(0);
      if let Err(cause) = save_snapshot(&self.cell) {
        return self.fail(ctx, cause, true);
      }
      return Ok(Behaviors::same());
    }

    self.cell.enter_handling_commands();
    self.advance(ctx, first)
  }

  /// Phase 4b (`Running.scala:797-878`).
  fn on_write_response(
    &self,
    ctx: &mut dyn ActorContext<M>,
    response: &WriteResponse,
  ) -> Result<Behavior<M>, ActorError> {
    match response {
      | WriteResponse::WriteMessageSuccess { persistent, actor_instance_id } => {
        self.on_write_message_success(ctx, persistent.sequence_nr, *actor_instance_id)
      },
      | WriteResponse::WriteMessageRejected { message, cause, actor_instance_id } => {
        self.on_write_message_rejected(ctx, message.sequence_nr, cause, *actor_instance_id)
      },
      | WriteResponse::WriteMessageFailure { message, cause, actor_instance_id } => {
        self.on_write_message_failure(ctx, message.sequence_nr, cause, *actor_instance_id)
      },
      | WriteResponse::WriteMessagesSuccessful
      | WriteResponse::WriteMessagesFailed { .. }
      | WriteResponse::LoopMessageSuccess { .. } => Ok(Behaviors::same()),
    }
  }

  fn on_write_message_success(
    &self,
    ctx: &mut dyn ActorContext<M>,
    sequence_nr: u64,
    actor_instance_id: i32,
  ) -> Result<Behavior<M>, ActorError> {
    if actor_instance_id != self.cell.setup.writer.instance_id {
      return Ok(Behaviors::same());
    }
    let Some((should_snapshot, events, continuation)) = self.cell.on_write_message_success(sequence_nr) else {
      return Ok(Behaviors::same());
    };
    self.cell.publish_updated_state();
    let skip_retention =
      should_snapshot == SnapshotAfterPersist::SnapshotWithRetention && self.cell.is_retention_in_progress();
    if should_snapshot == SnapshotAfterPersist::NoSnapshot || skip_retention {
      return self.finish_persist(ctx, events, continuation);
    }
    self.cell.enter_storing_snapshot(should_snapshot, events, continuation);
    if let Err(cause) = save_snapshot(&self.cell) {
      return self.fail(ctx, cause, true);
    }
    Ok(Behaviors::same())
  }

  fn on_write_message_rejected(
    &self,
    ctx: &mut dyn ActorContext<M>,
    sequence_nr: u64,
    cause: &ActorError,
    actor_instance_id: i32,
  ) -> Result<Behavior<M>, ActorError> {
    if actor_instance_id != self.cell.setup.writer.instance_id || !self.cell.is_persisting_events() {
      return Ok(Behaviors::same());
    }
    let signal = EffectorSignal::Persistence(EventSourcedSignal::JournalPersistRejected(cause.clone()));
    if let Err(handler_err) = deliver_failed_write_signal(ctx, &self.cell, &signal) {
      return self.fail_write(ctx, handler_err);
    }
    let err =
      EventRejectedError::new(self.cell.setup.config.persistence.persistence_id.clone(), sequence_nr, cause.clone());
    self.fail_write(ctx, ActorError::from(err).with_cause(cause.clone()))
  }

  fn on_write_message_failure(
    &self,
    ctx: &mut dyn ActorContext<M>,
    sequence_nr: u64,
    cause: &ActorError,
    actor_instance_id: i32,
  ) -> Result<Behavior<M>, ActorError> {
    if actor_instance_id != self.cell.setup.writer.instance_id || !self.cell.is_persisting_events() {
      return Ok(Behaviors::same());
    }
    let signal = EffectorSignal::Persistence(EventSourcedSignal::JournalPersistFailed(cause.clone()));
    if let Err(handler_err) = deliver_failed_write_signal(ctx, &self.cell, &signal) {
      return self.fail_write(ctx, handler_err);
    }
    let err =
      JournalFailureError::persist(&self.cell.setup.config.persistence.persistence_id, sequence_nr, cause.clone());
    self.fail_write(ctx, ActorError::from(err).with_cause(cause.clone()))
  }

  // The supervisor sees the error that escaped the signal handler, which can replace the journal error.
  fn fail_write(&self, ctx: &mut dyn ActorContext<M>, error: ActorError) -> Result<Behavior<M>, ActorError> {
    let restart = self.cell.setup.config.on_persist_failure.is_some() && error.is::<JournalFailureError>();
    self.fail(ctx, error, !restart)
  }

  /// Phase 4c (`Running.scala:912-981`).
  fn on_save_snapshot_success(
    &self,
    ctx: &mut dyn ActorContext<M>,
    metadata: &KernelSnapshotMetadata,
  ) -> Result<Behavior<M>, ActorError> {
    let Some(reason) = self.cell.storing_snapshot(&metadata.persistence_id, metadata.sequence_nr) else {
      return Ok(Behaviors::same());
    };
    if reason == SnapshotAfterPersist::SnapshotWithRetention {
      self.drive_retention_after_snapshot_save(metadata.sequence_nr);
    }
    let typed_meta =
      SnapshotMetadata::new(metadata.persistence_id.clone(), metadata.sequence_nr, metadata.timestamp_millis);
    let signal = EffectorSignal::Persistence(EventSourcedSignal::SnapshotCompleted(typed_meta));
    self.finish_snapshot_store(ctx, &signal)
  }

  /// Phase 4c (`Running.scala:945-981`).
  fn on_save_snapshot_failure(
    &self,
    ctx: &mut dyn ActorContext<M>,
    metadata: &KernelSnapshotMetadata,
    cause: &ActorError,
  ) -> Result<Behavior<M>, ActorError> {
    let Some(reason) = self.cell.storing_snapshot(&metadata.persistence_id, metadata.sequence_nr) else {
      return Ok(Behaviors::same());
    };
    if reason == SnapshotAfterPersist::SnapshotWithRetention {
      self.cell.set_retention_in_progress(false);
    }
    let typed_meta =
      SnapshotMetadata::new(metadata.persistence_id.clone(), metadata.sequence_nr, metadata.timestamp_millis);
    ctx.log().warn(&format!("Failed to save snapshot given metadata [{typed_meta:?}] due to: {cause}"));
    let signal =
      EffectorSignal::Persistence(EventSourcedSignal::SnapshotFailed { metadata: typed_meta, cause: cause.clone() });
    self.finish_snapshot_store(ctx, &signal)
  }

  /// Delivers the snapshot lifecycle signal, then runs the post-persist continuation and drains the
  /// internal stash. If the handler fails, neither happens and a resumed aggregate stays in
  /// `StoringSnapshot` (`Running.scala:958-980`).
  fn finish_snapshot_store(
    &self,
    ctx: &mut dyn ActorContext<M>,
    signal: &EffectorSignal,
  ) -> Result<Behavior<M>, ActorError> {
    deliver_config_signal(ctx, &self.cell, signal, false)?;
    let Some((events, continuation)) = self.cell.finish_storing_snapshot() else {
      return Ok(Behaviors::same());
    };
    self.finish_persist(ctx, events, continuation)
  }

  fn drive_retention_after_snapshot_save(&self, snapshot_seq_nr: u64) {
    let retention = self.cell.setup.config.persistence.retention;
    let only_one = self.cell.setup.only_one_snapshot;
    if let Some(delete_to) = retention.events_to_delete(snapshot_seq_nr, only_one) {
      if delete_to > 0 {
        delete_events(&self.cell, delete_to);
      } else {
        self.cell.set_retention_in_progress(false);
      }
    } else if let Some(delete_snaps_to) = retention.snapshots_to_delete_after_save(snapshot_seq_nr, only_one) {
      delete_snapshots(&self.cell, delete_snaps_to);
    } else {
      self.cell.set_retention_in_progress(false);
    }
  }

  fn on_delete_messages_success(
    &self,
    ctx: &mut dyn ActorContext<M>,
    to_sequence_nr: u64,
  ) -> Result<Behavior<M>, ActorError> {
    if self.cell.is_retention_in_progress() {
      let retention = self.cell.setup.config.persistence.retention;
      if let Some(delete_snaps_to) =
        retention.snapshots_to_delete_after_events(to_sequence_nr, self.cell.setup.only_one_snapshot)
      {
        delete_snapshots(&self.cell, delete_snaps_to);
      } else {
        self.cell.set_retention_in_progress(false);
      }
    }
    let signal = EffectorSignal::Persistence(EventSourcedSignal::DeleteEventsCompleted { to_sequence_nr });
    deliver_config_signal(ctx, &self.cell, &signal, false)?;
    Ok(Behaviors::same())
  }

  fn on_delete_messages_failure(
    &self,
    ctx: &mut dyn ActorContext<M>,
    to_sequence_nr: u64,
    cause: &ActorError,
  ) -> Result<Behavior<M>, ActorError> {
    self.cell.set_retention_in_progress(false);
    let signal =
      EffectorSignal::Persistence(EventSourcedSignal::DeleteEventsFailed { to_sequence_nr, cause: cause.clone() });
    deliver_config_signal(ctx, &self.cell, &signal, false)?;
    Ok(Behaviors::same())
  }

  fn on_delete_snapshots_success(
    &self,
    ctx: &mut dyn ActorContext<M>,
    criteria: SnapshotSelection,
  ) -> Result<Behavior<M>, ActorError> {
    self.cell.set_retention_in_progress(false);
    let target = DeletionTarget::Criteria(from_snapshot_selection(criteria));
    let signal = EffectorSignal::Persistence(EventSourcedSignal::DeleteSnapshotsCompleted(target));
    deliver_config_signal(ctx, &self.cell, &signal, false)?;
    Ok(Behaviors::same())
  }

  fn on_delete_snapshots_failure(
    &self,
    ctx: &mut dyn ActorContext<M>,
    criteria: SnapshotSelection,
    cause: &ActorError,
  ) -> Result<Behavior<M>, ActorError> {
    self.cell.set_retention_in_progress(false);
    let target = DeletionTarget::Criteria(from_snapshot_selection(criteria));
    let signal =
      EffectorSignal::Persistence(EventSourcedSignal::DeleteSnapshotsFailed { target, cause: cause.clone() });
    deliver_config_signal(ctx, &self.cell, &signal, false)?;
    Ok(Behaviors::same())
  }

  fn on_delete_snapshot_success(
    &self,
    ctx: &mut dyn ActorContext<M>,
    metadata: &KernelSnapshotMetadata,
  ) -> Result<Behavior<M>, ActorError> {
    let target = DeletionTarget::Individual(SnapshotMetadata::new(
      metadata.persistence_id.clone(),
      metadata.sequence_nr,
      metadata.timestamp_millis,
    ));
    let signal = EffectorSignal::Persistence(EventSourcedSignal::DeleteSnapshotsCompleted(target));
    deliver_config_signal(ctx, &self.cell, &signal, false)?;
    Ok(Behaviors::same())
  }

  fn on_delete_snapshot_failure(
    &self,
    ctx: &mut dyn ActorContext<M>,
    metadata: &KernelSnapshotMetadata,
    cause: &ActorError,
  ) -> Result<Behavior<M>, ActorError> {
    let target = DeletionTarget::Individual(SnapshotMetadata::new(
      metadata.persistence_id.clone(),
      metadata.sequence_nr,
      metadata.timestamp_millis,
    ));
    let signal =
      EffectorSignal::Persistence(EventSourcedSignal::DeleteSnapshotsFailed { target, cause: cause.clone() });
    deliver_config_signal(ctx, &self.cell, &signal, false)?;
    Ok(Behaviors::same())
  }

  fn finish_persist(
    &self,
    ctx: &mut dyn ActorContext<M>,
    events: DropOneByOne<Vec<E>>,
    mut continuation: DropOneByOne<Option<PersistContinuation<E, M>>>,
  ) -> Result<Behavior<M>, ActorError> {
    let Some(current) = self.cell.current() else {
      return Ok(Behaviors::same());
    };
    let next = match continuation.take() {
      | Some(continuation) => {
        let continuation: StoredContinuation<M> = Box::new(move |ctx| continuation(ctx, events.into_inner()));
        EffectorScope::with_current(ctx, &current, |ctx| {
          ContinuationBehavior::run(ctx, &current, DropOneByOne(Some(continuation)))?.start(ctx)
        })?
      },
      | None => current,
    };
    self.advance(ctx, next)
  }

  fn fail_snapshot_recovery(
    &self,
    ctx: &mut dyn ActorContext<M>,
    cause: ActorError,
  ) -> Result<Behavior<M>, ActorError> {
    let signal = EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause.clone()));
    deliver_config_signal_logged(ctx, &self.cell, &signal);
    self.cell.cancel_recovery_timer();
    try_return_recovery_permit(&self.cell);
    let err = JournalFailureError::snapshot_recovery(&self.cell.setup.config.persistence.persistence_id, cause.clone());
    let clear_stash = self.cell.setup.config.on_persist_failure.is_none();
    self.fail(ctx, ActorError::from(err).with_cause(cause), clear_stash)
  }

  fn fail_event_recovery(&self, ctx: &mut dyn ActorContext<M>, cause: ActorError) -> Result<Behavior<M>, ActorError> {
    cancel_replay(&self.cell);
    let signal = EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause.clone()));
    deliver_config_signal_logged(ctx, &self.cell, &signal);
    self.cell.cancel_recovery_timer();
    try_return_recovery_permit(&self.cell);
    let err = JournalFailureError::recovery(
      &self.cell.setup.config.persistence.persistence_id,
      self.cell.seq_nr(),
      cause.clone(),
    );
    let clear_stash = self.cell.setup.config.on_persist_failure.is_none();
    self.fail(ctx, ActorError::from(err).with_cause(cause), clear_stash)
  }

  /// Used when `RecoveryCompleted` signal handler throws (`ReplayingEvents.scala:217-222,303`).
  fn fail_recovery_after_signal(
    &self,
    ctx: &mut dyn ActorContext<M>,
    cause: ActorError,
  ) -> Result<Behavior<M>, ActorError> {
    let signal = EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause.clone()));
    deliver_config_signal_logged(ctx, &self.cell, &signal);
    let err = JournalFailureError::recovery(
      &self.cell.setup.config.persistence.persistence_id,
      self.cell.seq_nr(),
      cause.clone(),
    );
    let clear_stash = self.cell.setup.config.on_persist_failure.is_none();
    self.fail(ctx, ActorError::from(err).with_cause(cause), clear_stash)
  }

  fn admit(&self, ctx: &mut dyn ActorContext<M>, input: Input<M>) -> Result<Behavior<M>, ActorError> {
    match self.cell.admit(input) {
      | AdmitOutcome::Handle(input, current) => self.run(ctx, |ctx| {
        let next = Self::interpret(ctx, &current, input)?;
        self.advance(ctx, next)
      }),
      | AdmitOutcome::Stashed => Ok(Behaviors::same()),
      | AdmitOutcome::Overflow(input) => {
        // Admission can fail during a healthy recovery. Keep it outside run's recovery failure
        // handling so a resuming supervisor retains the phase, permit and queued commands.
        handle_typed_stash_overflow(ctx, &self.cell.setup.config.persistence, input)?;
        Ok(Behaviors::same())
      },
      | AdmitOutcome::Unhandled(input) => {
        match input {
          | Input::Command(command) => ctx.on_unhandled(command),
          | Input::Erased(_) => ctx.on_unhandled_empty(),
          | Input::Stop(_) => {},
        }
        Ok(Behaviors::same())
      },
      | AdmitOutcome::Discard(input) => {
        Self::discard(ctx, input);
        Ok(Behaviors::same())
      },
    }
  }

  fn interpret(
    ctx: &mut dyn ActorContext<M>,
    current: &Behavior<M>,
    input: Input<M>,
  ) -> Result<Behavior<M>, ActorError> {
    EffectorScope::with_current(ctx, current, |ctx| Self::interpret_inside(ctx, current, input)?.start(ctx))
  }

  fn interpret_inside(
    ctx: &mut dyn ActorContext<M>,
    current: &Behavior<M>,
    input: Input<M>,
  ) -> Result<Behavior<M>, ActorError> {
    let next = match input {
      | Input::Command(command) => return ctx.try_delegate(current.clone(), command),
      | Input::Erased(message) => current.interpret_any_message(ctx, message)?,
      | Input::Stop(stopped) => return Ok(stopped),
    };
    next.canonicalize(current, ctx)
  }

  fn run(
    &self,
    ctx: &mut dyn ActorContext<M>,
    body: impl FnOnce(&mut dyn ActorContext<M>) -> Result<Behavior<M>, ActorError>,
  ) -> Result<Behavior<M>, ActorError> {
    let outer = ctx.effector_scope().map(|scope| mem::replace(scope, EffectorScope::running_allowing_restart()));
    let outcome = Self::catch(ctx, body);
    let scope = ctx.effector_scope().zip(outer).map(|(scope, outer)| mem::replace(scope, outer));
    let mut scope = scope.unwrap_or_default();
    self.cell.add_unstashes(scope.take_unstashes());
    match outcome {
      | Err(error) if !self.cell.is_running() && !self.cell.has_failed() => {
        let clear_stash = self.cell.setup.config.on_persist_failure.is_none();
        self.fail(ctx, error, clear_stash)
      },
      | outcome => outcome,
    }
  }

  fn catch(
    ctx: &mut dyn ActorContext<M>,
    body: impl FnOnce(&mut dyn ActorContext<M>) -> Result<Behavior<M>, ActorError>,
  ) -> Result<Behavior<M>, ActorError> {
    let mut body = Some(body);
    let mut outcome = Ok(Behaviors::same());
    let caught = execution_host().catch(&mut || {
      if let Some(body) = body.take() {
        outcome = body(ctx);
      }
    });
    caught.map_err(ActorError::from_panic_payload).and(outcome)
  }

  fn advance(&self, ctx: &mut dyn ActorContext<M>, mut next: Behavior<M>) -> Result<Behavior<M>, ActorError> {
    loop {
      let requests = ctx.effector_scope().map(EffectorScope::take_unstashes);
      self.cell.add_unstashes(requests.unwrap_or_default());
      if !next.is_alive() {
        break;
      }
      let current = next;
      self.cell.set_current(current.clone());
      self.cell.settle_seq_nr();
      next = if let Some(unstash) = self.cell.next_unstash() {
        EffectorScope::with_current(ctx, &current, |ctx| {
          unstash.handle_next(ctx, &current)?.canonicalize(&current, ctx)?.start(ctx)
        })?
      } else {
        match self.cell.next_ready() {
          | Some(input) => Self::interpret(ctx, &current, input)?,
          | None => {
            if self.cell.received_poison_pill() && self.cell.is_idle_for_stop() && !self.cell.has_unfinished() {
              return Ok(Behaviors::stopped());
            }
            return Ok(Behaviors::same());
          },
        }
      };
    }
    if next.failed_cause().is_none() {
      self.report_oldest_waiting(ctx);
    }
    Ok(next)
  }

  fn react(
    &self,
    ctx: &mut dyn ActorContext<M>,
    current: Behavior<M>,
    signal: Signal,
  ) -> Result<Behavior<M>, ActorError> {
    let interpreted = EffectorScope::with_current(ctx, &current, |ctx| SignalGuard::interpret(&current, ctx, &signal));
    let (raw_next, changed) = match interpreted {
      | Ok(pair) => pair,
      | Err(err) => return self.handle_react_error(ctx, current, signal, err),
    };
    if changed {
      return Err(EffectorError::ChangedBySignal.into());
    }
    if raw_next.is_unhandled() && self.cell.setup.config.signal_handler.is_some() {
      let handled = deliver_config_signal(ctx, &self.cell, &EffectorSignal::Actor(signal), false)?;
      return Ok(if handled { current } else { Behaviors::unhandled() });
    }
    let next = EffectorScope::with_current(ctx, &current, |ctx| raw_next.canonicalize(&current, ctx)?.start(ctx))?;
    if next.is_alive() || next.failed_cause().is_some() || !self.cell.has_unfinished() {
      return Ok(next);
    }
    self.cell.stop_after_waiting(Input::Stop(next));
    Ok(current)
  }

  fn handle_react_error(
    &self,
    ctx: &mut dyn ActorContext<M>,
    current: Behavior<M>,
    signal: Signal,
    err: ActorError,
  ) -> Result<Behavior<M>, ActorError> {
    let is_death_pact = err.downcast_ref::<DeathPactError>().is_some();
    if is_death_pact
      && self.cell.setup.config.signal_handler.is_some()
      && deliver_config_signal(ctx, &self.cell, &EffectorSignal::Actor(signal), false)?
    {
      return Ok(current);
    }
    Err(err)
  }

  fn fail(
    &self,
    _ctx: &mut dyn ActorContext<M>,
    error: ActorError,
    clear_stash: bool,
  ) -> Result<Behavior<M>, ActorError> {
    self.cell.fail(clear_stash);
    Err(error)
  }

  fn report_oldest_waiting(&self, ctx: &mut dyn ActorContext<M>) {
    let waiting = self.cell.take_waiting();
    let unstash = self.cell.take_unstashes().into_iter().find_map(|mut due| due.begin_turn().then_some(due));
    if let Some(unstash) = unstash {
      unstash.discard_next(ctx);
    } else if let Some(oldest) = waiting.into_iter().find(Input::is_command) {
      Self::discard(ctx, oldest);
    }
  }

  fn discard(ctx: &mut dyn ActorContext<M>, input: Input<M>) {
    match input {
      | Input::Command(command) => ctx.send_to_dead_letters(command),
      | input => drop_input(ctx, input, "The aggregate stopped"),
    }
  }

  /// Handles signals across all four phases (`RequestingRecoveryPermit.scala:69-75`,
  /// `ReplayingSnapshot.scala:88-102`, `ReplayingEvents.scala:122-129`, `Running.scala:287-294,882-890,985-994`).
  fn on_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    if matches!(signal, Signal::PreRestart | Signal::PostStop) {
      return self.end(ctx, signal);
    }
    if matches!(signal, Signal::PoisonPill) {
      return Ok(self.on_poison_pill());
    }
    if self.cell.is_recovering() {
      return self.deliver_signal_only(ctx, signal);
    }
    match self.cell.current() {
      | Some(current) => self.on_running_signal(ctx, current, signal),
      | None => self.deliver_signal_only(ctx, signal),
    }
  }

  fn on_poison_pill(&self) -> Behavior<M> {
    if self.cell.has_failed() {
      return Behaviors::stopped();
    }
    if self.cell.is_recovering() || self.cell.has_unfinished() {
      self.cell.mark_poison_pill();
      self.cell.settle_seq_nr();
      return Behaviors::same();
    }
    Behaviors::stopped()
  }

  fn deliver_signal_only(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    let handled = deliver_config_signal(ctx, &self.cell, &EffectorSignal::Actor(signal.clone()), true)?;
    Ok(if handled { Behaviors::same() } else { Behaviors::unhandled() })
  }

  fn on_running_signal(
    &self,
    ctx: &mut dyn ActorContext<M>,
    current: Behavior<M>,
    signal: &Signal,
  ) -> Result<Behavior<M>, ActorError> {
    if let Signal::Supervisor(owned) = signal {
      let next = EffectorScope::with_current(ctx, &current, |ctx| {
        current.interpret_supervisor_signal(ctx, *owned)?.canonicalize(&current, ctx)?.start(ctx)
      })?;
      return self.advance(ctx, next);
    }
    let next = self.react(ctx, current, signal.clone())?;
    let requests = ctx.effector_scope().map(EffectorScope::take_unstashes).unwrap_or_default();
    if next.is_unhandled() {
      return Ok(Behaviors::unhandled());
    }
    if next.is_alive() && requests.is_empty() {
      self.cell.set_current(next);
      return Ok(Behaviors::same());
    }
    self.cell.add_unstashes(requests);
    self.advance(ctx, next)
  }

  /// Cleans up recovery timers, permits, active replays, and delivers `PreRestart`/`PostStop`.
  /// Clears `SharedStash` on `PostStop` only (`EventSourcedBehaviorImpl.scala:237-242`).
  fn end(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    let was_replaying = self.cell.is_replaying_events();
    let catch_and_log = self.cell.catches_teardown_failure();
    self.cell.cancel_recovery_timer();
    if was_replaying {
      cancel_replay(&self.cell);
    }
    ctx.to_classic(|classic| classic.stop(&self.cell.setup.reply_forwarder));
    try_return_recovery_permit(&self.cell);
    let clear_stash = matches!(signal, Signal::PostStop);
    self.cell.fail(clear_stash);

    let mut result: Result<Behavior<M>, ActorError> = Ok(Behaviors::same());
    if let Some(current) = self.cell.current() {
      result = EffectorScope::with_current(ctx, &current, |ctx| current.interpret_signal(ctx, signal))
        .map(|_| Behaviors::same());
    }
    let config_result = deliver_config_signal(ctx, &self.cell, &EffectorSignal::Actor(signal.clone()), catch_and_log);
    result.and(config_result.map(|_| Behaviors::same()))
  }
}

impl<S, E, M> ExtensibleBehavior<M> for EffectorHost<S, E, M>
where
  S: Clone + Send + Sync + 'static,
  E: Send + 'static,
  M: Send + 'static,
{
  fn receive(&self, ctx: &mut dyn ActorContext<M>, message: M) -> Result<Behavior<M>, ActorError> {
    self.admit(ctx, Input::Command(message))
  }

  fn receive_any(
    &self,
    ctx: &mut dyn ActorContext<M>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<M>, ActorError> {
    if let Some(classic) = EffectorScope::as_classic_message(&*message) {
      let classic = classic.clone();
      if Self::is_protocol_message(&classic) {
        return self.run(ctx, |ctx| self.handle_protocol(ctx, &classic));
      }
      return match EffectorScope::into_type_mismatch_error(message) {
        | Ok(error) => Err(error),
        | Err(_) => Ok(Behaviors::unhandled()),
      };
    }
    let input = match message.downcast::<M>() {
      | Ok(command) => Input::Command(*command),
      | Err(message) => Input::Erased(message),
    };
    self.admit(ctx, input)
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    self.run(ctx, |ctx| self.on_signal(ctx, signal))
  }
}

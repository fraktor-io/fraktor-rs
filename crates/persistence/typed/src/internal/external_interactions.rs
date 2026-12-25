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

//! Protocol messages sent to `/system/recoveryPermitter`, `/system/<journal>`,
//! `/system/<snapshotStore>`, and the recovery timeout scheduler (`ExternalInteractions.scala`).

use alloc::{string::ToString, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{scheduler::Cancellable, supervision::ActorError},
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_actor_port::execution_host;
use fraktor_actor_typed::{adapter::typed::TypedActorContextOps, context::ActorContext};
use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  journal::protocol::{DeleteMessagesTo, ReplayControl, ReplayMessages},
  permitter::{RequestRecoveryPermit, ReturnRecoveryPermit},
  snapshot::protocol::{delete_many::DeleteSnapshots, LoadSnapshot, SaveSnapshot, SnapshotMetadata},
};
use fraktor_persistence_port::snapshot::SnapshotSelection;

use crate::{
  internal::{EffectorCell, RecoveryTickEvent, SnapshotAfterPersist},
  EffectorError,
};

/// Converts domain [`SnapshotSelectionCriteria`] to port [`SnapshotSelection`].
pub(crate) const fn to_snapshot_selection(criteria: SnapshotSelectionCriteria) -> SnapshotSelection {
  SnapshotSelection {
    max_sequence_nr: criteria.max_sequence_nr(),
    max_timestamp_millis: criteria.max_timestamp(),
    min_sequence_nr: criteria.min_sequence_nr(),
    min_timestamp_millis: criteria.min_timestamp(),
  }
}

/// Converts port [`SnapshotSelection`] back to domain [`SnapshotSelectionCriteria`].
pub(crate) const fn from_snapshot_selection(selection: SnapshotSelection) -> SnapshotSelectionCriteria {
  SnapshotSelectionCriteria::new(
    selection.max_sequence_nr,
    selection.max_timestamp_millis,
    selection.min_sequence_nr,
    selection.min_timestamp_millis,
  )
}

/// Extracts `(from_snapshot, to_sequence_nr, replay_max)` from [`Recovery`].
pub(crate) const fn recovery_bounds(recovery: Recovery) -> (SnapshotSelection, u64, u64) {
  (to_snapshot_selection(recovery.from_snapshot()), recovery.to_sequence_nr(), recovery.replay_max())
}

/// Requests a recovery permit from `/system/recoveryPermitter` (`ExternalInteractions.scala:142-144`).
pub(crate) fn request_recovery_permit<S, E, M: 'static>(cell: &EffectorCell<S, E, M>) {
  cell.setup.recovery_permitter.tell(RequestRecoveryPermit, cell.setup.self_classic.clone());
}

/// Returns a recovery permit to `/system/recoveryPermitter` (`ExternalInteractions.scala:157-163`).
pub(crate) fn return_recovery_permit<S, E, M: 'static>(cell: &EffectorCell<S, E, M>) {
  cell.setup.recovery_permitter.tell(ReturnRecoveryPermit, cell.setup.self_classic.clone());
}

/// Returns the held recovery permit to `/system/recoveryPermitter`, if currently held
/// (`ExternalInteractions.scala:157-163`).
pub(crate) fn try_return_recovery_permit<S, E, M: 'static>(cell: &EffectorCell<S, E, M>) {
  if cell.take_holding_permit() {
    return_recovery_permit(cell);
  }
}

/// Sends `LoadSnapshot` to `/system/<snapshotStore>` (`ExternalInteractions.scala:198-200`).
pub(crate) fn load_snapshot<S, E, M: 'static>(cell: &EffectorCell<S, E, M>) {
  let (criteria, to_sequence_nr, _) = recovery_bounds(cell.setup.config.persistence.recovery);
  let request =
    LoadSnapshot { persistence_id: cell.setup.config.persistence.persistence_id.clone(), criteria, to_sequence_nr };
  cell.setup.snapshot_store.tell(request, cell.setup.reply_forwarder.clone());
}

/// Sends `ReplayControl::WithBatching` followed by `ReplayMessages` to `/system/<journal>`
/// (`ExternalInteractions.scala:133-140`).
pub(crate) fn replay_events<S, E, M: 'static>(
  cell: &EffectorCell<S, E, M>,
  from_sequence_nr: u64,
  to_sequence_nr: u64,
) {
  let (_, _, replay_max) = recovery_bounds(cell.setup.config.persistence.recovery);
  let self_classic = cell.setup.self_classic.clone();
  cell
    .setup
    .journal
    .tell(ReplayControl::WithBatching { actor_instance_id: cell.setup.writer.instance_id }, self_classic.clone());
  let request = ReplayMessages {
    from_sequence_nr,
    to_sequence_nr,
    max: replay_max,
    persistence_id: cell.setup.config.persistence.persistence_id.clone(),
    persistent_actor: self_classic.clone(),
  };
  cell.setup.journal.tell(request, self_classic);
}

/// Sends `ReplayControl::Cancel` to `/system/<journal>` (`ReplayingEvents.scala:269`).
pub(crate) fn cancel_replay<S, E, M: 'static>(cell: &EffectorCell<S, E, M>) {
  cell.setup.journal.tell(ReplayControl::Cancel, cell.setup.self_classic.clone());
}

/// Sends `ReplayControl::BatchAck` to `/system/<journal>` (`ReplayingEvents.scala:202`).
pub(crate) fn ack_replay_batch<S, E, M: 'static>(cell: &EffectorCell<S, E, M>, replay_id: u64) {
  cell.setup.journal.tell(ReplayControl::BatchAck { replay_id }, cell.setup.self_classic.clone());
}

/// Sends `SaveSnapshot` for the current state to `/system/<snapshotStore>`
/// (`ExternalInteractions.scala:202-218`).
pub(crate) fn save_snapshot<S: 'static, E, M: 'static>(cell: &EffectorCell<S, E, M>) -> Result<(), ActorError> {
  if !cell.setup.config.has_snapshot_adapter {
    return Err(EffectorError::SnapshotConversion("no snapshot adapter configured".to_string()).into());
  }
  let state_guard = cell.borrow_state();
  let state = state_guard.as_ref().ok_or(EffectorError::NotReady)?;
  let mut snapshot = None;
  let mut timestamp_millis = 0;
  let caught = execution_host().catch(&mut || {
    snapshot = Some(cell.setup.config.snapshot_adapter.adapt_to_journal(state));
    timestamp_millis = (cell.setup.config.clock)();
  });
  drop(state_guard);
  caught.map_err(ActorError::from_panic_payload)?;
  let snapshot = snapshot.ok_or_else(|| ActorError::message("snapshot adapter did not run"))?;
  let metadata = SnapshotMetadata {
    persistence_id: cell.setup.config.persistence.persistence_id.clone(),
    sequence_nr: cell.seq_nr(),
    timestamp_millis,
  };
  cell.setup.snapshot_store.tell(SaveSnapshot { metadata, snapshot }, cell.setup.reply_forwarder.clone());
  Ok(())
}

/// Sends `DeleteMessagesTo` to `/system/<journal>` (`ExternalInteractions.scala:170-187`).
pub(crate) fn delete_events<S, E, M: 'static>(cell: &EffectorCell<S, E, M>, to_sequence_nr: u64) {
  if to_sequence_nr == 0 {
    return;
  }
  let reply_to = cell.setup.reply_forwarder.clone();
  let request = DeleteMessagesTo {
    persistence_id: cell.setup.config.persistence.persistence_id.clone(),
    to_sequence_nr,
    persistent_actor: reply_to.clone(),
  };
  cell.setup.journal.tell(request, reply_to);
}

/// Sends `DeleteSnapshots` up to `to_sequence_nr` to `/system/<snapshotStore>`
/// (`ExternalInteractions.scala:225-232`).
pub(crate) fn delete_snapshots<S, E, M: 'static>(cell: &EffectorCell<S, E, M>, to_sequence_nr: u64) {
  if to_sequence_nr == 0 {
    return;
  }
  let criteria = SnapshotSelection {
    min_sequence_nr: 0,
    max_sequence_nr: to_sequence_nr,
    min_timestamp_millis: 0,
    max_timestamp_millis: u64::MAX,
  };
  let request = DeleteSnapshots { persistence_id: cell.setup.config.persistence.persistence_id.clone(), criteria };
  cell.setup.snapshot_store.tell(request, cell.setup.reply_forwarder.clone());
}

/// Starts either the single-shot snapshot load timer (`snapshot == true`) or the repeating event
/// replay timer (`snapshot == false`) using `recovery-event-timeout` (`BehaviorSetup.scala:139-151`).
pub(crate) fn start_recovery_timer<S, E, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &EffectorCell<S, E, M>,
  snapshot: bool,
) {
  let generation = cell.next_recovery_generation();
  let timeout = cell.setup.recovery_event_timeout;
  let tick = RecoveryTickEvent { snapshot, generation, actor_instance_id: cell.setup.writer.instance_id };
  let scheduled: Option<KernelArc<dyn Cancellable>> = ctx
    .to_classic(|classic| {
      let scheduler = classic.system().scheduler();
      let executor = classic.task_executor();
      let self_ref = classic.self_ref();
      let no_sender = self_ref.no_sender();
      let message = Message::new(tick);
      let handle = if snapshot {
        scheduler.schedule_once_message(timeout, self_ref, message, no_sender, executor)
      } else {
        scheduler.schedule_with_fixed_delay_message(timeout, timeout, self_ref, message, no_sender, executor)
      };
      handle.ok()
    })
    .flatten();
  if let Some(timer) = scheduled {
    cell.set_recovery_timer(generation, timer);
  }
}

/// Encodes `events` into `PersistentRepr` sequence while applying `apply_event` and evaluating
/// `tagger` and `should_snapshot` (`Running.scala:558-585,614-644`).
pub(crate) fn apply_and_build_reprs<S, E: 'static, M: 'static>(
  cell: &EffectorCell<S, E, M>,
  events: &[E],
) -> Result<(u64, SnapshotAfterPersist, Vec<PersistentRepr>), ActorError> {
  let config = &cell.setup.config;
  let mut encoded = Vec::with_capacity(events.len());
  for event in events {
    let payload = config.adapter.adapt_to_journal(event);
    let manifest = config.adapter.manifest(event);
    let timestamp_millis = (config.clock)();
    encoded.push((payload, manifest, timestamp_millis));
  }
  let mut state_guard = cell.borrow_state();
  if state_guard.as_ref().is_none() {
    return Err(EffectorError::NotReady.into());
  }
  let mut seq_nr = cell.seq_nr();
  let mut should_snapshot = SnapshotAfterPersist::NoSnapshot;
  let mut reprs = Vec::with_capacity(events.len());
  for (event, (payload, manifest, timestamp_millis)) in events.iter().zip(encoded) {
    seq_nr = seq_nr.saturating_add(1);
    state_guard.update(|state| (config.apply_event)(state, event))?;
    let state = state_guard.as_ref().ok_or(EffectorError::NotReady)?;
    if should_snapshot == SnapshotAfterPersist::NoSnapshot {
      should_snapshot = cell.setup.should_snapshot(state, event, seq_nr);
    }
    let tags = (config.tagger)(state, event);
    reprs.push(PersistentRepr {
      persistence_id: config.persistence.persistence_id.clone(),
      sequence_nr: seq_nr,
      writer_uuid: cell.setup.writer.writer_uuid.clone(),
      timestamp_millis,
      manifest,
      tags,
      deleted: false,
      payload,
      sender: None,
    });
  }
  drop(state_guard);
  Ok((seq_nr, should_snapshot, reprs))
}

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

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::{
  actor::{scheduler::Cancellable, supervision::ActorError},
  drop_one_by_one::DropOneByOne,
  message::Message,
  sync::Arc as KernelArc,
  UserValue,
};
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_kernel::{adapter::typed::TypedActorContextOps, context::ActorContext};
use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  journal::protocol::{DeleteMessagesTo, ReplayControl, ReplayMessages},
  permitter::{RequestRecoveryPermit, ReturnRecoveryPermit},
  snapshot::protocol::{delete_many::DeleteSnapshots, LoadSnapshot, SaveSnapshot, SnapshotMetadata},
};
use fraktor_persistence_port::snapshot::SnapshotSelection;

use crate::internal::{EffectorCell, PredicateState, RecoveryTickEvent, SnapshotAfterPersist};
use crate::EffectorError;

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

/// Sends `SaveSnapshot` for the current state to `/system/<snapshotStore>`, which stamps it
/// (`ExternalInteractions.scala:202-218`).
pub(crate) fn save_snapshot<S: 'static, E, M: 'static>(cell: &EffectorCell<S, E, M>) -> Result<(), ActorError> {
  let state = cell.state().ok_or(EffectorError::NotReady)?;
  let mut snapshot = None;
  let caught = execution_host().catch(&mut || {
    snapshot = Some(cell.setup.config.snapshot_adapter.adapt_to_journal(&state));
  });
  caught.map_err(ActorError::from_panic_payload)?;
  let snapshot = snapshot.ok_or_else(|| ActorError::message("snapshot adapter did not run"))?;
  let metadata = SnapshotMetadata {
    persistence_id: cell.setup.config.persistence.persistence_id.clone(),
    sequence_nr: cell.seq_nr(),
    timestamp_millis: 0,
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
///
/// Fails when the scheduler refuses the timer, because recovery could then wait without a limit.
pub(crate) fn start_recovery_timer<S, E, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &EffectorCell<S, E, M>,
  snapshot: bool,
) -> Result<(), ActorError> {
  let generation = cell.next_recovery_generation();
  let timeout = cell.setup.recovery_event_timeout;
  let tick = RecoveryTickEvent { snapshot, generation, actor_instance_id: cell.setup.writer.instance_id };
  let timer: KernelArc<dyn Cancellable> = ctx
    .to_classic(|classic| {
      let scheduler = classic.system().scheduler();
      let executor = classic.task_executor();
      let self_ref = classic.self_ref();
      let no_sender = self_ref.no_sender();
      let message = Message::new(tick);
      if snapshot {
        scheduler.schedule_once_message(timeout, self_ref, message, no_sender, executor)
      } else {
        scheduler.schedule_with_fixed_delay_message(timeout, timeout, self_ref, message, no_sender, executor)
      }
    })
    .ok_or_else(|| ActorError::message("a recovery timer requires a running actor system"))??;
  cell.set_recovery_timer(generation, timer);
  Ok(())
}

/// The state with the events of a write, its sequence number, whether it takes a snapshot, and what the
/// journal gets.
type BuiltWrite<S> = (UserValue<S>, u64, SnapshotAfterPersist, DropOneByOne<Vec<PersistentRepr>>);

/// Encodes `events` into a `PersistentRepr` sequence while applying `apply_event` and evaluating
/// `tagger` and `should_snapshot` (`Running.scala:544-585,593-657`).
///
/// Works on a copy and gives the updated state back, so the state of the cell and its sequence number
/// stay as they were when a callback fails (`Running.scala:548,634`). Only the number that the handlers
/// read moves with each event. The copy is a [`UserValue`], because it goes while the panic of a callback
/// unwinds.
pub(crate) fn apply_and_build_reprs<S: Clone, E: 'static, M: 'static>(
  cell: &EffectorCell<S, E, M>,
  events: &[E],
  snapshot_sees: PredicateState,
) -> Result<BuiltWrite<S>, EffectorError> {
  let config = &cell.setup.config;
  let committed = cell.state().ok_or(EffectorError::NotReady)?;
  // Every callback may panic while both values are here.
  let mut state = UserValue::new(S::clone(&committed));
  let mut seq_nr = cell.seq_nr();
  let mut should_snapshot = SnapshotAfterPersist::NoSnapshot;
  let mut reprs = DropOneByOne(Vec::with_capacity(events.len()));
  for event in events {
    seq_nr = seq_nr.saturating_add(1);
    cell.set_current_seq_nr(seq_nr);
    if snapshot_sees == PredicateState::BeforeEvent && should_snapshot == SnapshotAfterPersist::NoSnapshot {
      should_snapshot = cell.setup.should_snapshot(&state, event, seq_nr);
    }
    // Apply before adapting to journal so an invalid event rejected by `apply_event` is never
    // adapted or persisted (`Running.scala:541-550,629-636`).
    // Only a batch asks for the manifest before it applies the event (`Running.scala:548-550,620`).
    let manifest_first = (snapshot_sees == PredicateState::BeforeEvent).then(|| config.adapter.manifest(event));
    // The handler owns the state from here on, so only the handler can guard the drop of it.
    state = UserValue::new((config.apply_event)(state.into_inner(), event, seq_nr));
    // Four more callbacks run before the journal form is in its envelope, and each may panic.
    let payload = UserValue::new(config.adapter.adapt_to_journal(event));
    let tags = (config.tagger)(&state, event);
    let manifest = manifest_first.unwrap_or_else(|| config.adapter.manifest(event));
    let manifest = if manifest.is_empty() { KernelArc::default() } else { KernelArc::from(manifest) };
    let timestamp_millis = (config.clock)();
    if snapshot_sees == PredicateState::AfterEvent && should_snapshot == SnapshotAfterPersist::NoSnapshot {
      should_snapshot = cell.setup.should_snapshot(&state, event, seq_nr);
    }
    reprs.push(PersistentRepr {
      persistence_id: KernelArc::clone(&cell.setup.persistence_id),
      sequence_nr: seq_nr,
      writer_uuid: KernelArc::clone(&cell.setup.writer.writer_uuid),
      timestamp_millis,
      manifest,
      tags,
      deleted: false,
      payload: payload.into_inner(),
      sender: None,
    });
  }
  Ok((state, seq_nr, should_snapshot, reprs))
}

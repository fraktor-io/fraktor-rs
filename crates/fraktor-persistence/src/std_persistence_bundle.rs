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

//! Standard-library synchronous persistence wiring for `fraktor-persistence`.

use std::{collections::VecDeque, io, path::Path, time::Duration};

use fraktor_persistence_adaptor_std::{
  driver::{DriverError, SyncDriver},
  StdPluginRegistry,
};
use fraktor_persistence_kernel::{
  durable_state::DurableStateCoordinator,
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor},
  resolve_journal, resolve_snapshot_store,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, ReplayFailure, ReplayRead},
  snapshot::SnapshotSelection,
  PersistencePluginId, PersistencePluginRegistry,
};

/// Entry point wiring `fraktor-persistence-adaptor-std` with `fraktor-persistence-kernel`.
#[derive(Debug, Clone, Copy, Default)]
pub struct StdPersistenceBundle;

impl StdPersistenceBundle {
  /// Creates a synchronous persistence future driver with default settings.
  #[must_use]
  pub fn sync_driver() -> SyncDriver {
    SyncDriver::new()
  }

  /// Creates a synchronous persistence future driver configured with `timeout`.
  #[must_use]
  pub fn sync_driver_with_timeout(timeout: Duration) -> SyncDriver {
    SyncDriver::new().with_timeout(timeout)
  }

  /// Opens crash-safe file-based journal, snapshot, and durable state plugins under `root`
  /// and registers them as defaults in a [`StdPluginRegistry`].
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if any storage directory cannot be created or recovered.
  pub fn file_plugin_registry(
    root: impl AsRef<Path>,
    journal_id: PersistencePluginId,
    snapshot_id: PersistencePluginId,
    durable_state_id: PersistencePluginId,
  ) -> io::Result<StdPluginRegistry> {
    StdPluginRegistry::with_file_plugins(root, journal_id, snapshot_id, durable_state_id)
  }

  /// Creates a sans-IO [`PersistentActor`] configured with `config`.
  #[must_use]
  pub fn persistent_actor<M>(config: PersistenceConfig) -> PersistentActor<M> {
    PersistentActor::new(config)
  }

  /// Creates a sans-IO [`DurableStateCoordinator`] for `persistence_id`.
  #[must_use]
  pub fn durable_state_coordinator(persistence_id: impl Into<String>) -> DurableStateCoordinator {
    DurableStateCoordinator::new(persistence_id.into())
  }

  /// Drives `actor` through snapshot loading, high-water-mark inspection, and paged journal
  /// replay against `registry` using `driver`.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if any storage wait is interrupted by timeout or shutdown.
  pub fn recover_actor<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &SyncDriver,
    registry: &mut R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
  ) -> Result<Vec<PersistenceOutcome<M>>, DriverError> {
    let (mut outcomes, initial_cmds) = actor.start();
    let mut pending: VecDeque<PersistenceCommand> = initial_cmds.into();
    while let Some(cmd) = pending.pop_front() {
      let mut ctx = StdRecoveryCtx { driver, registry, config, actor };
      ctx.step(cmd, &mut outcomes, &mut pending)?;
    }
    Ok(outcomes)
  }

  /// Persists `events` for `actor` through `registry` using `driver` and feeds the write result
  /// back into the lifecycle state machine.
  ///
  /// # Errors
  ///
  /// Returns [`DriverError`] if awaiting the write is interrupted by timeout or shutdown.
  pub fn persist_events<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &SyncDriver,
    registry: &mut R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    events: Vec<JournalRecord>,
  ) -> Result<Result<Vec<PersistenceOutcome<M>>, JournalError>, DriverError> {
    let cmd = match actor.persist(events) {
      | Ok(cmd) => cmd,
      | Err(err) => return Ok(Err(err)),
    };
    let PersistenceCommand::WriteBatch { session_id, batch_id, batches } = cmd else {
      return Ok(Ok(Vec::new()));
    };
    let write_res = match resolve_journal(registry, config.journal_plugin_id.as_ref()) {
      | Ok(journal) => driver.drive(journal.write_messages_erased(batches))?,
      | Err(err) => Err(err),
    };
    let (outcomes, _cmds) = actor.on_write_result(session_id, batch_id, write_res);
    Ok(Ok(outcomes))
  }
}

struct StdRecoveryCtx<'a, M, R: PersistencePluginRegistry + ?Sized> {
  driver: &'a SyncDriver,
  registry: &'a mut R,
  config: &'a PersistenceConfig,
  actor: &'a mut PersistentActor<M>,
}

impl<M, R: PersistencePluginRegistry + ?Sized> StdRecoveryCtx<'_, M, R> {
  fn step(
    &mut self,
    cmd: PersistenceCommand,
    outcomes: &mut Vec<PersistenceOutcome<M>>,
    pending: &mut VecDeque<PersistenceCommand>,
  ) -> Result<(), DriverError> {
    match cmd {
      | PersistenceCommand::LoadSnapshot { session_id, persistence_id, selection, .. } => {
        self.step_load_snapshot(session_id, &persistence_id, selection, outcomes, pending)
      },
      | PersistenceCommand::ReadHighestSequenceNr { session_id, persistence_id, from_sequence_nr, .. } => {
        self.step_read_highest(session_id, &persistence_id, from_sequence_nr, outcomes, pending)
      },
      | PersistenceCommand::ReplayPage {
        session_id,
        batch_id,
        persistence_id,
        from_sequence_nr,
        to_sequence_nr,
        raw_offset,
        max,
      } => {
        let read = ReplayRead {
          persistence_id: &persistence_id,
          session_id,
          batch_id,
          from_sequence_nr,
          to_sequence_nr,
          raw_offset,
          max,
        };
        self.step_replay_page(read, outcomes, pending)
      },
      | _ => Ok(()),
    }
  }

  fn step_load_snapshot(
    &mut self,
    session_id: u64,
    persistence_id: &str,
    selection: SnapshotSelection,
    outcomes: &mut Vec<PersistenceOutcome<M>>,
    pending: &mut VecDeque<PersistenceCommand>,
  ) -> Result<(), DriverError> {
    let loaded = match resolve_snapshot_store(self.registry, self.config.snapshot_plugin_id.as_ref()) {
      | Ok(store) => self.driver.drive(store.load_snapshot_erased(persistence_id, selection))?,
      | Err(err) => Err(err),
    };
    let (out, next) = self.actor.on_snapshot_loaded(session_id, loaded);
    let offered = out.iter().any(|item| matches!(item, PersistenceOutcome::SnapshotOffer(_)));
    outcomes.extend(out);
    pending.extend(next);
    if offered {
      pending.extend(self.actor.accept_snapshot(true));
    }
    Ok(())
  }

  fn step_read_highest(
    &mut self,
    session_id: u64,
    persistence_id: &str,
    from_sequence_nr: u64,
    outcomes: &mut Vec<PersistenceOutcome<M>>,
    pending: &mut VecDeque<PersistenceCommand>,
  ) -> Result<(), DriverError> {
    let highest = match resolve_journal(self.registry, self.config.journal_plugin_id.as_ref()) {
      | Ok(journal) => self.driver.drive(journal.read_highest_sequence_nr_erased(persistence_id, from_sequence_nr))?,
      | Err(err) => Err(err),
    };
    let (out, next) = self.actor.on_highest_sequence_nr(session_id, highest);
    outcomes.extend(out);
    pending.extend(next);
    Ok(())
  }

  fn step_replay_page(
    &mut self,
    read: ReplayRead<'_>,
    outcomes: &mut Vec<PersistenceOutcome<M>>,
    pending: &mut VecDeque<PersistenceCommand>,
  ) -> Result<(), DriverError> {
    let (session_id, batch_id) = (read.session_id, read.batch_id);
    let page = match resolve_journal(self.registry, self.config.journal_plugin_id.as_ref()) {
      | Ok(journal) => self.driver.drive(journal.replay_messages_erased(read))?,
      | Err(err) => Err(ReplayFailure { prefix: Vec::new(), cause: err }),
    };
    let (out, next) = self.actor.on_replay_page(session_id, batch_id, page);
    outcomes.extend(out);
    pending.extend(next);
    if let Some(next_page) = self.actor.ack_replay_batch(session_id, batch_id) {
      pending.push_back(next_page);
    }
    Ok(())
  }
}

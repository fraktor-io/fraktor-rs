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

//! Tokio asynchronous persistence wiring for `fraktor-persistence`.

use std::{collections::VecDeque, time::Duration};

use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError},
  supervisor::{TokioPersistenceRequest, TokioTaskReply, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_kernel::{
  durable_state::DurableStateCoordinator,
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor},
  resolve_journal, resolve_snapshot_store,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, ReplayFailure, ReplayRead},
  snapshot::SnapshotSelection,
  PersistencePluginRegistry,
};

/// Entry point wiring `fraktor-persistence-adaptor-tokio` with `fraktor-persistence-kernel`.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioPersistenceBundle;

impl TokioPersistenceBundle {
  /// Creates an asynchronous Tokio persistence driver with default settings.
  #[must_use]
  pub fn tokio_driver() -> TokioDriver {
    TokioDriver::new()
  }

  /// Creates an asynchronous Tokio persistence driver configured with `timeout`.
  #[must_use]
  pub fn tokio_driver_with_timeout(timeout: Duration) -> TokioDriver {
    TokioDriver::new().with_timeout(timeout)
  }

  /// Creates an empty [`TokioPluginRegistry`].
  #[must_use]
  pub fn plugin_registry() -> TokioPluginRegistry {
    TokioPluginRegistry::new()
  }

  /// Creates a [`TokioTaskSupervisor`] owning `registry` and supervising spawned `Send + 'static` tasks.
  #[must_use]
  pub fn task_supervisor<R: PersistencePluginRegistry>(registry: R, driver: TokioDriver) -> TokioTaskSupervisor<R> {
    TokioTaskSupervisor::new(registry, driver)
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
  /// replay asynchronously against `registry` using `driver`.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError`] if awaiting any storage operation is interrupted.
  pub async fn recover_actor<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &TokioDriver,
    registry: &mut R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
  ) -> Result<Vec<PersistenceOutcome<M>>, TokioDriverError> {
    let (mut outcomes, initial_cmds) = actor.start();
    let mut pending: VecDeque<PersistenceCommand> = initial_cmds.into();
    while let Some(cmd) = pending.pop_front() {
      let mut ctx = TokioRecoveryCtx { driver, registry, config, actor };
      ctx.step(cmd, &mut outcomes, &mut pending).await?;
    }
    Ok(outcomes)
  }

  /// Persists `events` for `actor` asynchronously through `registry` using `driver` and feeds
  /// the write result back into the lifecycle state machine.
  ///
  /// # Errors
  ///
  /// Returns [`TokioDriverError`] if awaiting the write is interrupted.
  pub async fn persist_events<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &TokioDriver,
    registry: &mut R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    events: Vec<JournalRecord>,
  ) -> Result<Result<Vec<PersistenceOutcome<M>>, JournalError>, TokioDriverError> {
    let cmd = match actor.persist(events) {
      | Ok(cmd) => cmd,
      | Err(err) => return Ok(Err(err)),
    };
    let PersistenceCommand::WriteBatch { session_id, batch_id, batches } = cmd else {
      return Ok(Ok(Vec::new()));
    };
    let write_res = match resolve_journal(registry, config.journal_plugin_id.as_ref()) {
      | Ok(journal) => driver.drive(journal.write_messages_erased(batches)).await?,
      | Err(err) => Err(err),
    };
    let (outcomes, _cmds) = actor.on_write_result(session_id, batch_id, write_res);
    Ok(Ok(outcomes))
  }

  /// Converts a storage [`PersistenceCommand`] into an owned [`TokioPersistenceRequest`], spawns
  /// it on `supervisor`, and awaits its session-fenced [`TokioTaskReply`].
  pub async fn dispatch_supervised<R: PersistencePluginRegistry>(
    supervisor: &mut TokioTaskSupervisor<R>,
    config: &PersistenceConfig,
    command: PersistenceCommand,
  ) -> Option<TokioTaskReply> {
    let request = TokioPersistenceRequest::from_command(
      command,
      config.journal_plugin_id.clone(),
      config.snapshot_plugin_id.clone(),
    )?;
    supervisor.spawn_request(request);
    supervisor.recv_reply().await
  }
}

struct TokioRecoveryCtx<'a, M, R: PersistencePluginRegistry + ?Sized> {
  driver: &'a TokioDriver,
  registry: &'a mut R,
  config: &'a PersistenceConfig,
  actor: &'a mut PersistentActor<M>,
}

impl<M, R: PersistencePluginRegistry + ?Sized> TokioRecoveryCtx<'_, M, R> {
  async fn step(
    &mut self,
    cmd: PersistenceCommand,
    outcomes: &mut Vec<PersistenceOutcome<M>>,
    pending: &mut VecDeque<PersistenceCommand>,
  ) -> Result<(), TokioDriverError> {
    match cmd {
      | PersistenceCommand::LoadSnapshot { session_id, persistence_id, selection, .. } => {
        self.step_load_snapshot(session_id, &persistence_id, selection, outcomes, pending).await
      },
      | PersistenceCommand::ReadHighestSequenceNr { session_id, persistence_id, from_sequence_nr, .. } => {
        self.step_read_highest(session_id, &persistence_id, from_sequence_nr, outcomes, pending).await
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
        self.step_replay_page(read, outcomes, pending).await
      },
      | _ => Ok(()),
    }
  }

  async fn step_load_snapshot(
    &mut self,
    session_id: u64,
    persistence_id: &str,
    selection: SnapshotSelection,
    outcomes: &mut Vec<PersistenceOutcome<M>>,
    pending: &mut VecDeque<PersistenceCommand>,
  ) -> Result<(), TokioDriverError> {
    let loaded = match resolve_snapshot_store(self.registry, self.config.snapshot_plugin_id.as_ref()) {
      | Ok(store) => self.driver.drive(store.load_snapshot_erased(persistence_id, selection)).await?,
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

  async fn step_read_highest(
    &mut self,
    session_id: u64,
    persistence_id: &str,
    from_sequence_nr: u64,
    outcomes: &mut Vec<PersistenceOutcome<M>>,
    pending: &mut VecDeque<PersistenceCommand>,
  ) -> Result<(), TokioDriverError> {
    let highest = match resolve_journal(self.registry, self.config.journal_plugin_id.as_ref()) {
      | Ok(journal) => {
        self.driver.drive(journal.read_highest_sequence_nr_erased(persistence_id, from_sequence_nr)).await?
      },
      | Err(err) => Err(err),
    };
    let (out, next) = self.actor.on_highest_sequence_nr(session_id, highest);
    outcomes.extend(out);
    pending.extend(next);
    Ok(())
  }

  async fn step_replay_page(
    &mut self,
    read: ReplayRead<'_>,
    outcomes: &mut Vec<PersistenceOutcome<M>>,
    pending: &mut VecDeque<PersistenceCommand>,
  ) -> Result<(), TokioDriverError> {
    let (session_id, batch_id) = (read.session_id, read.batch_id);
    let page = match resolve_journal(self.registry, self.config.journal_plugin_id.as_ref()) {
      | Ok(journal) => self.driver.drive(journal.replay_messages_erased(read)).await?,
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

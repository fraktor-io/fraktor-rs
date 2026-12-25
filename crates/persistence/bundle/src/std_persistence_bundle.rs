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

use std::{
  collections::VecDeque,
  io::{self, Write},
  mem,
  path::Path,
  time::Duration,
};

use fraktor_persistence_adaptor_std::{
  driver::{DriverError, SyncDriver},
  StdPluginRegistry,
};
use fraktor_persistence_kernel::{
  durable_state::DurableStateCoordinator,
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor},
  replay::{collect_replay, ReplayFailure, ReplayFilterIssue},
  resolve_journal, resolve_snapshot_store,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, WriterUuid},
  snapshot::SnapshotSelection,
  PersistencePluginId, PersistencePluginRegistry,
};

use crate::{BundleError, PersistBatchOutcome, RestartOutcome};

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

  /// Creates a sans-IO [`PersistentActor`] configured with `config`. Pass a new `writer` each time.
  #[must_use]
  pub fn persistent_actor<M>(config: PersistenceConfig, writer: WriterUuid) -> PersistentActor<M> {
    PersistentActor::new(config, writer)
  }

  /// Creates a sans-IO [`DurableStateCoordinator`] for `persistence_id`.
  #[must_use]
  pub fn durable_state_coordinator(persistence_id: impl Into<String>) -> DurableStateCoordinator {
    DurableStateCoordinator::new(persistence_id.into())
  }

  /// Drives `actor` through snapshot loading, high-water-mark inspection, and paged journal
  /// replay against `registry` using `driver`.
  ///
  /// After a failed write, use [`Self::restart_actor`] instead.
  ///
  /// # Errors
  ///
  /// Returns [`BundleError::Interrupted`] if a timeout or a shutdown ends a wait for the storage, with
  /// the outcomes and commands of `actor`, which has stopped. Returns
  /// [`BundleError::RestartPending`] or [`BundleError::Stopped`] if `actor` cannot recover any more.
  ///
  /// An error of the storage is not an `Err`: the last outcome is then
  /// [`PersistenceOutcome::RecoveryFailed`] or [`PersistenceOutcome::SnapshotLoadFailed`], and `actor`
  /// has stopped.
  pub fn recover_actor<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &SyncDriver,
    registry: &R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
  ) -> Result<Vec<PersistenceOutcome<M>>, BundleError<M, DriverError>> {
    Self::recover_actor_with_replay_log(driver, registry, config, actor, log_replay_issue_stderr)
  }

  /// Drives `actor` through recovery like [`Self::recover_actor`], forwarding every
  /// [`ReplayFilterIssue`] to `on_replay_issue` instead of standard error
  /// (`ReplayFilter.scala:92-103, 181-185`).
  ///
  /// # Errors
  ///
  /// Returns the same [`BundleError`] variants as [`Self::recover_actor`].
  pub fn recover_actor_with_replay_log<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &SyncDriver,
    registry: &R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    on_replay_issue: impl FnMut(&ReplayFilterIssue),
  ) -> Result<Vec<PersistenceOutcome<M>>, BundleError<M, DriverError>> {
    if let Some(refusal) = BundleError::refusal(actor) {
      return Err(refusal);
    }
    let (outcomes, initial_cmds) = actor.start();
    let mut ctx =
      StdRecoveryCtx { driver, registry, config, actor, outcomes, pending: initial_cmds.into(), on_replay_issue };
    ctx.run()?;
    Ok(ctx.outcomes)
  }

  /// Restarts `actor` as `writer` through [`PersistentActor::restart`] and drives its recovery like
  /// [`Self::recover_actor`]. Call it after the delay of [`PersistentActor::pending_restart`].
  ///
  /// # Errors
  ///
  /// Returns [`BundleError::Interrupted`] if a timeout or a shutdown ends a wait for the storage. The
  /// inner [`RestartOutcome`] is an `Err` if `actor` cannot restart.
  pub fn restart_actor<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &SyncDriver,
    registry: &R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    writer: WriterUuid,
  ) -> Result<RestartOutcome<M>, BundleError<M, DriverError>> {
    Self::restart_actor_with_replay_log(driver, registry, config, actor, writer, log_replay_issue_stderr)
  }

  /// Restarts `actor` like [`Self::restart_actor`], forwarding every [`ReplayFilterIssue`] to
  /// `on_replay_issue` instead of standard error.
  ///
  /// # Errors
  ///
  /// Returns the same [`BundleError`] variants as [`Self::restart_actor`].
  pub fn restart_actor_with_replay_log<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &SyncDriver,
    registry: &R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    writer: WriterUuid,
    on_replay_issue: impl FnMut(&ReplayFilterIssue),
  ) -> Result<RestartOutcome<M>, BundleError<M, DriverError>> {
    let (outcomes, initial_cmds) = match actor.restart(writer) {
      | Ok(started) => started,
      | Err(err) => return Ok(Err(err)),
    };
    let mut ctx =
      StdRecoveryCtx { driver, registry, config, actor, outcomes, pending: initial_cmds.into(), on_replay_issue };
    ctx.run()?;
    Ok(Ok(ctx.outcomes))
  }

  /// Persists `events` for `actor` through `registry` using `driver`, feeds the write
  /// result back into the lifecycle state machine, and returns the outcomes and the follow-up
  /// commands ([`PersistenceCommand::ScheduleBackoff`] or [`PersistenceCommand::StopActor`]).
  ///
  /// # Errors
  ///
  /// Returns [`BundleError::Interrupted`] if a timeout or a shutdown ends the write, with the outcomes
  /// and commands of `actor`. The result is unknown then: the store may have the events, may not have
  /// them, or may still finish the write. Returns
  /// [`BundleError::RestartPending`] or [`BundleError::Stopped`] if `actor` cannot persist any more.
  /// The inner [`JournalError`] says why `actor` refused `events`.
  pub fn persist_events<M, R: PersistencePluginRegistry + ?Sized>(
    driver: &SyncDriver,
    registry: &R,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    events: Vec<JournalRecord>,
  ) -> Result<Result<PersistBatchOutcome<M>, JournalError>, BundleError<M, DriverError>> {
    if let Some(refusal) = BundleError::refusal(actor) {
      return Err(refusal);
    }
    let Some(cmd) = (match actor.persist(events) {
      | Ok(cmd) => cmd,
      | Err(err) => return Ok(Err(err)),
    }) else {
      return Ok(Ok(PersistBatchOutcome { outcomes: Vec::new(), commands: Vec::new() }));
    };
    let PersistenceCommand::WriteBatch { session_id, batch_id, batches } = cmd else {
      return Ok(Ok(PersistBatchOutcome { outcomes: Vec::new(), commands: vec![cmd] }));
    };
    let write_res = match resolve_journal(registry, config.journal_plugin_id.as_ref()) {
      | Ok(journal) => match driver.drive(journal.write_messages_erased(batches)) {
        | Ok(res) => res,
        | Err(cause) => return Err(BundleError::interrupt(actor, session_id, batch_id, cause)),
      },
      | Err(err) => Err(err),
    };
    let (outcomes, commands) = actor.on_write_result(session_id, batch_id, write_res);
    Ok(Ok(PersistBatchOutcome { outcomes, commands }))
  }
}

fn log_replay_issue_stderr(issue: &ReplayFilterIssue) {
  let level = if issue.is_error { "ERROR" } else { "WARN" };
  writeln!(io::stderr().lock(), "[{level}] fraktor-persistence: {issue}").unwrap_or(());
}

struct StdRecoveryCtx<'a, M, R: PersistencePluginRegistry + ?Sized, F: FnMut(&ReplayFilterIssue)> {
  driver: &'a SyncDriver,
  registry: &'a R,
  config: &'a PersistenceConfig,
  actor: &'a mut PersistentActor<M>,
  outcomes: Vec<PersistenceOutcome<M>>,
  pending: VecDeque<PersistenceCommand>,
  on_replay_issue: F,
}

impl<M, R: PersistencePluginRegistry + ?Sized, F: FnMut(&ReplayFilterIssue)> StdRecoveryCtx<'_, M, R, F> {
  fn run(&mut self) -> Result<(), BundleError<M, DriverError>> {
    while let Some(cmd) = self.pending.pop_front() {
      if let Err(error) = self.step(cmd) {
        return Err(error.after(mem::take(&mut self.outcomes)));
      }
    }
    Ok(())
  }

  fn step(&mut self, cmd: PersistenceCommand) -> Result<(), BundleError<M, DriverError>> {
    match cmd {
      | PersistenceCommand::LoadSnapshot { session_id, batch_id, persistence_id, selection } => {
        self.step_load_snapshot(session_id, batch_id, &persistence_id, selection)
      },
      | PersistenceCommand::ReadHighestSequenceNr { session_id, batch_id, persistence_id, from_sequence_nr } => {
        self.step_read_highest(session_id, batch_id, &persistence_id, from_sequence_nr)
      },
      | PersistenceCommand::ReplayPage {
        session_id,
        batch_id,
        persistence_id,
        from_sequence_nr,
        to_sequence_nr,
        max,
      } => self.step_replay_page(session_id, batch_id, &persistence_id, (from_sequence_nr, to_sequence_nr), max),
      | _ => Ok(()),
    }
  }

  fn step_load_snapshot(
    &mut self,
    session_id: u64,
    batch_id: u64,
    persistence_id: &str,
    selection: SnapshotSelection,
  ) -> Result<(), BundleError<M, DriverError>> {
    let loaded = match resolve_snapshot_store(self.registry, self.config.snapshot_plugin_id.as_ref()) {
      | Ok(store) => match self.driver.drive(store.load_snapshot_erased(persistence_id, selection)) {
        | Ok(res) => res,
        | Err(cause) => return Err(BundleError::interrupt(self.actor, session_id, batch_id, cause)),
      },
      | Err(err) => Err(err),
    };
    let (out, next) = self.actor.on_snapshot_loaded(session_id, loaded);
    let offered = out.iter().any(|item| matches!(item, PersistenceOutcome::SnapshotOffer(_)));
    self.outcomes.extend(out);
    self.pending.extend(next);
    if offered {
      self.pending.extend(self.actor.accept_snapshot(true));
    }
    Ok(())
  }

  fn step_read_highest(
    &mut self,
    session_id: u64,
    batch_id: u64,
    persistence_id: &str,
    from_sequence_nr: u64,
  ) -> Result<(), BundleError<M, DriverError>> {
    let highest = match resolve_journal(self.registry, self.config.journal_plugin_id.as_ref()) {
      | Ok(journal) => {
        match self.driver.drive(journal.read_highest_sequence_nr_erased(persistence_id, from_sequence_nr)) {
          | Ok(res) => res,
          | Err(cause) => return Err(BundleError::interrupt(self.actor, session_id, batch_id, cause)),
        }
      },
      | Err(err) => Err(err),
    };
    let (out, next) = self.actor.on_highest_sequence_nr(session_id, highest);
    self.outcomes.extend(out);
    self.pending.extend(next);
    Ok(())
  }

  fn step_replay_page(
    &mut self,
    session_id: u64,
    batch_id: u64,
    persistence_id: &str,
    (from, to): (u64, u64),
    max: u64,
  ) -> Result<(), BundleError<M, DriverError>> {
    let page = match resolve_journal(self.registry, self.config.journal_plugin_id.as_ref()) {
      | Ok(journal) => match self.driver.drive(collect_replay(journal, persistence_id, from, to, max)) {
        | Ok(res) => res,
        | Err(cause) => return Err(BundleError::interrupt(self.actor, session_id, batch_id, cause)),
      },
      | Err(err) => Err(ReplayFailure { prefix: Vec::new(), cause: err }),
    };
    let (out, next) = self.actor.on_replay_page(session_id, batch_id, page);
    for issue in self.actor.drain_replay_issues() {
      (self.on_replay_issue)(&issue);
    }
    self.outcomes.extend(out);
    self.pending.extend(next);
    if let Some(next_page) = self.actor.ack_replay_batch(session_id, batch_id) {
      self.pending.push_back(next_page);
    }
    Ok(())
  }
}

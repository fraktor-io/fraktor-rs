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

//! Asynchronous Tokio persistence bundle facade wiring async plugins, kernel lifecycle, and
//! [`TokioTaskSupervisor`].

use std::{
  collections::VecDeque,
  io::{self, Write},
  mem,
  time::Duration,
};

use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError},
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskReply, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_kernel::{
  durable_state::DurableStateCoordinator,
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor},
  replay::ReplayFilterIssue,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, WriterUuid},
  snapshot::SnapshotSelection,
  PersistencePluginRegistry,
};

use crate::{BundleError, PersistBatchOutcome, RestartOutcome};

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
  /// replay asynchronously through `supervisor`.
  ///
  /// After a failed write, use [`Self::restart_actor`] instead. Dropping the future stops the actor,
  /// as a timeout does, while the store's own future keeps running inside `supervisor` (#2511).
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
  pub async fn recover_actor<M, R: PersistencePluginRegistry>(
    supervisor: &mut TokioTaskSupervisor<R>,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
  ) -> Result<Vec<PersistenceOutcome<M>>, BundleError<M, TokioDriverError>> {
    Self::recover_actor_with_replay_log(supervisor, config, actor, log_replay_issue_stderr).await
  }

  /// Drives `actor` through recovery like [`Self::recover_actor`], forwarding every
  /// [`ReplayFilterIssue`] to `on_replay_issue` instead of standard error
  /// (`ReplayFilter.scala:92-103, 181-185`).
  ///
  /// # Errors
  ///
  /// Returns the same [`BundleError`] variants as [`Self::recover_actor`].
  pub async fn recover_actor_with_replay_log<M, R: PersistencePluginRegistry>(
    supervisor: &mut TokioTaskSupervisor<R>,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    on_replay_issue: impl FnMut(&ReplayFilterIssue),
  ) -> Result<Vec<PersistenceOutcome<M>>, BundleError<M, TokioDriverError>> {
    if let Some(refusal) = BundleError::refusal(actor) {
      return Err(refusal);
    }
    let (outcomes, initial_cmds) = actor.start();
    let mut ctx =
      TokioRecoveryCtx { supervisor, config, actor, outcomes, pending: initial_cmds.into(), on_replay_issue };
    ctx.run().await?;
    Ok(ctx.outcomes)
  }

  /// Restarts `actor` as `writer` through [`PersistentActor::restart`] and drives its recovery like
  /// [`Self::recover_actor`]. Call it after the delay of [`PersistentActor::pending_restart`].
  ///
  /// # Errors
  ///
  /// Returns [`BundleError::Interrupted`] if a timeout or a shutdown ends a wait for the storage. The
  /// inner [`RestartOutcome`] is an `Err` if `actor` cannot restart.
  pub async fn restart_actor<M, R: PersistencePluginRegistry>(
    supervisor: &mut TokioTaskSupervisor<R>,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    writer: WriterUuid,
  ) -> Result<RestartOutcome<M>, BundleError<M, TokioDriverError>> {
    Self::restart_actor_with_replay_log(supervisor, config, actor, writer, log_replay_issue_stderr).await
  }

  /// Restarts `actor` like [`Self::restart_actor`], forwarding every [`ReplayFilterIssue`] to
  /// `on_replay_issue` instead of standard error.
  ///
  /// # Errors
  ///
  /// Returns the same [`BundleError`] variants as [`Self::restart_actor`].
  pub async fn restart_actor_with_replay_log<M, R: PersistencePluginRegistry>(
    supervisor: &mut TokioTaskSupervisor<R>,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    writer: WriterUuid,
    on_replay_issue: impl FnMut(&ReplayFilterIssue),
  ) -> Result<RestartOutcome<M>, BundleError<M, TokioDriverError>> {
    let (outcomes, initial_cmds) = match actor.restart(writer) {
      | Ok(started) => started,
      | Err(err) => return Ok(Err(err)),
    };
    let mut ctx =
      TokioRecoveryCtx { supervisor, config, actor, outcomes, pending: initial_cmds.into(), on_replay_issue };
    ctx.run().await?;
    Ok(Ok(ctx.outcomes))
  }

  /// Persists `events` for `actor` asynchronously through `supervisor`, feeds the write result
  /// back into the lifecycle state machine, and returns the outcomes and follow-up commands
  /// ([`PersistenceCommand::ScheduleBackoff`] or [`PersistenceCommand::StopActor`]).
  ///
  /// Dropping the future fails the write for the caller, as a timeout or shutdown does, while the
  /// store's own future keeps running inside `supervisor` (`CircuitBreaker.scala:804-857`,
  /// `AsyncWriteJournal.scala:86-99`, #2511).
  ///
  /// # Errors
  ///
  /// Returns [`BundleError::Interrupted`] if a timeout or a shutdown ends the write, with the outcomes
  /// and commands of `actor`. Returns [`BundleError::RestartPending`] or [`BundleError::Stopped`] if
  /// `actor` cannot persist any more. The inner [`JournalError`] says why `actor` refused `events`.
  pub async fn persist_events<M, R: PersistencePluginRegistry>(
    supervisor: &mut TokioTaskSupervisor<R>,
    config: &PersistenceConfig,
    actor: &mut PersistentActor<M>,
    events: Vec<JournalRecord>,
  ) -> Result<Result<PersistBatchOutcome<M>, JournalError>, BundleError<M, TokioDriverError>> {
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
    let guard = InFlightCancelGuard::new(actor, session_id, batch_id);
    let request = TokioPersistenceRequest::WriteMessages { plugin_id: config.journal_plugin_id.clone(), batches };
    let write_res = match supervisor.execute(request).await {
      | Some(TokioTaskReply { outcome: Ok(TokioPersistenceResponse::WriteMessages(res)), .. }) => res,
      | Some(TokioTaskReply { outcome: Err(cause), .. }) => return Err(guard.interrupt(cause)),
      | _ => return Err(guard.interrupt(TokioDriverError::RuntimeStopped)),
    };
    let actor = guard.disarm();
    let (outcomes, commands) = actor.on_write_result(session_id, batch_id, write_res);
    Ok(Ok(PersistBatchOutcome { outcomes, commands }))
  }

  /// Converts a storage [`PersistenceCommand`] into an owned [`TokioPersistenceRequest`], spawns
  /// it on `supervisor`, and awaits the session-fenced [`TokioTaskReply`] matching that request.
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
    let (session_id, request_id) = supervisor.spawn_request(request);
    supervisor.recv_reply_for(session_id, request_id).await
  }
}

struct InFlightCancelGuard<'a, M> {
  actor: Option<&'a mut PersistentActor<M>>,
  session_id: u64,
  batch_id: u64,
}

impl<'a, M> InFlightCancelGuard<'a, M> {
  fn new(actor: &'a mut PersistentActor<M>, session_id: u64, batch_id: u64) -> Self {
    Self { actor: Some(actor), session_id, batch_id }
  }

  fn disarm(mut self) -> &'a mut PersistentActor<M> {
    self.actor.take().expect("in-flight cancel guard already disarmed")
  }

  fn interrupt<E>(self, cause: E) -> BundleError<M, E> {
    let (session_id, batch_id) = (self.session_id, self.batch_id);
    BundleError::interrupt(self.disarm(), session_id, batch_id, cause)
  }
}

impl<M> Drop for InFlightCancelGuard<'_, M> {
  fn drop(&mut self) {
    if let Some(actor) = self.actor.take() {
      drop(actor.on_timeout(self.session_id, self.batch_id));
    }
  }
}

fn log_replay_issue_stderr(issue: &ReplayFilterIssue) {
  let level = if issue.is_error { "ERROR" } else { "WARN" };
  writeln!(io::stderr().lock(), "[{level}] fraktor-persistence: {issue}").unwrap_or(());
}

struct TokioRecoveryCtx<'a, M, R: PersistencePluginRegistry, F: FnMut(&ReplayFilterIssue)> {
  supervisor: &'a mut TokioTaskSupervisor<R>,
  config: &'a PersistenceConfig,
  actor: &'a mut PersistentActor<M>,
  outcomes: Vec<PersistenceOutcome<M>>,
  pending: VecDeque<PersistenceCommand>,
  on_replay_issue: F,
}

impl<M, R: PersistencePluginRegistry, F: FnMut(&ReplayFilterIssue)> TokioRecoveryCtx<'_, M, R, F> {
  async fn run(&mut self) -> Result<(), BundleError<M, TokioDriverError>> {
    while let Some(cmd) = self.pending.pop_front() {
      if let Err(error) = self.step(cmd).await {
        return Err(error.after(mem::take(&mut self.outcomes)));
      }
    }
    Ok(())
  }

  async fn step(&mut self, cmd: PersistenceCommand) -> Result<(), BundleError<M, TokioDriverError>> {
    match cmd {
      | PersistenceCommand::LoadSnapshot { session_id, batch_id, persistence_id, selection } => {
        self.step_load_snapshot(session_id, batch_id, persistence_id, selection).await
      },
      | PersistenceCommand::ReadHighestSequenceNr { session_id, batch_id, persistence_id, from_sequence_nr } => {
        self.step_read_highest(session_id, batch_id, persistence_id, from_sequence_nr).await
      },
      | PersistenceCommand::ReplayPage {
        session_id,
        batch_id,
        persistence_id,
        from_sequence_nr,
        to_sequence_nr,
        max,
      } => self.step_replay_page(session_id, batch_id, persistence_id, (from_sequence_nr, to_sequence_nr), max).await,
      | _ => Ok(()),
    }
  }

  async fn step_load_snapshot(
    &mut self,
    session_id: u64,
    batch_id: u64,
    persistence_id: String,
    selection: SnapshotSelection,
  ) -> Result<(), BundleError<M, TokioDriverError>> {
    let guard = InFlightCancelGuard::new(self.actor, session_id, batch_id);
    let request = TokioPersistenceRequest::LoadSnapshot {
      plugin_id: self.config.snapshot_plugin_id.clone(),
      persistence_id,
      selection,
    };
    let loaded = match self.supervisor.execute(request).await {
      | Some(TokioTaskReply { outcome: Ok(TokioPersistenceResponse::LoadSnapshot(res)), .. }) => res,
      | Some(TokioTaskReply { outcome: Err(cause), .. }) => return Err(guard.interrupt(cause)),
      | _ => return Err(guard.interrupt(TokioDriverError::RuntimeStopped)),
    };
    let actor = guard.disarm();
    let (out, next) = actor.on_snapshot_loaded(session_id, loaded);
    let offered = out.iter().any(|item| matches!(item, PersistenceOutcome::SnapshotOffer(_)));
    self.outcomes.extend(out);
    self.pending.extend(next);
    if offered {
      self.pending.extend(self.actor.accept_snapshot(true));
    }
    Ok(())
  }

  async fn step_read_highest(
    &mut self,
    session_id: u64,
    batch_id: u64,
    persistence_id: String,
    from_sequence_nr: u64,
  ) -> Result<(), BundleError<M, TokioDriverError>> {
    let guard = InFlightCancelGuard::new(self.actor, session_id, batch_id);
    let request = TokioPersistenceRequest::ReadHighestSequenceNr {
      plugin_id: self.config.journal_plugin_id.clone(),
      persistence_id,
      from_sequence_nr,
    };
    let highest = match self.supervisor.execute(request).await {
      | Some(TokioTaskReply { outcome: Ok(TokioPersistenceResponse::ReadHighestSequenceNr(res)), .. }) => res,
      | Some(TokioTaskReply { outcome: Err(cause), .. }) => return Err(guard.interrupt(cause)),
      | _ => return Err(guard.interrupt(TokioDriverError::RuntimeStopped)),
    };
    let actor = guard.disarm();
    let (out, next) = actor.on_highest_sequence_nr(session_id, highest);
    self.outcomes.extend(out);
    self.pending.extend(next);
    Ok(())
  }

  async fn step_replay_page(
    &mut self,
    session_id: u64,
    batch_id: u64,
    persistence_id: String,
    (from_sequence_nr, to_sequence_nr): (u64, u64),
    max: u64,
  ) -> Result<(), BundleError<M, TokioDriverError>> {
    let guard = InFlightCancelGuard::new(self.actor, session_id, batch_id);
    let request = TokioPersistenceRequest::ReplayMessages {
      plugin_id: self.config.journal_plugin_id.clone(),
      persistence_id,
      session_id,
      batch_id,
      from_sequence_nr,
      to_sequence_nr,
      max,
    };
    let page = match self.supervisor.execute(request).await {
      | Some(TokioTaskReply { outcome: Ok(TokioPersistenceResponse::ReplayMessages(res)), .. }) => res,
      | Some(TokioTaskReply { outcome: Err(cause), .. }) => return Err(guard.interrupt(cause)),
      | _ => return Err(guard.interrupt(TokioDriverError::RuntimeStopped)),
    };
    let actor = guard.disarm();
    let (out, next) = actor.on_replay_page(session_id, batch_id, page);
    for issue in actor.drain_replay_issues() {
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

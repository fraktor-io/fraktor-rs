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

//! Supervised `Send + 'static` Tokio task dispatcher with single-delivery and restart fencing.

use std::{
  collections::{BTreeMap, VecDeque},
  mem,
  sync::Arc,
  time::Duration,
};

use fraktor_persistence_kernel::{resolve_durable_state_store, resolve_journal, resolve_snapshot_store};
use fraktor_persistence_port::{
  durable_state::DurableStateRecord,
  journal::{JournalWriteBatch, ReplayFailure, ReplayRead},
  snapshot::{SnapshotRecord, SnapshotSelection},
  PersistencePluginId, PersistencePluginRegistry,
};
use tokio::{
  select, spawn,
  sync::{mpsc, watch, Mutex},
  task::{JoinError, JoinHandle},
  time::sleep,
};

use crate::driver::{TokioDriver, TokioDriverError, TokioDriverShutdown};

use super::{pending_reply::PendingReply, TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskReply};

#[cfg(test)]
#[path = "tokio_task_supervisor_test.rs"]
mod tests;

struct SupervisedTaskContext<R> {
  registry: Arc<Mutex<R>>,
  request: TokioPersistenceRequest,
  shutdown: TokioDriverShutdown,
  cancel_rx: watch::Receiver<bool>,
  timeout: Option<Duration>,
  reply: PendingReply,
}

/// Supervises spawned `Send + 'static` Tokio tasks that own the plugin registry handle,
/// request, and reply destination.
///
/// Each spawned task resolves and awaits borrowed plugin operations inside its own task frame.
/// Supervision guarantees exactly one terminal [`TokioTaskReply`] across completion, cancellation,
/// panic, timeout, and shutdown, while [`Self::restart`] fences stale replies from older sessions.
///
/// This also holds when the Tokio runtime of a task stops. The request then ends with
/// [`TokioDriverError::RuntimeStopped`], and the result of a write is unknown.
pub struct TokioTaskSupervisor<R: PersistencePluginRegistry> {
  registry: Arc<Mutex<R>>,
  driver: TokioDriver,
  session_id: u64,
  next_request_id: u64,
  in_flight: BTreeMap<u64, watch::Sender<bool>>,
  buffered_replies: VecDeque<TokioTaskReply>,
  reply_tx: mpsc::UnboundedSender<TokioTaskReply>,
  reply_rx: mpsc::UnboundedReceiver<TokioTaskReply>,
}

impl<R: PersistencePluginRegistry> Drop for TokioTaskSupervisor<R> {
  fn drop(&mut self) {
    for cancel_tx in self.in_flight.values() {
      cancel_tx.send_replace(true);
    }
  }
}

impl<R: PersistencePluginRegistry> TokioTaskSupervisor<R> {
  /// Creates a new supervisor owning `registry` behind an async lock and using `driver` settings.
  #[must_use]
  pub fn new(registry: R, driver: TokioDriver) -> Self {
    let (reply_tx, reply_rx) = mpsc::unbounded_channel();
    Self {
      registry: Arc::new(Mutex::new(registry)),
      driver,
      session_id: 1,
      next_request_id: 1,
      in_flight: BTreeMap::new(),
      buffered_replies: VecDeque::new(),
      reply_tx,
      reply_rx,
    }
  }

  /// Returns the active session identifier used to fence stale replies after restart.
  #[must_use]
  pub const fn session_id(&self) -> u64 {
    self.session_id
  }

  /// Returns the number of currently tracked in-flight tasks in the active session.
  #[must_use]
  pub fn in_flight_count(&self) -> usize {
    self.in_flight.len()
  }

  /// Returns the [`TokioDriver`] configuration bound to this supervisor.
  #[must_use]
  pub const fn driver(&self) -> &TokioDriver {
    &self.driver
  }

  /// Spawns a supervised `Send + 'static` task for `request` using this supervisor's default timeout.
  ///
  /// Returns `(session_id, request_id)` identifying the spawned attempt.
  pub fn spawn_request(&mut self, request: TokioPersistenceRequest) -> (u64, u64) {
    self.spawn_internal(request, self.driver.timeout())
  }

  /// Spawns a supervised `Send + 'static` task for `request` with an explicit `timeout` override.
  ///
  /// Returns `(session_id, request_id)` identifying the spawned attempt.
  pub fn spawn_request_with_timeout(&mut self, request: TokioPersistenceRequest, timeout: Duration) -> (u64, u64) {
    self.spawn_internal(request, Some(timeout))
  }

  /// Requests cooperative cancellation of an in-flight task by `request_id`.
  ///
  /// Returns `true` if `request_id` was active in the current session.
  pub fn cancel(&self, request_id: u64) -> bool {
    let Some(cancel_tx) = self.in_flight.get(&request_id) else {
      return false;
    };
    cancel_tx.send_replace(true);
    true
  }

  /// Advances to a new session, cancels all active tasks from the prior session, and fences
  /// any late replies belonging to earlier sessions.
  pub fn restart(&mut self) -> u64 {
    self.session_id = self.session_id.saturating_add(1);
    let active = mem::take(&mut self.in_flight);
    for cancel_tx in active.into_values() {
      cancel_tx.send_replace(true);
    }
    self.session_id
  }

  /// Receives the next raw [`TokioTaskReply`] without session filtering.
  ///
  /// Callers may pass the reply to [`Self::accept_reply`] to verify stale-session and
  /// duplicate-completion fencing explicitly.
  pub async fn recv_raw(&mut self) -> Option<TokioTaskReply> {
    if let Some(buffered) = self.buffered_replies.pop_front() {
      return Some(buffered);
    }
    self.reply_rx.recv().await
  }

  /// Validates `reply` against the active session and in-flight table.
  ///
  /// Returns `Some(reply)` at most once per active `(session_id, request_id)` and `None` for
  /// stale post-restart replies or duplicate completions.
  pub fn accept_reply(&mut self, reply: TokioTaskReply) -> Option<TokioTaskReply> {
    if reply.session_id != self.session_id {
      return None;
    }
    self.in_flight.remove(&reply.request_id)?;
    Some(reply)
  }

  /// Awaits the next valid [`TokioTaskReply`] for the active session, discarding stale replies.
  pub async fn recv_reply(&mut self) -> Option<TokioTaskReply> {
    while let Some(raw) = self.recv_raw().await {
      if let Some(accepted) = self.accept_reply(raw) {
        return Some(accepted);
      }
    }
    None
  }

  /// Awaits the [`TokioTaskReply`] matching `(session_id, request_id)` in the active session,
  /// buffering unrelated replies from the active session for subsequent receives.
  pub async fn recv_reply_for(&mut self, session_id: u64, request_id: u64) -> Option<TokioTaskReply> {
    if session_id != self.session_id || !self.in_flight.contains_key(&request_id) {
      return None;
    }
    if let Some(pos) =
      self.buffered_replies.iter().position(|reply| reply.session_id == session_id && reply.request_id == request_id)
    {
      if let Some(reply) = self.buffered_replies.remove(pos) {
        return self.accept_reply(reply);
      }
    }
    while let Some(raw) = self.reply_rx.recv().await {
      if raw.session_id == session_id && raw.request_id == request_id {
        return self.accept_reply(raw);
      }
      if raw.session_id == self.session_id {
        self.buffered_replies.push_back(raw);
      }
    }
    None
  }

  fn spawn_internal(&mut self, request: TokioPersistenceRequest, timeout: Option<Duration>) -> (u64, u64) {
    let session_id = self.session_id;
    let request_id = self.next_request_id;
    self.next_request_id = self.next_request_id.saturating_add(1);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    self.in_flight.insert(request_id, cancel_tx);

    let ctx = SupervisedTaskContext {
      registry: Arc::clone(&self.registry),
      request,
      shutdown: self.driver.shutdown_handle().clone(),
      cancel_rx,
      timeout,
      reply: PendingReply::new(session_id, request_id, self.reply_tx.clone()),
    };
    drop(spawn(supervise_task(ctx)));
    (session_id, request_id)
  }
}

async fn supervise_task<R: PersistencePluginRegistry>(mut ctx: SupervisedTaskContext<R>) {
  let outcome = if ctx.shutdown.is_triggered() {
    Err(TokioDriverError::Shutdown)
  } else if *ctx.cancel_rx.borrow() {
    Err(TokioDriverError::Cancelled)
  } else {
    let worker = spawn(execute_request(ctx.registry, ctx.request));
    await_supervised(worker, &ctx.shutdown, &mut ctx.cancel_rx, ctx.timeout).await
  };
  ctx.reply.send(outcome);
}

async fn await_supervised(
  mut worker: JoinHandle<TokioPersistenceResponse>,
  shutdown: &TokioDriverShutdown,
  cancel_rx: &mut watch::Receiver<bool>,
  timeout: Option<Duration>,
) -> Result<TokioPersistenceResponse, TokioDriverError> {
  let wait_cancel = async {
    drop(cancel_rx.wait_for(|cancelled| *cancelled).await);
  };
  match timeout {
    | Some(limit) => select! {
      biased;
      () = shutdown.wait_triggered() => {
        worker.abort();
        Err(TokioDriverError::Shutdown)
      },
      () = wait_cancel => {
        worker.abort();
        Err(TokioDriverError::Cancelled)
      },
      joined = &mut worker => map_join_result(joined),
      () = sleep(limit) => {
        worker.abort();
        Err(TokioDriverError::TimedOut)
      },
    },
    | None => select! {
      biased;
      () = shutdown.wait_triggered() => {
        worker.abort();
        Err(TokioDriverError::Shutdown)
      },
      () = wait_cancel => {
        worker.abort();
        Err(TokioDriverError::Cancelled)
      },
      joined = &mut worker => map_join_result(joined),
    },
  }
}

fn map_join_result(
  joined: Result<TokioPersistenceResponse, JoinError>,
) -> Result<TokioPersistenceResponse, TokioDriverError> {
  match joined {
    | Ok(response) => Ok(response),
    | Err(err) if err.is_panic() => Err(TokioDriverError::Panicked),
    // Nothing aborts a task that is still awaited, except a runtime that stops.
    | Err(_) => Err(TokioDriverError::RuntimeStopped),
  }
}

async fn execute_request<R: PersistencePluginRegistry>(
  registry: Arc<Mutex<R>>,
  request: TokioPersistenceRequest,
) -> TokioPersistenceResponse {
  let mut guard = registry.lock().await;
  match request {
    | TokioPersistenceRequest::WriteMessages { plugin_id, batches } => {
      exec_write(&mut *guard, plugin_id.as_ref(), batches).await
    },
    | TokioPersistenceRequest::ReplayMessages {
      plugin_id,
      persistence_id,
      session_id,
      batch_id,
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
      exec_replay(&mut *guard, plugin_id.as_ref(), read).await
    },
    | TokioPersistenceRequest::DeleteMessagesTo { plugin_id, persistence_id, to_sequence_nr } => {
      exec_delete_messages(&mut *guard, plugin_id.as_ref(), &persistence_id, to_sequence_nr).await
    },
    | TokioPersistenceRequest::ReadHighestSequenceNr { plugin_id, persistence_id, from_sequence_nr } => {
      exec_read_highest(&mut *guard, plugin_id.as_ref(), &persistence_id, from_sequence_nr).await
    },
    | TokioPersistenceRequest::LoadSnapshot { plugin_id, persistence_id, selection } => {
      exec_load_snapshot(&mut *guard, plugin_id.as_ref(), &persistence_id, selection).await
    },
    | TokioPersistenceRequest::SaveSnapshot { plugin_id, snapshot } => {
      exec_save_snapshot(&mut *guard, plugin_id.as_ref(), snapshot).await
    },
    | TokioPersistenceRequest::DeleteSnapshot { plugin_id, persistence_id, sequence_nr, timestamp_millis } => {
      exec_delete_snapshot(&mut *guard, plugin_id.as_ref(), &persistence_id, sequence_nr, timestamp_millis).await
    },
    | TokioPersistenceRequest::DeleteSnapshots { plugin_id, persistence_id, selection } => {
      exec_delete_snapshots(&mut *guard, plugin_id.as_ref(), &persistence_id, selection).await
    },
    | TokioPersistenceRequest::GetObject { plugin_id, persistence_id } => {
      exec_get_object(&mut *guard, plugin_id.as_ref(), &persistence_id).await
    },
    | TokioPersistenceRequest::UpsertObject { plugin_id, record } => {
      exec_upsert_object(&mut *guard, plugin_id.as_ref(), record).await
    },
    | TokioPersistenceRequest::DeleteObject { plugin_id, persistence_id, expected_revision } => {
      exec_delete_object(&mut *guard, plugin_id.as_ref(), &persistence_id, expected_revision).await
    },
  }
}

async fn exec_write<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  batches: Vec<JournalWriteBatch>,
) -> TokioPersistenceResponse {
  match resolve_journal(registry, plugin_id) {
    | Ok(journal) => TokioPersistenceResponse::WriteMessages(journal.write_messages_erased(batches).await),
    | Err(err) => TokioPersistenceResponse::WriteMessages(Err(err)),
  }
}

async fn exec_replay<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  read: ReplayRead<'_>,
) -> TokioPersistenceResponse {
  match resolve_journal(registry, plugin_id) {
    | Ok(journal) => TokioPersistenceResponse::ReplayMessages(journal.replay_messages_erased(read).await),
    | Err(err) => TokioPersistenceResponse::ReplayMessages(Err(ReplayFailure { prefix: Vec::new(), cause: err })),
  }
}

async fn exec_delete_messages<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  persistence_id: &str,
  to_sequence_nr: u64,
) -> TokioPersistenceResponse {
  match resolve_journal(registry, plugin_id) {
    | Ok(journal) => TokioPersistenceResponse::DeleteMessagesTo(
      journal.delete_messages_to_erased(persistence_id, to_sequence_nr).await,
    ),
    | Err(err) => TokioPersistenceResponse::DeleteMessagesTo(Err(err)),
  }
}

async fn exec_read_highest<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  persistence_id: &str,
  from_sequence_nr: u64,
) -> TokioPersistenceResponse {
  match resolve_journal(registry, plugin_id) {
    | Ok(journal) => TokioPersistenceResponse::ReadHighestSequenceNr(
      journal.read_highest_sequence_nr_erased(persistence_id, from_sequence_nr).await,
    ),
    | Err(err) => TokioPersistenceResponse::ReadHighestSequenceNr(Err(err)),
  }
}

async fn exec_load_snapshot<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  persistence_id: &str,
  selection: SnapshotSelection,
) -> TokioPersistenceResponse {
  match resolve_snapshot_store(registry, plugin_id) {
    | Ok(store) => TokioPersistenceResponse::LoadSnapshot(store.load_snapshot_erased(persistence_id, selection).await),
    | Err(err) => TokioPersistenceResponse::LoadSnapshot(Err(err)),
  }
}

async fn exec_save_snapshot<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  snapshot: SnapshotRecord,
) -> TokioPersistenceResponse {
  match resolve_snapshot_store(registry, plugin_id) {
    | Ok(store) => TokioPersistenceResponse::SaveSnapshot(store.save_snapshot_erased(snapshot).await),
    | Err(err) => TokioPersistenceResponse::SaveSnapshot(Err(err)),
  }
}

async fn exec_delete_snapshot<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  persistence_id: &str,
  sequence_nr: u64,
  timestamp_millis: Option<u64>,
) -> TokioPersistenceResponse {
  match resolve_snapshot_store(registry, plugin_id) {
    | Ok(store) => TokioPersistenceResponse::DeleteSnapshot(
      store.delete_snapshot_erased(persistence_id, sequence_nr, timestamp_millis).await,
    ),
    | Err(err) => TokioPersistenceResponse::DeleteSnapshot(Err(err)),
  }
}

async fn exec_delete_snapshots<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  persistence_id: &str,
  selection: SnapshotSelection,
) -> TokioPersistenceResponse {
  match resolve_snapshot_store(registry, plugin_id) {
    | Ok(store) => {
      TokioPersistenceResponse::DeleteSnapshots(store.delete_snapshots_erased(persistence_id, selection).await)
    },
    | Err(err) => TokioPersistenceResponse::DeleteSnapshots(Err(err)),
  }
}

async fn exec_get_object<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  persistence_id: &str,
) -> TokioPersistenceResponse {
  match resolve_durable_state_store(registry, plugin_id) {
    | Ok(store) => TokioPersistenceResponse::GetObject(store.get_object_erased(persistence_id).await),
    | Err(err) => TokioPersistenceResponse::GetObject(Err(err)),
  }
}

async fn exec_upsert_object<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  record: DurableStateRecord,
) -> TokioPersistenceResponse {
  match resolve_durable_state_store(registry, plugin_id) {
    | Ok(store) => TokioPersistenceResponse::UpsertObject(store.upsert_object_erased(record).await),
    | Err(err) => TokioPersistenceResponse::UpsertObject(Err(err)),
  }
}

async fn exec_delete_object<R: PersistencePluginRegistry>(
  registry: &mut R,
  plugin_id: Option<&PersistencePluginId>,
  persistence_id: &str,
  expected_revision: Option<u64>,
) -> TokioPersistenceResponse {
  match resolve_durable_state_store(registry, plugin_id) {
    | Ok(store) => {
      TokioPersistenceResponse::DeleteObject(store.delete_object_erased(persistence_id, expected_revision).await)
    },
    | Err(err) => TokioPersistenceResponse::DeleteObject(Err(err)),
  }
}

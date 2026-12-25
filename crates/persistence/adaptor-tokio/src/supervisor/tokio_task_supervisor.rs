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
  collections::{BTreeMap, BTreeSet, VecDeque},
  future::pending,
  mem,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_persistence_kernel::{
  replay::{collect_replay_with_progress, ReplayFailure},
  resolve_durable_state_store, resolve_journal, resolve_snapshot_store, OperationTimeout, OperationTimeouts,
};
use fraktor_persistence_port::{
  durable_state::DurableStateRecord,
  journal::JournalWriteBatch,
  snapshot::{SnapshotRecord, SnapshotSelection},
  PersistencePluginId, PersistencePluginRegistry,
};
use tokio::{
  select, spawn,
  sync::{mpsc, watch},
  time::{sleep, sleep_until, Instant},
};

use crate::driver::{TokioDriver, TokioDriverError, TokioDriverShutdown};

use super::{
  pending_reply::{EndedCall, PendingReply},
  plugin_mailbox::{start_now, PluginAnswer, PluginMailbox},
  TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskReply,
};

#[cfg(test)]
#[path = "tokio_task_supervisor_test.rs"]
mod tests;

struct AbandonGuard {
  request_id: u64,
  cancel_tx: Option<watch::Sender<bool>>,
  abandoned_tx: mpsc::UnboundedSender<u64>,
}

impl Drop for AbandonGuard {
  fn drop(&mut self) {
    if let Some(cancel_tx) = self.cancel_tx.take() {
      cancel_tx.send_replace(true);
      self.abandoned_tx.send(self.request_id).ok();
    }
  }
}

struct SupervisedTaskContext {
  /// `None` when the driver was shut down before the request.
  answer: Option<PluginAnswer>,
  shutdown: TokioDriverShutdown,
  cancel_rx: watch::Receiver<bool>,
  limits: Limits,
  reply: PendingReply,
}

/// The two limits of a request. The one that ends first fails it.
struct Limits {
  /// Starts when the plugin receives the call.
  call: Option<Duration>,
  requested: Instant,
  /// Starts at `requested`. For replay requests, acts as a repeating interval timer reset on each
  /// replayed event (`Eventsourced.scala:758-763, 810-821`).
  recovery: Option<Duration>,
  /// Set to `true` whenever a replayed event arrives during the current recovery interval.
  replay_progress: Option<Arc<AtomicBool>>,
}

impl Limits {
  fn new(request: &TokioPersistenceRequest, timeouts: &OperationTimeouts) -> Self {
    let replay_progress =
      matches!(request, TokioPersistenceRequest::ReplayMessages { .. }).then(|| Arc::new(AtomicBool::new(false)));
    Self {
      call: request.call_limit(timeouts),
      requested: Instant::now(),
      recovery: request.recovery_limit(timeouts),
      replay_progress,
    }
  }
}

/// The kind and the identifier of a plugin.
type PluginKey = (&'static str, Option<PersistencePluginId>);

/// Supervises spawned `Send + 'static` Tokio tasks that own the plugin registry handle,
/// request, and reply destination.
///
/// The calls share the registry, so a call starts without waiting for another call to end.
/// By default the replies to the writes of one journal plugin still arrive in request order,
/// see [`Self::with_write_response_global_order`].
///
/// As in Pekko, the calls to one plugin start in request order, so a recovery reads after the store
/// has every earlier write. The calls to a durable state store do not wait for each other.
/// Every call has the time limit of Pekko by default, see [`OperationTimeouts`]. The limit counts from the moment when
/// the plugin receives the call. The limit of a recovery step counts from its request, so there the time behind other
/// calls also counts. The Tokio runtime of the calls must have its timer enabled.
/// The reply to a call that is cancelled or exceeds its limit arrives at once.
/// The call itself goes on, and its late result is dropped, so such a write can still be stored.
///
/// As in Pekko, the end of a save or of a deletion of snapshots is a message to the snapshot store, also when the call
/// exceeds its limit. So its reply arrives after the store has taken the calls that it got before. A cancellation does
/// not wait for that.
///
/// A plugin can block its thread in the first poll of a call. This poll runs on the threads that the runtime has for
/// such work, so it delays only the later messages to the same plugin: the start of its calls, and the end of a save or
/// of a deletion of snapshots. A journal or a snapshot store blocks one
/// of these threads at most, and a durable state store blocks one for each such call. The application sets their number
/// with `max_blocking_threads` of the runtime builder. The later polls run on the workers of the runtime and must not
/// block. A runtime with a single thread also runs the first polls on that thread, so there everything waits for a
/// plugin that blocks.
///
/// When the save of a snapshot fails or exceeds its limit, the supervisor deletes every snapshot with that sequence
/// number, as in Pekko. The deletion has no reply. A store that finishes such a save later still keeps the snapshot.
///
/// When the Tokio runtime of the calls stops, every open call ends with
/// [`TokioDriverError::RuntimeStopped`]. The result of such a write is unknown.
pub struct TokioTaskSupervisor<R: PersistencePluginRegistry> {
  registry: Arc<R>,
  driver: TokioDriver,
  timeouts: OperationTimeouts,
  session_id: u64,
  next_request_id: u64,
  in_flight: BTreeMap<u64, watch::Sender<bool>>,
  mailboxes: BTreeMap<PluginKey, PluginMailbox>,
  buffered_replies: VecDeque<TokioTaskReply>,
  write_response_global_order: bool,
  /// The writes of each journal plugin whose replies wait for their turn, by request ID.
  ordered_writes: BTreeMap<PersistencePluginId, BTreeMap<u64, Option<TokioTaskReply>>>,
  reply_tx: mpsc::UnboundedSender<EndedCall>,
  reply_rx: mpsc::UnboundedReceiver<EndedCall>,
  abandoned_tx: mpsc::UnboundedSender<u64>,
  abandoned_rx: mpsc::UnboundedReceiver<u64>,
  abandoned: BTreeSet<u64>,
}

impl<R: PersistencePluginRegistry> Drop for TokioTaskSupervisor<R> {
  fn drop(&mut self) {
    for cancel_tx in self.in_flight.values() {
      cancel_tx.send_replace(true);
    }
  }
}

impl<R: PersistencePluginRegistry> TokioTaskSupervisor<R> {
  /// Creates a new supervisor sharing `registry` with its tasks and using `driver` settings.
  #[must_use]
  pub fn new(registry: R, driver: TokioDriver) -> Self {
    let (reply_tx, reply_rx) = mpsc::unbounded_channel();
    let (abandoned_tx, abandoned_rx) = mpsc::unbounded_channel();
    Self {
      registry: Arc::new(registry),
      driver,
      timeouts: OperationTimeouts::default(),
      session_id: 1,
      next_request_id: 1,
      in_flight: BTreeMap::new(),
      mailboxes: BTreeMap::new(),
      buffered_replies: VecDeque::new(),
      write_response_global_order: true,
      ordered_writes: BTreeMap::new(),
      reply_tx,
      reply_rx,
      abandoned_tx,
      abandoned_rx,
      abandoned: BTreeSet::new(),
    }
  }

  /// Replaces the time limit of each kind of storage call, which is [`OperationTimeouts::default`] otherwise.
  ///
  /// A driver with a timeout of its own ([`TokioDriver::with_timeout`]) applies that timeout to every call instead.
  #[must_use]
  pub const fn with_timeouts(mut self, timeouts: OperationTimeouts) -> Self {
    self.timeouts = timeouts;
    self
  }

  /// Sets whether the replies to the writes of one journal plugin arrive in the order of the requests.
  ///
  /// This is `write-response-global-order` of Pekko, which is on by default. A slow write then
  /// holds back the replies to later writes, also those of other persistence IDs. When it is off,
  /// each reply arrives as soon as its write ends.
  #[must_use]
  pub const fn with_write_response_global_order(mut self, enabled: bool) -> Self {
    self.write_response_global_order = enabled;
    self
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

  /// Returns the effective [`OperationTimeouts`] applied to requests spawned on this supervisor.
  #[must_use]
  pub const fn timeouts(&self) -> OperationTimeouts {
    match self.driver.timeout() {
      | Some(limit) => uniform(limit),
      | None => self.timeouts,
    }
  }

  /// Returns a shared reference to the owned plugin registry.
  #[must_use]
  pub fn registry(&self) -> &R {
    self.registry.as_ref()
  }

  /// Spawns `request` and awaits its reply, cancelling the supervised waiter if the returned future
  /// is dropped while letting the store's own future continue to completion inside its plugin
  /// mailbox (`CircuitBreaker.scala:804-857`, `AsyncWriteJournal.scala:86-99`).
  pub async fn execute(&mut self, request: TokioPersistenceRequest) -> Option<TokioTaskReply> {
    let (session_id, request_id) = self.spawn_request(request);
    let cancel_tx = self.in_flight.get(&request_id).cloned();
    let mut guard = AbandonGuard { request_id, cancel_tx, abandoned_tx: self.abandoned_tx.clone() };
    let reply = self.recv_reply_for(session_id, request_id).await;
    guard.cancel_tx = None;
    reply
  }

  /// Spawns a supervised `Send + 'static` task for `request` with the timeout of this supervisor's driver, or
  /// else with the limit for its kind of call (see [`Self::with_timeouts`]).
  ///
  /// Returns `(session_id, request_id)` identifying the spawned attempt.
  pub fn spawn_request(&mut self, request: TokioPersistenceRequest) -> (u64, u64) {
    let timeouts = self.driver.timeout().map_or(self.timeouts, uniform);
    self.spawn_internal(request, &timeouts)
  }

  /// Spawns a supervised `Send + 'static` task for `request` with an explicit `timeout` override.
  ///
  /// The timeout replaces both the limit of the call and the one of its recovery step.
  ///
  /// Returns `(session_id, request_id)` identifying the spawned attempt.
  pub fn spawn_request_with_timeout(&mut self, request: TokioPersistenceRequest, timeout: Duration) -> (u64, u64) {
    self.spawn_internal(request, &uniform(timeout))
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
    loop {
      if let Some(reply) = self.buffered_replies.pop_front() {
        return Some(reply);
      }
      let ended = self.reply_rx.recv().await?;
      self.buffer(ended);
    }
  }

  /// Buffers the reply of `ended`. The reply to an ordered write waits until each earlier write has ended,
  /// like in the resequencer of a Pekko journal.
  fn buffer(&mut self, ended: EndedCall) {
    self.drain_abandoned();
    let writes = ended.ordered_by.as_ref().and_then(|journal| self.ordered_writes.get_mut(journal));
    let Some(writes) = writes else {
      if !self.abandoned.remove(&ended.reply.request_id) {
        self.buffered_replies.push_back(ended.reply);
      }
      return;
    };
    writes.insert(ended.reply.request_id, Some(ended.reply));
    while let Some(reply) = writes.first_entry().and_then(|mut first| first.get_mut().take()) {
      writes.pop_first();
      if !self.abandoned.remove(&reply.request_id) {
        self.buffered_replies.push_back(reply);
      }
    }
  }

  fn drain_abandoned(&mut self) {
    while let Ok(request_id) = self.abandoned_rx.try_recv() {
      self.in_flight.remove(&request_id);
      self.abandoned.insert(request_id);
    }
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
    self.buffered_replies.retain(|reply| reply.session_id == session_id);
    let mut searched = 0;
    loop {
      let position = self.buffered_replies.iter().skip(searched).position(|reply| reply.request_id == request_id);
      if let Some(position) = position {
        let reply = self.buffered_replies.remove(searched + position)?;
        return self.accept_reply(reply);
      }
      searched = self.buffered_replies.len();
      let ended = self.reply_rx.recv().await?;
      self.buffer(ended);
    }
  }

  fn spawn_internal(&mut self, request: TokioPersistenceRequest, timeouts: &OperationTimeouts) -> (u64, u64) {
    self.drain_abandoned();
    let session_id = self.session_id;
    let request_id = self.next_request_id;
    self.next_request_id = self.next_request_id.saturating_add(1);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    self.in_flight.insert(request_id, cancel_tx);

    let ordered_by = self.ordered_by(&request);
    if let Some(journal) = &ordered_by {
      self.ordered_writes.entry(journal.clone()).or_default().insert(request_id, None);
    }
    let reply = PendingReply::new(session_id, request_id, ordered_by, self.reply_tx.clone());
    let mut limits = Limits::new(&request, timeouts);
    let shutdown = self.driver.shutdown_handle().clone();
    let answer = (!shutdown.is_triggered()).then(|| self.send(request, &mut limits));
    let ctx = SupervisedTaskContext { answer, shutdown, cancel_rx, limits, reply };
    drop(spawn(supervise_task(ctx)));
    (session_id, request_id)
  }

  /// The journal plugin whose earlier writes hold back the reply to `request`.
  fn ordered_by(&self, request: &TokioPersistenceRequest) -> Option<PersistencePluginId> {
    let is_ordered =
      self.write_response_global_order && matches!(request, TokioPersistenceRequest::WriteMessages { .. });
    let (_, plugin_id) = is_ordered.then(|| self.plugin_key(request)).flatten()?;
    plugin_id
  }

  fn send(&mut self, request: TokioPersistenceRequest, limits: &mut Limits) -> PluginAnswer {
    let replay_progress = limits.replay_progress.clone();
    let Some(key) = self.plugin_key(&request) else {
      // Pekko calls a durable state store without a plugin actor in between.
      return start_now(execute_request(Arc::clone(&self.registry), request, replay_progress));
    };
    let mailbox = self.mailboxes.entry(key).or_insert_with(PluginMailbox::open);
    if !mailbox.is_open() {
      *mailbox = PluginMailbox::open();
    }
    let ends_in_mailbox = matches!(
      request,
      TokioPersistenceRequest::SaveSnapshot { .. }
        | TokioPersistenceRequest::DeleteSnapshot { .. }
        | TokioPersistenceRequest::DeleteSnapshots { .. }
    );
    let deletion = deletion_after_failed_save(&request);
    let call = execute_request(Arc::clone(&self.registry), request, replay_progress);
    if !ends_in_mailbox {
      return mailbox.send(call);
    }
    // The plugin watches this limit itself.
    let deletion = deletion.map(|deletion| execute_request(Arc::clone(&self.registry), deletion, None));
    mailbox.send_and_end_here(call, limits.call.take(), deletion)
  }

  /// The plugin whose mailbox orders `request`, or `None` for a durable state store.
  fn plugin_key(&self, request: &TokioPersistenceRequest) -> Option<PluginKey> {
    let (kind, plugin_id, default) = match request {
      | TokioPersistenceRequest::WriteMessages { plugin_id, .. }
      | TokioPersistenceRequest::ReplayMessages { plugin_id, .. }
      | TokioPersistenceRequest::DeleteMessagesTo { plugin_id, .. }
      | TokioPersistenceRequest::ReadHighestSequenceNr { plugin_id, .. } => {
        ("journal", plugin_id, self.registry.default_journal_id())
      },
      | TokioPersistenceRequest::LoadSnapshot { plugin_id, .. }
      | TokioPersistenceRequest::SaveSnapshot { plugin_id, .. }
      | TokioPersistenceRequest::DeleteSnapshot { plugin_id, .. }
      | TokioPersistenceRequest::DeleteSnapshots { plugin_id, .. } => {
        ("snapshot-store", plugin_id, self.registry.default_snapshot_store_id())
      },
      | TokioPersistenceRequest::GetObject { .. }
      | TokioPersistenceRequest::UpsertObject { .. }
      | TokioPersistenceRequest::DeleteObject { .. } => return None,
    };
    Some((kind, plugin_id.as_ref().or(default).cloned()))
  }
}

/// The deletion that follows when `request` is a save and fails.
///
/// It has no timestamp, so it takes every snapshot with the sequence number (`LocalSnapshotStore.scala:209-213`).
fn deletion_after_failed_save(request: &TokioPersistenceRequest) -> Option<TokioPersistenceRequest> {
  let TokioPersistenceRequest::SaveSnapshot { plugin_id, snapshot } = request else {
    return None;
  };
  Some(TokioPersistenceRequest::DeleteSnapshot {
    plugin_id: plugin_id.clone(),
    persistence_id: snapshot.persistence_id.clone(),
    sequence_nr: snapshot.sequence_nr,
    timestamp_millis: None,
  })
}

const fn uniform(limit: Duration) -> OperationTimeouts {
  OperationTimeouts::uniform(OperationTimeout::After(limit))
}

async fn supervise_task(mut ctx: SupervisedTaskContext) {
  let outcome = match ctx.answer {
    | Some(answer) => await_supervised(answer, &ctx.shutdown, &mut ctx.cancel_rx, &ctx.limits).await,
    | None => Err(TokioDriverError::Shutdown),
  };
  ctx.reply.send(outcome);
}

async fn await_supervised(
  answer: PluginAnswer,
  shutdown: &TokioDriverShutdown,
  cancel_rx: &mut watch::Receiver<bool>,
  limits: &Limits,
) -> Result<TokioPersistenceResponse, TokioDriverError> {
  let wait_cancel = async {
    drop(cancel_rx.wait_for(|cancelled| *cancelled).await);
  };
  let call_expired = async {
    match (limits.call, answer.started.await) {
      | (Some(limit), Ok(started)) => sleep(limit.saturating_sub(started.elapsed())).await,
      | _ => pending().await,
    }
  };
  let recovery_expired = async {
    match (limits.recovery, &limits.replay_progress) {
      | (Some(limit), Some(event_seen)) => {
        let mut next_tick = limits.requested + limit;
        loop {
          sleep_until(next_tick).await;
          if !event_seen.swap(false, Ordering::AcqRel) {
            break;
          }
          next_tick += limit;
        }
      },
      | (Some(limit), None) => sleep(limit.saturating_sub(limits.requested.elapsed())).await,
      | (None, _) => pending().await,
    }
  };
  select! {
    biased;
    () = shutdown.wait_triggered() => Err(TokioDriverError::Shutdown),
    () = wait_cancel => Err(TokioDriverError::Cancelled),
    answered = answer.response => answered.unwrap_or(Err(TokioDriverError::RuntimeStopped)),
    () = call_expired => Err(TokioDriverError::TimedOut),
    () = recovery_expired => Err(TokioDriverError::TimedOut),
  }
}

async fn execute_request<R: PersistencePluginRegistry>(
  registry: Arc<R>,
  request: TokioPersistenceRequest,
  replay_progress: Option<Arc<AtomicBool>>,
) -> TokioPersistenceResponse {
  let registry = registry.as_ref();
  match request {
    | TokioPersistenceRequest::WriteMessages { plugin_id, batches } => {
      exec_write(registry, plugin_id.as_ref(), batches).await
    },
    | TokioPersistenceRequest::ReplayMessages {
      plugin_id,
      persistence_id,
      from_sequence_nr,
      to_sequence_nr,
      max,
      ..
    } => {
      let result = match resolve_journal(registry, plugin_id.as_ref()) {
        | Ok(journal) => {
          collect_replay_with_progress(journal, &persistence_id, from_sequence_nr, to_sequence_nr, max, move || {
            if let Some(seen) = &replay_progress {
              seen.store(true, Ordering::Release);
            }
          })
          .await
        },
        | Err(cause) => Err(ReplayFailure { prefix: Vec::new(), cause }),
      };
      TokioPersistenceResponse::ReplayMessages(result)
    },
    | TokioPersistenceRequest::DeleteMessagesTo { plugin_id, persistence_id, to_sequence_nr } => {
      exec_delete_messages(registry, plugin_id.as_ref(), &persistence_id, to_sequence_nr).await
    },
    | TokioPersistenceRequest::ReadHighestSequenceNr { plugin_id, persistence_id, from_sequence_nr } => {
      exec_read_highest(registry, plugin_id.as_ref(), &persistence_id, from_sequence_nr).await
    },
    | TokioPersistenceRequest::LoadSnapshot { plugin_id, persistence_id, selection } => {
      exec_load_snapshot(registry, plugin_id.as_ref(), &persistence_id, selection).await
    },
    | TokioPersistenceRequest::SaveSnapshot { plugin_id, snapshot } => {
      exec_save_snapshot(registry, plugin_id.as_ref(), snapshot).await
    },
    | TokioPersistenceRequest::DeleteSnapshot { plugin_id, persistence_id, sequence_nr, timestamp_millis } => {
      exec_delete_snapshot(registry, plugin_id.as_ref(), &persistence_id, sequence_nr, timestamp_millis).await
    },
    | TokioPersistenceRequest::DeleteSnapshots { plugin_id, persistence_id, selection } => {
      exec_delete_snapshots(registry, plugin_id.as_ref(), &persistence_id, selection).await
    },
    | TokioPersistenceRequest::GetObject { plugin_id, persistence_id } => {
      exec_get_object(registry, plugin_id.as_ref(), &persistence_id).await
    },
    | TokioPersistenceRequest::UpsertObject { plugin_id, record } => {
      exec_upsert_object(registry, plugin_id.as_ref(), record).await
    },
    | TokioPersistenceRequest::DeleteObject { plugin_id, persistence_id, expected_revision } => {
      exec_delete_object(registry, plugin_id.as_ref(), &persistence_id, expected_revision).await
    },
  }
}

async fn exec_write<R: PersistencePluginRegistry>(
  registry: &R,
  plugin_id: Option<&PersistencePluginId>,
  batches: Vec<JournalWriteBatch>,
) -> TokioPersistenceResponse {
  match resolve_journal(registry, plugin_id) {
    | Ok(journal) => TokioPersistenceResponse::WriteMessages(journal.write_messages_erased(batches).await),
    | Err(err) => TokioPersistenceResponse::WriteMessages(Err(err)),
  }
}

async fn exec_delete_messages<R: PersistencePluginRegistry>(
  registry: &R,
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
  registry: &R,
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
  registry: &R,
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
  registry: &R,
  plugin_id: Option<&PersistencePluginId>,
  snapshot: SnapshotRecord,
) -> TokioPersistenceResponse {
  match resolve_snapshot_store(registry, plugin_id) {
    | Ok(store) => TokioPersistenceResponse::SaveSnapshot(store.save_snapshot_erased(snapshot).await),
    | Err(err) => TokioPersistenceResponse::SaveSnapshot(Err(err)),
  }
}

async fn exec_delete_snapshot<R: PersistencePluginRegistry>(
  registry: &R,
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
  registry: &R,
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
  registry: &R,
  plugin_id: Option<&PersistencePluginId>,
  persistence_id: &str,
) -> TokioPersistenceResponse {
  match resolve_durable_state_store(registry, plugin_id) {
    | Ok(store) => TokioPersistenceResponse::GetObject(store.get_object_erased(persistence_id).await),
    | Err(err) => TokioPersistenceResponse::GetObject(Err(err)),
  }
}

async fn exec_upsert_object<R: PersistencePluginRegistry>(
  registry: &R,
  plugin_id: Option<&PersistencePluginId>,
  record: DurableStateRecord,
) -> TokioPersistenceResponse {
  match resolve_durable_state_store(registry, plugin_id) {
    | Ok(store) => TokioPersistenceResponse::UpsertObject(store.upsert_object_erased(record).await),
    | Err(err) => TokioPersistenceResponse::UpsertObject(Err(err)),
  }
}

async fn exec_delete_object<R: PersistencePluginRegistry>(
  registry: &R,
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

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

//! End-to-end integration tests for the `fraktor-persistence` bundle wiring kernel + `std`
//! file plugins and `tokio` async plugins (#946).

use std::{
  env,
  fmt::Debug,
  fs,
  future::Future,
  path::{Path, PathBuf},
  pin::Pin,
  process,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Condvar, Mutex,
  },
  task::{Context, Poll},
  thread,
  time::Duration,
};

#[cfg(feature = "tokio")]
use fraktor_persistence::TokioPersistenceBundle;
use fraktor_persistence::{BundleError, StdPersistenceBundle};
use fraktor_persistence_adaptor_std::{
  driver::{DriverError, DriverShutdown, SyncDriver},
  StdPluginRegistry,
};
#[cfg(feature = "tokio")]
use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError, TokioDriverShutdown},
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse},
};
#[cfg(feature = "tokio")]
use fraktor_persistence_domain::journal_failure::PendingRestart;
use fraktor_persistence_domain::{
  effector::EffectorPhase,
  journal_failure::{JournalFailureBackoff, JournalFailurePolicy},
};
use fraktor_persistence_kernel::{
  durable_state::DurableStateOutcome,
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistenceOutcome, RestartError},
};
#[cfg(feature = "tokio")]
use fraktor_persistence_kernel::{OperationTimeout, OperationTimeouts};
use fraktor_persistence_port::{
  durable_state::DurableStateRecord,
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult, WriterUuid},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemorySnapshotStore},
};
#[cfg(feature = "tokio")]
use tokio::{
  task::yield_now,
  time::{sleep, timeout},
};

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-persist-bundle-{prefix}-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

struct SharedRegistry<R>(Arc<R>);

impl<R: PersistencePluginRegistry> PersistencePluginRegistry for SharedRegistry<R> {
  fn journal(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    self.0.journal(plugin_id)
  }

  fn snapshot_store(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    self.0.snapshot_store(plugin_id)
  }

  fn durable_state_store(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    self.0.durable_state_store(plugin_id)
  }

  fn read_journal(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    self.0.read_journal(plugin_id)
  }

  fn default_journal_id(&self) -> Option<&PersistencePluginId> {
    self.0.default_journal_id()
  }

  fn default_snapshot_store_id(&self) -> Option<&PersistencePluginId> {
    self.0.default_snapshot_store_id()
  }

  fn default_durable_state_store_id(&self) -> Option<&PersistencePluginId> {
    self.0.default_durable_state_store_id()
  }

  fn default_read_journal_id(&self) -> Option<&PersistencePluginId> {
    self.0.default_read_journal_id()
  }
}

fn plugin_id(raw: &str) -> PersistencePluginId {
  PersistencePluginId::new(raw).expect("valid plugin id")
}

fn event_rec(pid: &str, payload: &[u8]) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: 0,
    payload: payload.to_vec(),
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 100,
    tags: vec!["orders".into()],
    deleted: false,
  }
}

fn snapshot_rec(pid: &str, seq: u64, payload: &[u8]) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: seq * 100,
    payload: payload.to_vec(),
    serializer_id: 7,
    manifest: "snap".into(),
  }
}

fn state_rec(pid: &str, rev: u64, payload: &[u8]) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: pid.into(),
    revision: rev,
    payload: payload.to_vec(),
    serializer_id: 3,
    manifest: "state".into(),
    tag: "orders".into(),
    timestamp_millis: rev * 50,
  }
}

#[test]
fn std_persistence_bundle_wires_file_plugins_actor_recovery_and_durable_state() {
  let dir = TempDir::new("std-e2e");
  let (j_id, s_id, d_id) = (plugin_id("std.journal"), plugin_id("std.snapshot"), plugin_id("std.durable"));
  let default_driver = StdPersistenceBundle::sync_driver();
  assert!(!default_driver.shutdown_handle().is_triggered());
  let driver = StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_secs(5)));

  for pid in ["orders-1", "orders-2"] {
    let mut cfg = PersistenceConfig::new(pid.into());
    cfg.replay_page_size = 1;
    let reg =
      StdPersistenceBundle::file_plugin_registry(dir.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("reg");
    let sup = StdPersistenceBundle::task_supervisor(reg, driver.clone());
    let mut actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());

    let initial = StdPersistenceBundle::recover_actor(&sup, &cfg, &mut actor).expect("recover");
    assert_eq!(actor.phase(), EffectorPhase::Ready);
    assert!(matches!(initial.last(), Some(PersistenceOutcome::RecoveryCompleted { last_sequence_nr: 0, .. })));

    let p1 =
      StdPersistenceBundle::persist_events(&sup, &cfg, &mut actor, vec![event_rec(pid, b"e1"), event_rec(pid, b"e2")])
        .expect("driver")
        .expect("persist");
    assert_eq!((p1.outcomes.len(), p1.commands.len(), actor.last_sequence_nr()), (2, 0, 2));

    sup.save_snapshot(None, snapshot_rec(pid, 2, b"snap-2")).expect("driver").expect("save snapshot");
    let p2 = StdPersistenceBundle::persist_events(&sup, &cfg, &mut actor, vec![event_rec(pid, b"e3")])
      .expect("driver")
      .expect("persist 3");
    assert_eq!((p2.outcomes.len(), p2.commands.len(), actor.last_sequence_nr()), (1, 0, 3));

    // Reopen file plugins and recover a fresh actor from snapshot + tail replay.
    drop(sup);
    let reopened =
      StdPersistenceBundle::file_plugin_registry(dir.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("reopen");
    let reopened_sup = StdPersistenceBundle::task_supervisor(reopened, driver.clone());
    let mut restarted = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
    let recovered = StdPersistenceBundle::recover_actor(&reopened_sup, &cfg, &mut restarted).expect("recover");
    assert_eq!(restarted.phase(), EffectorPhase::Ready);
    assert_eq!(restarted.last_sequence_nr(), 3);
    assert!(recovered.iter().any(|o| matches!(o, PersistenceOutcome::SnapshotOffer(s) if s.sequence_nr == 2)));
    assert!(recovered
      .iter()
      .any(|o| matches!(o, PersistenceOutcome::RecoveredEvent(e) if e.sequence_nr == 3 && e.payload == b"e3")));

    // Durable state coordinator wired against the same std file plugin registry.
    let mut coord = StdPersistenceBundle::durable_state_coordinator(pid);
    let (inc, req, prepared) = coord.prepare_upsert(state_rec(pid, 1, b"s1")).expect("prepare upsert");
    let up_res = reopened_sup.upsert_object(None, prepared).expect("drive");
    assert!(matches!(coord.on_write_result(inc, req, up_res), DurableStateOutcome::Upserted { revision: 1, .. }));
    let mut coord2 = StdPersistenceBundle::durable_state_coordinator(pid);
    let (g_inc, g_req) = coord2.begin_get();
    let get_res = reopened_sup.get_object(None, pid).expect("drive");
    assert!(matches!(
      coord2.on_get_result(g_inc, g_req, get_res),
      DurableStateOutcome::Loaded { revision: 1, record: Some(_) }
    ));
  }
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_persistence_bundle_wires_std_file_and_tokio_async_plugins_end_to_end() {
  use fraktor_persistence_testkit::memory::{InMemoryDurableStateStore, InMemoryJournal, InMemorySnapshotStore};

  let default_driver = TokioPersistenceBundle::tokio_driver();
  assert!(!default_driver.shutdown_handle().is_triggered());
  let driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5)));
  let (j_id, s_id, d_id) = (plugin_id("tokio.journal"), plugin_id("tokio.snapshot"), plugin_id("tokio.durable"));

  for pid in ["async-1", "async-2"] {
    // 1. Async Tokio plugin registry wiring with TokioPersistenceBundle + TokioTaskSupervisor.
    let mut reg = TokioPersistenceBundle::plugin_registry();
    reg.register_journal(j_id.clone(), InMemoryJournal::new());
    reg.set_default_journal(j_id.clone());
    reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
    reg.set_default_snapshot_store(s_id.clone());
    reg.register_durable_state_store(d_id.clone(), InMemoryDurableStateStore::new());
    reg.set_default_durable_state_store(d_id.clone());

    let mut cfg = PersistenceConfig::new(pid.into());
    cfg.replay_page_size = 1;
    let mut sup = TokioPersistenceBundle::task_supervisor(reg, driver.clone());
    let mut actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
    let init_out = TokioPersistenceBundle::recover_actor(&mut sup, &cfg, &mut actor).await.expect("recover");
    assert_eq!(actor.phase(), EffectorPhase::Ready);
    assert!(matches!(init_out.last(), Some(PersistenceOutcome::RecoveryCompleted { last_sequence_nr: 0, .. })));

    let persisted = TokioPersistenceBundle::persist_events(
      &mut sup,
      &cfg,
      &mut actor,
      vec![event_rec(pid, b"t1"), event_rec(pid, b"t2")],
    )
    .await
    .expect("drive")
    .expect("persist");
    assert_eq!((persisted.outcomes.len(), persisted.commands.len(), actor.last_sequence_nr()), (2, 0, 2));

    let mut restarted = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
    let replayed = TokioPersistenceBundle::recover_actor(&mut sup, &cfg, &mut restarted).await.expect("recover 2");
    assert_eq!(restarted.last_sequence_nr(), 2);
    assert_eq!(replayed.iter().filter(|o| matches!(o, PersistenceOutcome::RecoveredEvent(_))).count(), 2);

    // Supervised Send + 'static dispatch of a kernel PersistenceCommand.
    let (_, cmds) = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer()).start();
    assert_eq!(cmds.len(), 1);
    let load_reply = TokioPersistenceBundle::dispatch_supervised(&mut sup, &cfg, cmds.into_iter().next().expect("cmd"))
      .await
      .expect("reply");
    assert_eq!(load_reply.outcome, Ok(TokioPersistenceResponse::LoadSnapshot(Ok(None))));

    // Durable state coordinator creation via TokioPersistenceBundle.
    let coord = TokioPersistenceBundle::durable_state_coordinator(pid);
    assert_eq!(coord.persistence_id(), pid);

    // 2. Std file plugins driven asynchronously via TokioPersistenceBundle.
    let dir = TempDir::new("tokio-over-file");
    let file_reg =
      StdPersistenceBundle::file_plugin_registry(dir.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("files");
    let mut file_sup = TokioPersistenceBundle::task_supervisor(file_reg, driver.clone());
    let mut file_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
    TokioPersistenceBundle::recover_actor(&mut file_sup, &cfg, &mut file_actor).await.expect("file recover");
    TokioPersistenceBundle::persist_events(&mut file_sup, &cfg, &mut file_actor, vec![event_rec(pid, b"disk-1")])
      .await
      .expect("drive")
      .expect("file persist");
    drop(file_sup);
    let file_reopened =
      StdPersistenceBundle::file_plugin_registry(dir.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("reopen");
    let mut file_reopened_sup = TokioPersistenceBundle::task_supervisor(file_reopened, driver.clone());
    let mut file_restarted = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
    let disk_out = TokioPersistenceBundle::recover_actor(&mut file_reopened_sup, &cfg, &mut file_restarted)
      .await
      .expect("reopen recover");
    assert_eq!(file_restarted.last_sequence_nr(), 1);
    assert!(disk_out.iter().any(|o| matches!(o, PersistenceOutcome::RecoveredEvent(e) if e.payload == b"disk-1")));
  }
}

enum ToggleFuture<T> {
  Ready(Option<T>),
  Pending,
}

impl<T> Unpin for ToggleFuture<T> {}

impl<T> Future for ToggleFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match this {
      | Self::Ready(val) => Poll::Ready(val.take().expect("ready once")),
      | Self::Pending => Poll::Pending,
    }
  }
}

struct FaultyJournal {
  inner: InMemoryJournal,
  stall_writes: Arc<AtomicBool>,
  #[cfg(feature = "tokio")]
  commit_then_stall_writes: Arc<AtomicBool>,
  fail_next_write: Arc<AtomicBool>,
  stall_highest: Arc<AtomicBool>,
  #[cfg(feature = "tokio")]
  stall_replay: Arc<AtomicBool>,
}

impl FaultyJournal {
  fn new(stall_writes: Arc<AtomicBool>, fail_next_write: Arc<AtomicBool>, stall_highest: Arc<AtomicBool>) -> Self {
    Self {
      inner: InMemoryJournal::new(),
      stall_writes,
      #[cfg(feature = "tokio")]
      commit_then_stall_writes: Arc::new(AtomicBool::new(false)),
      fail_next_write,
      stall_highest,
      #[cfg(feature = "tokio")]
      stall_replay: Arc::new(AtomicBool::new(false)),
    }
  }

  #[cfg(feature = "tokio")]
  fn with_commit_then_stall(mut self, flag: Arc<AtomicBool>) -> Self {
    self.commit_then_stall_writes = flag;
    self
  }

  #[cfg(feature = "tokio")]
  fn with_stall_replay(mut self, flag: Arc<AtomicBool>) -> Self {
    self.stall_replay = flag;
    self
  }
}

impl JournalPort for FaultyJournal {
  type DeleteFuture<'a> = ToggleFuture<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = ToggleFuture<Result<u64, JournalError>>;
  type ReplayFuture<'a> = ToggleFuture<Result<(), JournalError>>;
  type WriteFuture<'a> = ToggleFuture<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    if self.stall_writes.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    if self.fail_next_write.swap(false, Ordering::SeqCst) {
      return ToggleFuture::Ready(Some(Err(JournalError::IoFailure("transient write error".into()))));
    }
    let out = StdPersistenceBundle::sync_driver().drive(self.inner.write_messages(batches)).expect("in-memory write");
    #[cfg(feature = "tokio")]
    if self.commit_then_stall_writes.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    ToggleFuture::Ready(Some(out))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    #[cfg(feature = "tokio")]
    if self.stall_replay.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback))
      .expect("in-memory replay");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.delete_messages_to(persistence_id, to_sequence_nr))
      .expect("in-memory delete");
    ToggleFuture::Ready(Some(out))
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    if self.stall_highest.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr))
      .expect("in-memory highest");
    ToggleFuture::Ready(Some(out))
  }
}

struct StallSnapshotStore {
  stall_load: Arc<AtomicBool>,
  inner: InMemorySnapshotStore,
}

impl SnapshotStorePort for StallSnapshotStore {
  type DeleteFuture<'a> = ToggleFuture<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = ToggleFuture<Result<(), SnapshotError>>;
  type LoadFuture<'a> = ToggleFuture<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = ToggleFuture<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    if self.stall_load.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.load_snapshot(persistence_id, criteria))
      .expect("in-memory snap load");
    ToggleFuture::Ready(Some(out))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let out =
      StdPersistenceBundle::sync_driver().drive(self.inner.save_snapshot(snapshot)).expect("in-memory snap save");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.delete_snapshot(persistence_id, sequence_nr, timestamp_millis))
      .expect("in-memory snap delete");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.delete_snapshots(persistence_id, criteria))
      .expect("in-memory snap delete many");
    ToggleFuture::Ready(Some(out))
  }
}

#[test]
fn std_bundle_notifies_actor_on_recovery_timeout_and_shutdown() {
  let (j_id, s_id) = (plugin_id("faulty.journal"), plugin_id("faulty.snapshot"));
  let stall_snap = Arc::new(AtomicBool::new(true));
  let mut reg = StdPluginRegistry::new();
  reg.register_journal(
    j_id.clone(),
    FaultyJournal::new(
      Arc::new(AtomicBool::new(false)),
      Arc::new(AtomicBool::new(false)),
      Arc::new(AtomicBool::new(false)),
    ),
  );
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(
    s_id.clone(),
    StallSnapshotStore { stall_load: Arc::clone(&stall_snap), inner: InMemorySnapshotStore::new() },
  );
  reg.set_default_snapshot_store(s_id);

  let reg = Arc::new(reg);
  let short_sup = StdPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_millis(15))),
  );
  let cfg = PersistenceConfig::new("std-rec-faults".into());

  let mut rec_actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  let rec_err = StdPersistenceBundle::recover_actor(&short_sup, &cfg, &mut rec_actor).unwrap_err();
  assert_recovery_stops(rec_err, DriverError::TimedOut);
  assert_eq!(rec_actor.phase(), EffectorPhase::Stopped);
  assert_eq!(rec_actor.session_id(), 2);

  stall_snap.store(false, Ordering::SeqCst);
  let shutdown = DriverShutdown::new();
  shutdown.trigger();
  let shutdown_sup =
    StdPersistenceBundle::task_supervisor(SharedRegistry(Arc::clone(&reg)), SyncDriver::new().with_shutdown(shutdown));
  let mut sd_actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  let sd_err = StdPersistenceBundle::recover_actor(&shutdown_sup, &cfg, &mut sd_actor).unwrap_err();
  assert_recovery_stops(sd_err, DriverError::Shutdown);
  assert_eq!(sd_actor.phase(), EffectorPhase::Stopped);
  assert_eq!(sd_actor.session_id(), 2);
}

/// The actor failed its recovery for `cause` and the caller has to stop it.
fn assert_recovery_stops<E: Debug + PartialEq>(error: BundleError<String, E>, cause: E) {
  let BundleError::Interrupted { cause: actual, outcomes, commands } = error else {
    panic!("expected an interrupted recovery, got {error:?}");
  };
  assert_eq!(actual, cause);
  assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::RecoveryFailed(JournalError::Unavailable(_))]));
  assert_eq!(commands, [PersistenceCommand::StopActor]);
}

fn new_writer() -> WriterUuid {
  static WRITERS: AtomicU64 = AtomicU64::new(1);
  WriterUuid::new(format!("w-{}", WRITERS.fetch_add(1, Ordering::Relaxed))).expect("not empty")
}

fn restart_with_backoff() -> JournalFailurePolicy {
  let backoff = JournalFailureBackoff::new(Duration::from_millis(100), Duration::from_secs(30));
  JournalFailurePolicy::RestartWithBackoff(backoff.expect("valid delays"))
}

#[test]
fn std_bundle_returns_write_followup_commands_and_recovers_after_timeout_or_backoff() {
  let (j_id, s_id) = (plugin_id("faulty.journal"), plugin_id("faulty.snapshot"));
  let stall_writes = Arc::new(AtomicBool::new(false));
  let fail_next_write = Arc::new(AtomicBool::new(false));
  let mut reg = StdPluginRegistry::new();
  reg.register_journal(
    j_id.clone(),
    FaultyJournal::new(Arc::clone(&stall_writes), Arc::clone(&fail_next_write), Arc::new(AtomicBool::new(false))),
  );
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);

  let reg = Arc::new(reg);
  let short_sup = StdPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_millis(15))),
  );
  let ok_sup = StdPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_secs(5))),
  );
  let mut cfg = PersistenceConfig::new("std-write-faults".into());
  cfg.journal_failure_policy = restart_with_backoff();
  let mut actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  StdPersistenceBundle::recover_actor(&ok_sup, &cfg, &mut actor).expect("recover");

  fail_next_write.store(true, Ordering::SeqCst);
  let failed =
    StdPersistenceBundle::persist_events(&ok_sup, &cfg, &mut actor, vec![event_rec("std-write-faults", b"retryable")])
      .expect("driver")
      .expect("persist");
  assert!(matches!(failed.outcomes.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
  assert_eq!(
    failed.commands,
    vec![PersistenceCommand::ScheduleBackoff { attempt: 1, delay: Duration::from_millis(100) }]
  );
  assert_eq!(actor.phase(), EffectorPhase::Stopping);

  let resumed = StdPersistenceBundle::restart_actor(&ok_sup, &cfg, &mut actor, new_writer())
    .expect("resume")
    .expect("a pending restart");
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  assert!(matches!(resumed.last(), Some(PersistenceOutcome::RecoveryCompleted { .. })));

  let session_before_to = actor.session_id();
  stall_writes.store(true, Ordering::SeqCst);
  let write_to =
    StdPersistenceBundle::persist_events(&short_sup, &cfg, &mut actor, vec![event_rec("std-write-faults", b"timeout")])
      .unwrap_err();
  let BundleError::Interrupted { cause, outcomes, commands } = write_to else {
    panic!("expected an interrupted write, got {write_to:?}");
  };
  assert_eq!(cause, DriverError::TimedOut);
  assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
  assert_eq!(commands, [PersistenceCommand::ScheduleBackoff { attempt: 2, delay: Duration::from_millis(200) }]);
  assert_eq!(actor.phase(), EffectorPhase::Stopping);
  assert_eq!(actor.session_id(), session_before_to + 1);

  stall_writes.store(false, Ordering::SeqCst);
  StdPersistenceBundle::restart_actor(&ok_sup, &cfg, &mut actor, new_writer())
    .expect("resume after timeout")
    .expect("a pending restart");
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  let ok = StdPersistenceBundle::persist_events(
    &ok_sup,
    &cfg,
    &mut actor,
    vec![event_rec("std-write-faults", b"after-recovery")],
  )
  .expect("driver")
  .expect("persist");
  assert_eq!((ok.outcomes.len(), ok.commands.len(), actor.last_sequence_nr()), (1, 0, 1));

  // A genuine stop request (not awaiting backoff) must stay Stopping on recover_actor.
  assert_eq!(actor.request_stop(), Some(PersistenceCommand::StopActor));
  let recovered = StdPersistenceBundle::recover_actor(&ok_sup, &cfg, &mut actor);
  assert_eq!(recovered, Err(BundleError::Stopped));
  assert_eq!(actor.phase(), EffectorPhase::Stopping);
  let refused = StdPersistenceBundle::restart_actor(&ok_sup, &cfg, &mut actor, new_writer());
  assert_eq!(refused.expect("no storage call"), Err(RestartError::NotPending));
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_bundle_notifies_actor_on_recovery_timeout_and_shutdown() {
  let (j_id, s_id) = (plugin_id("tokio.faulty.journal"), plugin_id("tokio.faulty.snapshot"));
  let stall_snap = Arc::new(AtomicBool::new(true));
  let mut reg = TokioPersistenceBundle::plugin_registry();
  reg.register_journal(
    j_id.clone(),
    FaultyJournal::new(
      Arc::new(AtomicBool::new(false)),
      Arc::new(AtomicBool::new(false)),
      Arc::new(AtomicBool::new(false)),
    ),
  );
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(
    s_id.clone(),
    StallSnapshotStore { stall_load: Arc::clone(&stall_snap), inner: InMemorySnapshotStore::new() },
  );
  reg.set_default_snapshot_store(s_id);

  let reg = Arc::new(reg);
  let mut short_sup = TokioPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_millis(15))),
  );
  let cfg = PersistenceConfig::new("tokio-rec-faults".into());

  let mut rec_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  let rec_err = TokioPersistenceBundle::recover_actor(&mut short_sup, &cfg, &mut rec_actor).await.unwrap_err();
  assert_recovery_stops(rec_err, TokioDriverError::TimedOut);
  assert_eq!(rec_actor.phase(), EffectorPhase::Stopped);
  assert_eq!(rec_actor.session_id(), 2);

  stall_snap.store(false, Ordering::SeqCst);
  let shutdown = TokioDriverShutdown::new();
  shutdown.trigger();
  let mut shutdown_sup = TokioPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    TokioDriver::new().with_shutdown(shutdown),
  );
  let mut sd_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  let sd_err = TokioPersistenceBundle::recover_actor(&mut shutdown_sup, &cfg, &mut sd_actor).await.unwrap_err();
  assert_recovery_stops(sd_err, TokioDriverError::Shutdown);
  assert_eq!(sd_actor.phase(), EffectorPhase::Stopped);
  assert_eq!(sd_actor.session_id(), 2);
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_bundle_returns_write_followup_commands_and_recovers_after_timeout_or_backoff() {
  let (j_id, s_id) = (plugin_id("tokio.faulty.journal"), plugin_id("tokio.faulty.snapshot"));
  let stall_writes = Arc::new(AtomicBool::new(false));
  let fail_next_write = Arc::new(AtomicBool::new(false));
  let mut reg = TokioPersistenceBundle::plugin_registry();
  reg.register_journal(
    j_id.clone(),
    FaultyJournal::new(Arc::clone(&stall_writes), Arc::clone(&fail_next_write), Arc::new(AtomicBool::new(false))),
  );
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);

  let reg = Arc::new(reg);
  let mut short_sup = TokioPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_millis(15))),
  );
  let mut ok_sup = TokioPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5))),
  );
  let mut cfg = PersistenceConfig::new("tokio-write-faults".into());
  cfg.journal_failure_policy = restart_with_backoff();
  let mut actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  TokioPersistenceBundle::recover_actor(&mut ok_sup, &cfg, &mut actor).await.expect("recover");

  fail_next_write.store(true, Ordering::SeqCst);
  let failed = TokioPersistenceBundle::persist_events(
    &mut ok_sup,
    &cfg,
    &mut actor,
    vec![event_rec("tokio-write-faults", b"retryable")],
  )
  .await
  .expect("driver")
  .expect("persist");
  assert!(matches!(failed.outcomes.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
  assert_eq!(
    failed.commands,
    vec![PersistenceCommand::ScheduleBackoff { attempt: 1, delay: Duration::from_millis(100) }]
  );
  assert_eq!(actor.phase(), EffectorPhase::Stopping);

  TokioPersistenceBundle::restart_actor(&mut ok_sup, &cfg, &mut actor, new_writer())
    .await
    .expect("resume")
    .expect("a pending restart");
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  let session_before_to = actor.session_id();
  stall_writes.store(true, Ordering::SeqCst);
  let write_to = TokioPersistenceBundle::persist_events(
    &mut short_sup,
    &cfg,
    &mut actor,
    vec![event_rec("tokio-write-faults", b"timeout")],
  )
  .await
  .unwrap_err();
  let BundleError::Interrupted { cause, outcomes, commands } = write_to else {
    panic!("expected an interrupted write, got {write_to:?}");
  };
  assert_eq!(cause, TokioDriverError::TimedOut);
  assert!(matches!(outcomes.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
  assert_eq!(commands, [PersistenceCommand::ScheduleBackoff { attempt: 2, delay: Duration::from_millis(200) }]);
  assert_eq!(actor.phase(), EffectorPhase::Stopping);
  assert_eq!(actor.session_id(), session_before_to + 1);

  stall_writes.store(false, Ordering::SeqCst);
  TokioPersistenceBundle::restart_actor(&mut ok_sup, &cfg, &mut actor, new_writer())
    .await
    .expect("resume after timeout")
    .expect("a pending restart");
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  let ok = TokioPersistenceBundle::persist_events(
    &mut ok_sup,
    &cfg,
    &mut actor,
    vec![event_rec("tokio-write-faults", b"after-recovery")],
  )
  .await
  .expect("driver")
  .expect("persist");
  assert_eq!((ok.outcomes.len(), ok.commands.len(), actor.last_sequence_nr()), (1, 0, 1));
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_bundle_dispatch_supervised_correlates_spawned_request_over_queued_replies() {
  let (j_id, s_id) = (plugin_id("tokio.corr.journal"), plugin_id("tokio.corr.snapshot"));
  let mut reg = TokioPersistenceBundle::plugin_registry();
  reg.register_journal(j_id.clone(), InMemoryJournal::new());
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);

  let ok_driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5)));
  let cfg = PersistenceConfig::new("tokio-corr".into());
  let mut sup = TokioPersistenceBundle::task_supervisor(reg, ok_driver);

  let (early_session, early_req) = sup.spawn_request(TokioPersistenceRequest::ReadHighestSequenceNr {
    plugin_id: None,
    persistence_id: "tokio-corr".into(),
    from_sequence_nr: 0,
  });
  sleep(dilated(Duration::from_millis(15))).await;

  let load_cmd = PersistenceCommand::LoadSnapshot {
    session_id: 1,
    batch_id: 1,
    persistence_id: "tokio-corr".into(),
    selection: SnapshotSelection::latest(),
  };
  let load_reply = TokioPersistenceBundle::dispatch_supervised(&mut sup, &cfg, load_cmd).await.expect("load reply");
  assert_ne!(load_reply.request_id, early_req);
  assert_eq!(load_reply.outcome, Ok(TokioPersistenceResponse::LoadSnapshot(Ok(None))));
  assert_eq!(sup.in_flight_count(), 1);

  let early_reply = sup.recv_reply().await.expect("earlier queued reply preserved");
  assert_eq!((early_reply.session_id, early_reply.request_id), (early_session, early_req));
  assert_eq!(early_reply.outcome, Ok(TokioPersistenceResponse::ReadHighestSequenceNr(Ok(0))));
  assert_eq!(sup.in_flight_count(), 0);
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_bundle_persist_events_drop_cancellation_preserves_uncertain_commit_and_recovers() {
  let (j_id, s_id) = (plugin_id("tokio.cancel.journal"), plugin_id("tokio.cancel.snapshot"));
  let stall_writes = Arc::new(AtomicBool::new(false));
  let commit_then_stall = Arc::new(AtomicBool::new(false));
  let mut reg = TokioPersistenceBundle::plugin_registry();
  reg.register_journal(
    j_id.clone(),
    FaultyJournal::new(Arc::clone(&stall_writes), Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)))
      .with_commit_then_stall(Arc::clone(&commit_then_stall)),
  );
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);

  let ok_driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5)));
  let mut sup = TokioPersistenceBundle::task_supervisor(reg, ok_driver);
  let mut cfg = PersistenceConfig::new("tokio-cancel-write".into());
  cfg.journal_failure_policy = restart_with_backoff();
  let mut actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  TokioPersistenceBundle::recover_actor(&mut sup, &cfg, &mut actor).await.expect("initial recover");
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  // 1. Drop persist_events via tokio::select! before commit.
  let session_before = actor.session_id();
  stall_writes.store(true, Ordering::SeqCst);
  tokio::select! {
    biased;
    res = TokioPersistenceBundle::persist_events(
      &mut sup,
      &cfg,
      &mut actor,
      vec![event_rec("tokio-cancel-write", b"uncommitted")],
    ) => panic!("stalled persist_events should not complete: {res:?}"),
    () = sleep(dilated(Duration::from_millis(15))) => {}
  }
  stall_writes.store(false, Ordering::SeqCst);
  assert_eq!(actor.phase(), EffectorPhase::Stopping);
  assert_eq!(actor.session_id(), session_before + 1);
  assert_eq!(actor.last_sequence_nr(), 0);
  let rejected = TokioPersistenceBundle::persist_events(
    &mut sup,
    &cfg,
    &mut actor,
    vec![event_rec("tokio-cancel-write", b"blocked-while-stopping")],
  )
  .await;
  assert!(matches!(rejected, Err(BundleError::RestartPending(PendingRestart { attempt: 1, .. }))));

  TokioPersistenceBundle::restart_actor(&mut sup, &cfg, &mut actor, new_writer())
    .await
    .expect("resume after cancel")
    .expect("a pending restart");
  assert_eq!((actor.phase(), actor.last_sequence_nr()), (EffectorPhase::Ready, 0));

  // 2. Drop persist_events via outer tokio::time::timeout after storage committed (uncertain commit).
  let session_before_commit = actor.session_id();
  commit_then_stall.store(true, Ordering::SeqCst);
  let elapsed = timeout(
    dilated(Duration::from_millis(15)),
    TokioPersistenceBundle::persist_events(
      &mut sup,
      &cfg,
      &mut actor,
      vec![event_rec("tokio-cancel-write", b"committed-before-drop")],
    ),
  )
  .await;
  commit_then_stall.store(false, Ordering::SeqCst);
  assert!(elapsed.is_err());
  assert_eq!(actor.phase(), EffectorPhase::Stopping);
  assert_eq!(actor.session_id(), session_before_commit + 1);
  assert_eq!(actor.last_sequence_nr(), 0, "cancelled write must retain uncertain-commit semantics until recovery");
  let (late_out, late_cmds) = actor.on_write_result(session_before_commit, 1, Ok(vec![Ok(())]));
  assert!(late_out.is_empty() && late_cmds.is_empty());

  let replayed = TokioPersistenceBundle::restart_actor(&mut sup, &cfg, &mut actor, new_writer())
    .await
    .expect("reconcile commit")
    .expect("a pending restart");
  assert_eq!((actor.phase(), actor.last_sequence_nr()), (EffectorPhase::Ready, 1));
  assert!(replayed.iter().any(|o| matches!(o, PersistenceOutcome::RecoveredEvent(e) if e.sequence_nr == 1)));

  // 3. When retries are disabled, dropping persist_events transitions directly to Stopped.
  let no_retry_cfg = PersistenceConfig::new("tokio-cancel-stop".into());
  let mut stop_actor = TokioPersistenceBundle::persistent_actor::<String>(no_retry_cfg.clone(), new_writer());
  TokioPersistenceBundle::recover_actor(&mut sup, &no_retry_cfg, &mut stop_actor).await.expect("recover no-retry");
  stall_writes.store(true, Ordering::SeqCst);
  tokio::select! {
    biased;
    res = TokioPersistenceBundle::persist_events(
      &mut sup,
      &no_retry_cfg,
      &mut stop_actor,
      vec![event_rec("tokio-cancel-stop", b"drop-stop")],
    ) => panic!("stalled persist_events should not complete: {res:?}"),
    () = yield_now() => {}
  }
  assert_eq!(stop_actor.phase(), EffectorPhase::Stopped);
  assert_eq!(stop_actor.session_id(), 2);
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_bundle_recover_actor_drop_cancellation_cleans_up_every_stage() {
  let (j_id, s_id) = (plugin_id("tokio.rec.cancel.journal"), plugin_id("tokio.rec.cancel.snapshot"));
  let stall_snap = Arc::new(AtomicBool::new(false));
  let stall_highest = Arc::new(AtomicBool::new(false));
  let stall_replay = Arc::new(AtomicBool::new(false));
  let mut reg = TokioPersistenceBundle::plugin_registry();
  reg.register_journal(
    j_id.clone(),
    FaultyJournal::new(Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)), Arc::clone(&stall_highest))
      .with_stall_replay(Arc::clone(&stall_replay)),
  );
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(
    s_id.clone(),
    StallSnapshotStore { stall_load: Arc::clone(&stall_snap), inner: InMemorySnapshotStore::new() },
  );
  reg.set_default_snapshot_store(s_id);

  let ok_driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5)));
  let mut sup = TokioPersistenceBundle::task_supervisor(reg, ok_driver);
  let cfg = PersistenceConfig::new("tokio-rec-cancel".into());

  // Seed one journal event so replay_messages is reached in stage 3.
  let mut seed_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  TokioPersistenceBundle::recover_actor(&mut sup, &cfg, &mut seed_actor).await.expect("seed recover");
  TokioPersistenceBundle::persist_events(&mut sup, &cfg, &mut seed_actor, vec![event_rec("tokio-rec-cancel", b"seed")])
    .await
    .expect("driver")
    .expect("seed write");

  // Stage 1: drop during load_snapshot.
  stall_snap.store(true, Ordering::SeqCst);
  let mut snap_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  tokio::select! {
    biased;
    res = TokioPersistenceBundle::recover_actor(&mut sup, &cfg, &mut snap_actor) => {
      panic!("stalled snapshot load should not complete: {res:?}");
    }
    () = yield_now() => {}
  }
  stall_snap.store(false, Ordering::SeqCst);
  assert_eq!((snap_actor.phase(), snap_actor.session_id()), (EffectorPhase::Stopped, 2));
  assert!(snap_actor.on_snapshot_loaded(1, Ok(None)).0.is_empty());

  // Stage 2: drop during read_highest_sequence_nr via outer timeout.
  stall_highest.store(true, Ordering::SeqCst);
  let mut high_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  let elapsed =
    timeout(dilated(Duration::from_millis(15)), TokioPersistenceBundle::recover_actor(&mut sup, &cfg, &mut high_actor))
      .await;
  stall_highest.store(false, Ordering::SeqCst);
  assert!(elapsed.is_err());
  assert_eq!((high_actor.phase(), high_actor.session_id()), (EffectorPhase::Stopped, 2));
  assert!(high_actor.on_highest_sequence_nr(1, Ok(1)).0.is_empty());

  // Stage 3: drop during replay_messages.
  stall_replay.store(true, Ordering::SeqCst);
  let mut replay_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  tokio::select! {
    biased;
    res = TokioPersistenceBundle::recover_actor(&mut sup, &cfg, &mut replay_actor) => {
      panic!("stalled replay should not complete: {res:?}");
    }
    () = yield_now() => {}
  }
  stall_replay.store(false, Ordering::SeqCst);
  assert_eq!((replay_actor.phase(), replay_actor.session_id()), (EffectorPhase::Stopped, 2));
  assert!(replay_actor.on_replay_page(1, 3, Ok(Vec::new())).0.is_empty());
}

#[test]
fn std_bundle_returns_empty_outcome_for_empty_persist() {
  let dir = TempDir::new("std-empty-persist");
  let (j_id, s_id, d_id) = (plugin_id("std.empty.j"), plugin_id("std.empty.s"), plugin_id("std.empty.d"));
  let reg = StdPersistenceBundle::file_plugin_registry(dir.path(), j_id, s_id, d_id).expect("reg");
  let driver = StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_secs(5)));
  let sup = StdPersistenceBundle::task_supervisor(reg, driver);
  let cfg = PersistenceConfig::new("std-empty-persist".into());
  let mut actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  StdPersistenceBundle::recover_actor(&sup, &cfg, &mut actor).expect("recover");

  let outcome = StdPersistenceBundle::persist_events(&sup, &cfg, &mut actor, Vec::new())
    .expect("driver")
    .expect("empty persist succeeds");
  assert!(outcome.outcomes.is_empty());
  assert!(outcome.commands.is_empty());
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  assert_eq!(actor.last_sequence_nr(), 0);
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_bundle_returns_empty_outcome_for_empty_persist() {
  let (j_id, s_id) = (plugin_id("tokio.empty.j"), plugin_id("tokio.empty.s"));
  let mut reg = TokioPersistenceBundle::plugin_registry();
  reg.register_journal(j_id.clone(), InMemoryJournal::new());
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);
  let driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5)));
  let mut sup = TokioPersistenceBundle::task_supervisor(reg, driver);
  let cfg = PersistenceConfig::new("tokio-empty-persist".into());
  let mut actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  TokioPersistenceBundle::recover_actor(&mut sup, &cfg, &mut actor).await.expect("recover");

  let outcome = TokioPersistenceBundle::persist_events(&mut sup, &cfg, &mut actor, Vec::new())
    .await
    .expect("driver")
    .expect("empty persist succeeds");
  assert!(outcome.outcomes.is_empty());
  assert!(outcome.commands.is_empty());
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  assert_eq!(actor.last_sequence_nr(), 0);
}

#[test]
fn std_bundle_logs_replay_filter_issues_with_event_metadata() {
  use fraktor_persistence_kernel::replay::ReplayFilterMode;

  let (j_id, s_id) = (plugin_id("std.rf.j"), plugin_id("std.rf.s"));
  let journal = InMemoryJournal::new();
  let pid = "rf-std-1";
  let make_row = |seq: u64, writer: &str| JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: 100,
    tags: Vec::new(),
    deleted: false,
  };
  let driver = StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_secs(5)));
  let mut reg = StdPluginRegistry::new();
  reg.register_journal(j_id.clone(), journal);
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);
  let sup = StdPersistenceBundle::task_supervisor(reg, driver);
  sup
    .write_messages(
      None,
      vec![
        JournalWriteBatch::new(pid.into(), vec![make_row(1, "A"), make_row(2, "A"), make_row(2, "B")]).expect("batch")
      ],
    )
    .expect("driver")
    .expect("seed");

  // RepairByDiscardOld: discards (2, A) and logs one warning naming seq=2, writer=B and writer=A, pid.
  let mut cfg_repair = PersistenceConfig::new(pid.into());
  cfg_repair.replay_filter_mode = ReplayFilterMode::RepairByDiscardOld;
  let mut actor_repair = StdPersistenceBundle::persistent_actor::<String>(cfg_repair.clone(), new_writer());
  let mut logged_repair = Vec::new();
  let outcomes = StdPersistenceBundle::recover_actor_with_replay_log(&sup, &cfg_repair, &mut actor_repair, |i| {
    logged_repair.push(i.clone());
  })
  .expect("recover repair");
  assert_eq!(outcomes.iter().filter(|o| matches!(o, PersistenceOutcome::RecoveredEvent(_))).count(), 2);
  assert_eq!(logged_repair.len(), 1);
  assert_eq!(
    (
      logged_repair[0].persistence_id.as_str(),
      logged_repair[0].sequence_nr,
      logged_repair[0].writer_uuid.as_str(),
      logged_repair[0].is_error,
    ),
    (pid, 2, "B", false),
  );
  assert!(logged_repair[0].message.contains("writerUUID=A"));
  assert!(actor_repair.replay_issues().is_empty());

  // Warn: keeps all 3 and logs one warning naming seq=2, writer=B.
  let mut cfg_warn = PersistenceConfig::new(pid.into());
  cfg_warn.replay_filter_mode = ReplayFilterMode::Warn;
  let mut actor_warn = StdPersistenceBundle::persistent_actor::<String>(cfg_warn.clone(), new_writer());
  let mut logged_warn = Vec::new();
  let outcomes_warn = StdPersistenceBundle::recover_actor_with_replay_log(&sup, &cfg_warn, &mut actor_warn, |i| {
    logged_warn.push(i.clone());
  })
  .expect("recover warn");
  assert_eq!(outcomes_warn.iter().filter(|o| matches!(o, PersistenceOutcome::RecoveredEvent(_))).count(), 3);
  assert_eq!(logged_warn.len(), 1);
  assert_eq!(
    (logged_warn[0].sequence_nr, logged_warn[0].writer_uuid.as_str(), logged_warn[0].is_error),
    (2, "B", false)
  );

  // Fail: stops recovery with error and logs one error-level issue naming seq=2, writer=B.
  let mut cfg_fail = PersistenceConfig::new(pid.into());
  cfg_fail.replay_filter_mode = ReplayFilterMode::Fail;
  let mut actor_fail = StdPersistenceBundle::persistent_actor::<String>(cfg_fail.clone(), new_writer());
  let mut logged_fail = Vec::new();
  let outcomes_fail = StdPersistenceBundle::recover_actor_with_replay_log(&sup, &cfg_fail, &mut actor_fail, |i| {
    logged_fail.push(i.clone());
  })
  .expect("recover fail outcome");
  assert!(outcomes_fail.iter().any(|o| matches!(o, PersistenceOutcome::RecoveryFailed(_))));
  assert_eq!(logged_fail.len(), 1);
  assert_eq!(
    (logged_fail[0].sequence_nr, logged_fail[0].writer_uuid.as_str(), logged_fail[0].is_error),
    (2, "B", true)
  );

  // Clean stream emits zero log entries.
  let clean_cfg = PersistenceConfig::new("rf-std-clean".into());
  let mut clean_actor = StdPersistenceBundle::persistent_actor::<String>(clean_cfg.clone(), new_writer());
  let mut logged_clean = Vec::new();
  StdPersistenceBundle::recover_actor_with_replay_log(&sup, &clean_cfg, &mut clean_actor, |i| {
    logged_clean.push(i.clone());
  })
  .expect("recover clean");
  assert!(logged_clean.is_empty());
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_bundle_logs_replay_filter_issues_with_event_metadata() {
  use fraktor_persistence_kernel::replay::ReplayFilterMode;

  let (j_id, s_id) = (plugin_id("tokio.rf.j"), plugin_id("tokio.rf.s"));
  let journal = InMemoryJournal::new();
  let pid = "rf-tokio-1";
  let make_row = |seq: u64, writer: &str| JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: 100,
    tags: Vec::new(),
    deleted: false,
  };
  let driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5)));
  let mut reg = TokioPersistenceBundle::plugin_registry();
  reg.register_journal(j_id.clone(), journal);
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);
  let mut sup = TokioPersistenceBundle::task_supervisor(reg, driver);
  let seed = sup
    .execute(TokioPersistenceRequest::WriteMessages {
      plugin_id: None,
      batches: vec![
        JournalWriteBatch::new(pid.into(), vec![make_row(1, "A"), make_row(2, "A"), make_row(2, "B")]).expect("batch")
      ],
    })
    .await
    .expect("seed reply");
  assert!(matches!(seed.outcome, Ok(TokioPersistenceResponse::WriteMessages(Ok(_)))));

  let mut cfg_repair = PersistenceConfig::new(pid.into());
  cfg_repair.replay_filter_mode = ReplayFilterMode::RepairByDiscardOld;
  let mut actor_repair = TokioPersistenceBundle::persistent_actor::<String>(cfg_repair.clone(), new_writer());
  let mut logged_repair = Vec::new();
  let outcomes = TokioPersistenceBundle::recover_actor_with_replay_log(&mut sup, &cfg_repair, &mut actor_repair, |i| {
    logged_repair.push(i.clone());
  })
  .await
  .expect("recover repair");
  assert_eq!(outcomes.iter().filter(|o| matches!(o, PersistenceOutcome::RecoveredEvent(_))).count(), 2);
  assert_eq!(logged_repair.len(), 1);
  assert_eq!(
    (
      logged_repair[0].persistence_id.as_str(),
      logged_repair[0].sequence_nr,
      logged_repair[0].writer_uuid.as_str(),
      logged_repair[0].is_error,
    ),
    (pid, 2, "B", false),
  );
  assert!(logged_repair[0].message.contains("writerUUID=A"));

  let mut cfg_fail = PersistenceConfig::new(pid.into());
  cfg_fail.replay_filter_mode = ReplayFilterMode::Fail;
  let mut actor_fail = TokioPersistenceBundle::persistent_actor::<String>(cfg_fail.clone(), new_writer());
  let mut logged_fail = Vec::new();
  let outcomes_fail =
    TokioPersistenceBundle::recover_actor_with_replay_log(&mut sup, &cfg_fail, &mut actor_fail, |i| {
      logged_fail.push(i.clone());
    })
    .await
    .expect("recover fail");
  assert!(outcomes_fail.iter().any(|o| matches!(o, PersistenceOutcome::RecoveryFailed(_))));
  assert_eq!(logged_fail.len(), 1);
  assert_eq!(
    (logged_fail[0].sequence_nr, logged_fail[0].writer_uuid.as_str(), logged_fail[0].is_error),
    (2, "B", true)
  );
}

#[derive(Default)]
struct WriteGate {
  state: Mutex<(bool, bool, bool)>, // (started, release, finished)
  cv: Condvar,
}

impl WriteGate {
  fn reset(&self) {
    let mut g = self.state.lock().expect("lock");
    *g = (false, false, false);
  }

  fn wait_started(&self) {
    let mut g = self.state.lock().expect("lock");
    while !g.0 {
      g = self.cv.wait(g).expect("wait");
    }
  }

  fn release_and_wait_finished(&self) {
    let mut g = self.state.lock().expect("lock");
    g.1 = true;
    self.cv.notify_all();
    while !g.2 {
      g = self.cv.wait(g).expect("wait");
    }
  }
}

struct TwoStepStdJournal {
  inner: Arc<InMemoryJournal>,
  gate: Arc<WriteGate>,
}

struct TwoStepBlockingFuture {
  inner: Arc<InMemoryJournal>,
  gate: Arc<WriteGate>,
  batches: Option<Vec<JournalWriteBatch>>,
}

impl Unpin for TwoStepBlockingFuture {}

impl Future for TwoStepBlockingFuture {
  type Output = WriteResult;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    // Step 1: signal started and wait on the gate (simulating a store that blocks/awaits between steps).
    {
      let mut g = this.gate.state.lock().expect("lock");
      g.0 = true;
      this.gate.cv.notify_all();
      while !g.1 {
        g = this.gate.cv.wait(g).expect("wait");
      }
    }
    // Step 2: commit to the real journal and mark finished.
    let batches = this.batches.take().expect("batches");
    let out = StdPersistenceBundle::sync_driver().drive(this.inner.write_messages(batches)).expect("write");
    {
      let mut g = this.gate.state.lock().expect("lock");
      g.2 = true;
      this.gate.cv.notify_all();
    }
    Poll::Ready(out)
  }
}

impl JournalPort for TwoStepStdJournal {
  type DeleteFuture<'a> = ToggleFuture<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = ToggleFuture<Result<u64, JournalError>>;
  type ReplayFuture<'a> = ToggleFuture<Result<(), JournalError>>;
  type WriteFuture<'a> = TwoStepBlockingFuture;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    TwoStepBlockingFuture { inner: Arc::clone(&self.inner), gate: Arc::clone(&self.gate), batches: Some(batches) }
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback))
      .expect("replay");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.delete_messages_to(persistence_id, to_sequence_nr))
      .expect("delete");
    ToggleFuture::Ready(Some(out))
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr))
      .expect("highest");
    ToggleFuture::Ready(Some(out))
  }
}

#[test]
fn std_bundle_two_step_write_finishes_in_store_after_timeout_and_shutdown() {
  let (j_id, s_id) = (plugin_id("std.2511.j"), plugin_id("std.2511.s"));
  let inner = Arc::new(InMemoryJournal::new());
  let gate = Arc::new(WriteGate::default());
  let mut reg = StdPluginRegistry::new();
  reg.register_journal(j_id.clone(), TwoStepStdJournal { inner: Arc::clone(&inner), gate: Arc::clone(&gate) });
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);
  let reg = Arc::new(reg);

  let pid = "std-2511-pid";
  let cfg = PersistenceConfig::new(pid.into());

  // 1. Timeout interrupts the caller in time while the store finishes step 2 after release.
  let short_sup = StdPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_millis(20))),
  );
  let mut actor1 = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  StdPersistenceBundle::recover_actor(&short_sup, &cfg, &mut actor1).expect("recover 1");
  let err1 =
    StdPersistenceBundle::persist_events(&short_sup, &cfg, &mut actor1, vec![event_rec(pid, b"w1")]).unwrap_err();
  assert!(matches!(err1, BundleError::Interrupted { cause: DriverError::TimedOut, .. }));
  gate.wait_started();
  gate.release_and_wait_finished();
  let high1 = short_sup.read_highest_sequence_nr(None, pid, 0).expect("driver").expect("highest");
  assert_eq!(high1, 1, "timed-out std write must finish in the store");

  // 2. Shutdown interrupts the caller while the in-flight write finishes step 2 after release.
  gate.reset();
  let shutdown = DriverShutdown::new();
  let trigger_shutdown = shutdown.clone();
  let trigger_gate = Arc::clone(&gate);
  let sd_sup =
    StdPersistenceBundle::task_supervisor(SharedRegistry(Arc::clone(&reg)), SyncDriver::new().with_shutdown(shutdown));
  let mut actor2 = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  StdPersistenceBundle::recover_actor(&sd_sup, &cfg, &mut actor2).expect("recover 2");
  let killer = thread::spawn(move || {
    trigger_gate.wait_started();
    trigger_shutdown.trigger();
  });
  let err2 = StdPersistenceBundle::persist_events(&sd_sup, &cfg, &mut actor2, vec![event_rec(pid, b"w2")]).unwrap_err();
  killer.join().expect("killer join");
  assert!(matches!(err2, BundleError::Interrupted { cause: DriverError::Shutdown, .. }));
  gate.release_and_wait_finished();
  let high2 = short_sup.read_highest_sequence_nr(None, pid, 0).expect("driver").expect("highest");
  assert_eq!(high2, 2, "shut-down std write must finish in the store");
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_bundle_two_step_write_finishes_in_store_after_timeout_and_shutdown() {
  use tokio::sync::oneshot;

  struct AsyncTwoStepFuture {
    inner: Arc<InMemoryJournal>,
    batches: Option<Vec<JournalWriteBatch>>,
    started: Option<oneshot::Sender<()>>,
    release: oneshot::Receiver<()>,
    finished: Option<oneshot::Sender<()>>,
  }

  impl Unpin for AsyncTwoStepFuture {}

  impl Future for AsyncTwoStepFuture {
    type Output = WriteResult;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
      let this = self.get_mut();
      if let Some(tx) = this.started.take() {
        tx.send(()).ok();
      }
      match Pin::new(&mut this.release).poll(cx) {
        | Poll::Pending => Poll::Pending,
        | Poll::Ready(_) => {
          let batches = this.batches.take().expect("batches");
          let out = StdPersistenceBundle::sync_driver().drive(this.inner.write_messages(batches)).expect("write");
          if let Some(tx) = this.finished.take() {
            tx.send(()).ok();
          }
          Poll::Ready(out)
        },
      }
    }
  }

  type TwoStepChannels = (oneshot::Sender<()>, oneshot::Receiver<()>, oneshot::Sender<()>);

  struct AsyncTwoStepJournal {
    inner: Arc<InMemoryJournal>,
    next: Arc<Mutex<Option<TwoStepChannels>>>,
  }

  impl JournalPort for AsyncTwoStepJournal {
    type DeleteFuture<'a> = ToggleFuture<Result<(), JournalError>>;
    type HighestSeqNrFuture<'a> = ToggleFuture<Result<u64, JournalError>>;
    type ReplayFuture<'a> = ToggleFuture<Result<(), JournalError>>;
    type WriteFuture<'a> = AsyncTwoStepFuture;

    fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
      let (started, release, finished) = self.next.lock().expect("lock").take().expect("armed");
      AsyncTwoStepFuture {
        inner: Arc::clone(&self.inner),
        batches: Some(batches),
        started: Some(started),
        release,
        finished: Some(finished),
      }
    }

    fn replay_messages<'a>(
      &'a self,
      persistence_id: &'a str,
      from_sequence_nr: u64,
      to_sequence_nr: u64,
      max: u64,
      recovery_callback: RecoveryCallback,
    ) -> Self::ReplayFuture<'a> {
      let out = StdPersistenceBundle::sync_driver()
        .drive(self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback))
        .expect("replay");
      ToggleFuture::Ready(Some(out))
    }

    fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
      let out = StdPersistenceBundle::sync_driver()
        .drive(self.inner.delete_messages_to(persistence_id, to_sequence_nr))
        .expect("delete");
      ToggleFuture::Ready(Some(out))
    }

    fn read_highest_sequence_nr<'a>(
      &'a self,
      persistence_id: &'a str,
      from_sequence_nr: u64,
    ) -> Self::HighestSeqNrFuture<'a> {
      let out = StdPersistenceBundle::sync_driver()
        .drive(self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr))
        .expect("highest");
      ToggleFuture::Ready(Some(out))
    }
  }

  let (j_id, s_id) = (plugin_id("tokio.2511.j"), plugin_id("tokio.2511.s"));
  let inner = Arc::new(InMemoryJournal::new());
  let next = Arc::new(Mutex::new(None));
  let mut reg = TokioPersistenceBundle::plugin_registry();
  reg.register_journal(j_id.clone(), AsyncTwoStepJournal { inner: Arc::clone(&inner), next: Arc::clone(&next) });
  reg.set_default_journal(j_id);
  reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
  reg.set_default_snapshot_store(s_id);
  let reg = Arc::new(reg);
  let pid = "tokio-2511-pid";
  let cfg = PersistenceConfig::new(pid.into());

  // 1. Timeout fails caller in time; store finishes the write after release.
  let (st1, st1_rx) = oneshot::channel();
  let (rel1_tx, rel1_rx) = oneshot::channel();
  let (fin1_tx, fin1_rx) = oneshot::channel();
  *next.lock().expect("lock") = Some((st1, rel1_rx, fin1_tx));
  let mut short_sup = TokioPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_millis(20))),
  );
  let mut actor1 = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  TokioPersistenceBundle::recover_actor(&mut short_sup, &cfg, &mut actor1).await.expect("recover 1");
  let err1 = TokioPersistenceBundle::persist_events(&mut short_sup, &cfg, &mut actor1, vec![event_rec(pid, b"t1")])
    .await
    .unwrap_err();
  assert!(matches!(err1, BundleError::Interrupted { cause: TokioDriverError::TimedOut, .. }));
  st1_rx.await.expect("started 1");
  rel1_tx.send(()).expect("store future must stay alive after timeout");
  fin1_rx.await.expect("finished 1");
  let high1 =
    StdPersistenceBundle::sync_driver().drive(inner.read_highest_sequence_nr(pid, 0)).expect("drive").expect("highest");
  assert_eq!(high1, 1, "timed-out tokio write must finish in the store");

  // 2. Shutdown fails caller in time; store finishes the write after release.
  let (st2, st2_rx) = oneshot::channel();
  let (rel2_tx, rel2_rx) = oneshot::channel();
  let (fin2_tx, fin2_rx) = oneshot::channel();
  *next.lock().expect("lock") = Some((st2, rel2_rx, fin2_tx));
  let shutdown = TokioDriverShutdown::new();
  let trigger = shutdown.clone();
  let mut sd_sup = TokioPersistenceBundle::task_supervisor(
    SharedRegistry(Arc::clone(&reg)),
    TokioDriver::new().with_shutdown(shutdown),
  );
  let mut actor2 = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  TokioPersistenceBundle::recover_actor(&mut sd_sup, &cfg, &mut actor2).await.expect("recover 2");
  tokio::spawn(async move {
    st2_rx.await.expect("started 2");
    trigger.trigger();
  });
  let err2 = TokioPersistenceBundle::persist_events(&mut sd_sup, &cfg, &mut actor2, vec![event_rec(pid, b"t2")])
    .await
    .unwrap_err();
  assert!(matches!(err2, BundleError::Interrupted { cause: TokioDriverError::Shutdown, .. }));
  rel2_tx.send(()).expect("store future must stay alive after shutdown");
  fin2_rx.await.expect("finished 2");
  let high2 =
    StdPersistenceBundle::sync_driver().drive(inner.read_highest_sequence_nr(pid, 0)).expect("drive").expect("highest");
  assert_eq!(high2, 2, "shut-down tokio write must finish in the store");
}

#[cfg(feature = "tokio")]
#[tokio::test(start_paused = true)]
async fn default_bundle_supervisors_enforce_pekko_timeouts_on_silent_store() {
  let (j_id, s_id) = (plugin_id("silent.j"), plugin_id("silent.s"));
  let mut tokio_reg = TokioPersistenceBundle::plugin_registry();
  tokio_reg.register_journal(
    j_id.clone(),
    FaultyJournal::new(
      Arc::new(AtomicBool::new(true)),
      Arc::new(AtomicBool::new(false)),
      Arc::new(AtomicBool::new(false)),
    ),
  );
  tokio_reg.set_default_journal(j_id.clone());
  tokio_reg.register_snapshot_store(
    s_id.clone(),
    StallSnapshotStore { stall_load: Arc::new(AtomicBool::new(true)), inner: InMemorySnapshotStore::new() },
  );
  tokio_reg.set_default_snapshot_store(s_id.clone());

  // Default Tokio supervisor uses OperationTimeouts::default() and never waits forever.
  let mut tokio_sup = TokioPersistenceBundle::task_supervisor(tokio_reg, TokioPersistenceBundle::tokio_driver());
  assert_eq!(tokio_sup.timeouts(), OperationTimeouts::default());
  let cfg = PersistenceConfig::new("silent-default".into());
  let mut actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  let err = TokioPersistenceBundle::recover_actor(&mut tokio_sup, &cfg, &mut actor).await.unwrap_err();
  assert!(matches!(err, BundleError::Interrupted { cause: TokioDriverError::TimedOut, .. }));

  // Default Std supervisor also uses OperationTimeouts::default() and enforces its configured limits.
  let mut std_reg = StdPluginRegistry::new();
  std_reg.register_journal(
    j_id.clone(),
    FaultyJournal::new(
      Arc::new(AtomicBool::new(true)),
      Arc::new(AtomicBool::new(false)),
      Arc::new(AtomicBool::new(false)),
    ),
  );
  std_reg.set_default_journal(j_id);
  std_reg.register_snapshot_store(
    s_id.clone(),
    StallSnapshotStore { stall_load: Arc::new(AtomicBool::new(true)), inner: InMemorySnapshotStore::new() },
  );
  std_reg.set_default_snapshot_store(s_id);
  let default_std_sup = StdPersistenceBundle::task_supervisor(std_reg, StdPersistenceBundle::sync_driver());
  assert_eq!(default_std_sup.timeouts(), OperationTimeouts::default());
  let fast_std_sup = default_std_sup
    .with_timeouts(OperationTimeouts::uniform(OperationTimeout::After(dilated(Duration::from_millis(15)))));
  let mut std_actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone(), new_writer());
  let std_err = StdPersistenceBundle::recover_actor(&fast_std_sup, &cfg, &mut std_actor).unwrap_err();
  assert!(matches!(std_err, BundleError::Interrupted { cause: DriverError::TimedOut, .. }));
}

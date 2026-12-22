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
  env, fs,
  future::Future,
  path::{Path, PathBuf},
  pin::Pin,
  process,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
  },
  task::{Context, Poll},
  time::Duration,
};

use fraktor_persistence::StdPersistenceBundle;
#[cfg(feature = "tokio")]
use fraktor_persistence::TokioPersistenceBundle;
use fraktor_persistence_adaptor_std::{
  driver::{DriverError, DriverShutdown, SyncDriver},
  StdPluginRegistry,
};
#[cfg(feature = "tokio")]
use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError, TokioDriverShutdown},
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse},
};
use fraktor_persistence_domain::effector::EffectorPhase;
use fraktor_persistence_kernel::{
  durable_state::DurableStateOutcome,
  lifecycle::{PersistenceCommand, PersistenceConfig, PersistenceOutcome},
};
use fraktor_persistence_port::{
  durable_state::DurableStateRecord,
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayRead, ReplayResult, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId,
};
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemorySnapshotStore},
};
#[cfg(feature = "tokio")]
use tokio::time::sleep;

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

  for (pid, writer) in [("orders-1", "writer-a"), ("orders-2", "writer-b")] {
    let mut cfg = PersistenceConfig::new(pid.into(), writer.into());
    cfg.replay_page_size = 1;
    let mut reg =
      StdPersistenceBundle::file_plugin_registry(dir.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("reg");
    let mut actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone());

    let initial = StdPersistenceBundle::recover_actor(&driver, &mut reg, &cfg, &mut actor).expect("recover");
    assert_eq!(actor.phase(), EffectorPhase::Ready);
    assert!(matches!(initial.last(), Some(PersistenceOutcome::RecoveryCompleted { last_sequence_nr: 0, .. })));

    let p1 = StdPersistenceBundle::persist_events(
      &driver,
      &mut reg,
      &cfg,
      &mut actor,
      vec![event_rec(pid, b"e1"), event_rec(pid, b"e2")],
    )
    .expect("driver")
    .expect("persist");
    assert_eq!((p1.outcomes.len(), p1.commands.len(), actor.last_sequence_nr()), (2, 0, 2));

    driver
      .drive_snapshot_store(&mut reg, None, |s| s.save_snapshot_erased(snapshot_rec(pid, 2, b"snap-2")))
      .expect("driver")
      .expect("save snapshot");
    let p2 = StdPersistenceBundle::persist_events(&driver, &mut reg, &cfg, &mut actor, vec![event_rec(pid, b"e3")])
      .expect("driver")
      .expect("persist 3");
    assert_eq!((p2.outcomes.len(), p2.commands.len(), actor.last_sequence_nr()), (1, 0, 3));

    // Reopen file plugins and recover a fresh actor from snapshot + tail replay.
    drop(reg);
    let mut reopened =
      StdPersistenceBundle::file_plugin_registry(dir.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("reopen");
    let mut restarted = StdPersistenceBundle::persistent_actor::<String>(cfg.clone());
    let recovered = StdPersistenceBundle::recover_actor(&driver, &mut reopened, &cfg, &mut restarted).expect("recover");
    assert_eq!(restarted.phase(), EffectorPhase::Ready);
    assert_eq!(restarted.last_sequence_nr(), 3);
    assert!(recovered.iter().any(|o| matches!(o, PersistenceOutcome::SnapshotOffer(s) if s.sequence_nr == 2)));
    assert!(recovered
      .iter()
      .any(|o| matches!(o, PersistenceOutcome::RecoveredEvent(e) if e.sequence_nr == 3 && e.payload == b"e3")));

    // Durable state coordinator wired against the same std file plugin registry.
    let mut coord = StdPersistenceBundle::durable_state_coordinator(pid);
    let (inc, req, prepared) = coord.prepare_upsert(state_rec(pid, 1, b"s1")).expect("prepare upsert");
    let up_res =
      driver.drive_durable_state_store(&mut reopened, None, |s| s.upsert_object_erased(prepared)).expect("drive");
    assert!(matches!(coord.on_write_result(inc, req, up_res), DurableStateOutcome::Upserted { revision: 1, .. }));
    let mut coord2 = StdPersistenceBundle::durable_state_coordinator(pid);
    let (g_inc, g_req) = coord2.begin_get();
    let get_res = driver.drive_durable_state_store(&mut reopened, None, |s| s.get_object_erased(pid)).expect("drive");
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

  for (pid, writer) in [("async-1", "w-tokio-1"), ("async-2", "w-tokio-2")] {
    // 1. Async Tokio plugin registry wiring with TokioPersistenceBundle + TokioTaskSupervisor.
    let mut reg = TokioPersistenceBundle::plugin_registry();
    reg.register_journal(j_id.clone(), InMemoryJournal::new());
    reg.set_default_journal(j_id.clone());
    reg.register_snapshot_store(s_id.clone(), InMemorySnapshotStore::new());
    reg.set_default_snapshot_store(s_id.clone());
    reg.register_durable_state_store(d_id.clone(), InMemoryDurableStateStore::new());
    reg.set_default_durable_state_store(d_id.clone());

    let mut cfg = PersistenceConfig::new(pid.into(), writer.into());
    cfg.replay_page_size = 1;
    let mut actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone());
    let init_out = TokioPersistenceBundle::recover_actor(&driver, &mut reg, &cfg, &mut actor).await.expect("recover");
    assert_eq!(actor.phase(), EffectorPhase::Ready);
    assert!(matches!(init_out.last(), Some(PersistenceOutcome::RecoveryCompleted { last_sequence_nr: 0, .. })));

    let persisted = TokioPersistenceBundle::persist_events(
      &driver,
      &mut reg,
      &cfg,
      &mut actor,
      vec![event_rec(pid, b"t1"), event_rec(pid, b"t2")],
    )
    .await
    .expect("drive")
    .expect("persist");
    assert_eq!((persisted.outcomes.len(), persisted.commands.len(), actor.last_sequence_nr()), (2, 0, 2));

    let mut restarted = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone());
    let replayed =
      TokioPersistenceBundle::recover_actor(&driver, &mut reg, &cfg, &mut restarted).await.expect("recover 2");
    assert_eq!(restarted.last_sequence_nr(), 2);
    assert_eq!(replayed.iter().filter(|o| matches!(o, PersistenceOutcome::RecoveredEvent(_))).count(), 2);

    // Supervised Send + 'static dispatch of a kernel PersistenceCommand.
    let mut sup = TokioPersistenceBundle::task_supervisor(reg, driver.clone());
    let (_, cmds) = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone()).start();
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
    let mut file_reg =
      StdPersistenceBundle::file_plugin_registry(dir.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("files");
    let mut file_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone());
    TokioPersistenceBundle::recover_actor(&driver, &mut file_reg, &cfg, &mut file_actor).await.expect("file recover");
    TokioPersistenceBundle::persist_events(
      &driver,
      &mut file_reg,
      &cfg,
      &mut file_actor,
      vec![event_rec(pid, b"disk-1")],
    )
    .await
    .expect("drive")
    .expect("file persist");
    drop(file_reg);
    let mut file_reopened =
      StdPersistenceBundle::file_plugin_registry(dir.path(), j_id.clone(), s_id.clone(), d_id.clone()).expect("reopen");
    let mut file_restarted = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone());
    let disk_out = TokioPersistenceBundle::recover_actor(&driver, &mut file_reopened, &cfg, &mut file_restarted)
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
  fail_next_write: Arc<AtomicBool>,
  stall_highest: Arc<AtomicBool>,
}

impl FaultyJournal {
  fn new(stall_writes: Arc<AtomicBool>, fail_next_write: Arc<AtomicBool>, stall_highest: Arc<AtomicBool>) -> Self {
    Self { inner: InMemoryJournal::new(), stall_writes, fail_next_write, stall_highest }
  }
}

impl JournalPort for FaultyJournal {
  type DeleteFuture<'a> = ToggleFuture<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = ToggleFuture<Result<u64, JournalError>>;
  type ReplayFuture<'a> = ToggleFuture<ReplayResult>;
  type WriteFuture<'a> = ToggleFuture<WriteResult>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    if self.stall_writes.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    if self.fail_next_write.swap(false, Ordering::SeqCst) {
      return ToggleFuture::Ready(Some(Err(JournalError::IoFailure("transient write error".into()))));
    }
    let out = StdPersistenceBundle::sync_driver().drive(self.inner.write_messages(batches)).expect("in-memory write");
    ToggleFuture::Ready(Some(out))
  }

  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    let out = StdPersistenceBundle::sync_driver().drive(self.inner.replay_messages(read)).expect("in-memory replay");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_messages_to<'a>(&'a mut self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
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

  fn save_snapshot(&mut self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let out =
      StdPersistenceBundle::sync_driver().drive(self.inner.save_snapshot(snapshot)).expect("in-memory snap save");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_snapshot<'a>(
    &'a mut self,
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
    &'a mut self,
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

  let short_driver = StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_millis(15)));
  let cfg = PersistenceConfig::new("std-rec-faults".into(), "w-std".into());

  let mut rec_actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone());
  let rec_err = StdPersistenceBundle::recover_actor(&short_driver, &mut reg, &cfg, &mut rec_actor).unwrap_err();
  assert_eq!(rec_err, DriverError::TimedOut);
  assert_eq!(rec_actor.phase(), EffectorPhase::Stopped);
  assert_eq!(rec_actor.session_id(), 2);

  stall_snap.store(false, Ordering::SeqCst);
  let shutdown = DriverShutdown::new();
  shutdown.trigger();
  let shutdown_driver = SyncDriver::new().with_shutdown(shutdown);
  let mut sd_actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone());
  let sd_err = StdPersistenceBundle::recover_actor(&shutdown_driver, &mut reg, &cfg, &mut sd_actor).unwrap_err();
  assert_eq!(sd_err, DriverError::Shutdown);
  assert_eq!(sd_actor.phase(), EffectorPhase::Stopped);
  assert_eq!(sd_actor.session_id(), 2);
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

  let short_driver = StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_millis(15)));
  let ok_driver = StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_secs(5)));
  let cfg = PersistenceConfig::new("std-write-faults".into(), "w-std".into());
  let mut actor = StdPersistenceBundle::persistent_actor::<String>(cfg.clone());
  StdPersistenceBundle::recover_actor(&ok_driver, &mut reg, &cfg, &mut actor).expect("recover");

  fail_next_write.store(true, Ordering::SeqCst);
  let failed = StdPersistenceBundle::persist_events(
    &ok_driver,
    &mut reg,
    &cfg,
    &mut actor,
    vec![event_rec("std-write-faults", b"retryable")],
  )
  .expect("driver")
  .expect("persist");
  assert!(matches!(failed.outcomes.as_slice(), [PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }]));
  assert_eq!(
    failed.commands,
    vec![PersistenceCommand::ScheduleBackoff { attempt: 1, delay_millis: cfg.backoff_base_millis }]
  );
  assert_eq!(actor.phase(), EffectorPhase::Stopping);

  let resumed = StdPersistenceBundle::recover_actor(&ok_driver, &mut reg, &cfg, &mut actor).expect("resume");
  assert_eq!(actor.phase(), EffectorPhase::Ready);
  assert!(matches!(resumed.last(), Some(PersistenceOutcome::RecoveryCompleted { .. })));

  let session_before_to = actor.session_id();
  stall_writes.store(true, Ordering::SeqCst);
  let write_to = StdPersistenceBundle::persist_events(
    &short_driver,
    &mut reg,
    &cfg,
    &mut actor,
    vec![event_rec("std-write-faults", b"timeout")],
  )
  .unwrap_err();
  assert_eq!(write_to, DriverError::TimedOut);
  assert_eq!(actor.phase(), EffectorPhase::Stopping);
  assert_eq!(actor.session_id(), session_before_to + 1);

  stall_writes.store(false, Ordering::SeqCst);
  StdPersistenceBundle::recover_actor(&ok_driver, &mut reg, &cfg, &mut actor).expect("resume after timeout");
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  let ok = StdPersistenceBundle::persist_events(
    &ok_driver,
    &mut reg,
    &cfg,
    &mut actor,
    vec![event_rec("std-write-faults", b"after-recovery")],
  )
  .expect("driver")
  .expect("persist");
  assert_eq!((ok.outcomes.len(), ok.commands.len(), actor.last_sequence_nr()), (1, 0, 1));

  // A genuine stop request (not awaiting backoff) must stay Stopping on recover_actor.
  assert_eq!(actor.request_stop(), Some(PersistenceCommand::StopActor));
  assert!(StdPersistenceBundle::recover_actor(&ok_driver, &mut reg, &cfg, &mut actor).expect("noop").is_empty());
  assert_eq!(actor.phase(), EffectorPhase::Stopping);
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

  let short_driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_millis(15)));
  let cfg = PersistenceConfig::new("tokio-rec-faults".into(), "w-tokio".into());

  let mut rec_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone());
  let rec_err = TokioPersistenceBundle::recover_actor(&short_driver, &mut reg, &cfg, &mut rec_actor).await.unwrap_err();
  assert_eq!(rec_err, TokioDriverError::TimedOut);
  assert_eq!(rec_actor.phase(), EffectorPhase::Stopped);
  assert_eq!(rec_actor.session_id(), 2);

  stall_snap.store(false, Ordering::SeqCst);
  let shutdown = TokioDriverShutdown::new();
  shutdown.trigger();
  let shutdown_driver = TokioDriver::new().with_shutdown(shutdown);
  let mut sd_actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone());
  let sd_err =
    TokioPersistenceBundle::recover_actor(&shutdown_driver, &mut reg, &cfg, &mut sd_actor).await.unwrap_err();
  assert_eq!(sd_err, TokioDriverError::Shutdown);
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

  let short_driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_millis(15)));
  let ok_driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5)));
  let cfg = PersistenceConfig::new("tokio-write-faults".into(), "w-tokio".into());
  let mut actor = TokioPersistenceBundle::persistent_actor::<String>(cfg.clone());
  TokioPersistenceBundle::recover_actor(&ok_driver, &mut reg, &cfg, &mut actor).await.expect("recover");

  fail_next_write.store(true, Ordering::SeqCst);
  let failed = TokioPersistenceBundle::persist_events(
    &ok_driver,
    &mut reg,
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
    vec![PersistenceCommand::ScheduleBackoff { attempt: 1, delay_millis: cfg.backoff_base_millis }]
  );
  assert_eq!(actor.phase(), EffectorPhase::Stopping);

  TokioPersistenceBundle::recover_actor(&ok_driver, &mut reg, &cfg, &mut actor).await.expect("resume");
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  let session_before_to = actor.session_id();
  stall_writes.store(true, Ordering::SeqCst);
  let write_to = TokioPersistenceBundle::persist_events(
    &short_driver,
    &mut reg,
    &cfg,
    &mut actor,
    vec![event_rec("tokio-write-faults", b"timeout")],
  )
  .await
  .unwrap_err();
  assert_eq!(write_to, TokioDriverError::TimedOut);
  assert_eq!(actor.phase(), EffectorPhase::Stopping);
  assert_eq!(actor.session_id(), session_before_to + 1);

  stall_writes.store(false, Ordering::SeqCst);
  TokioPersistenceBundle::recover_actor(&ok_driver, &mut reg, &cfg, &mut actor).await.expect("resume after timeout");
  assert_eq!(actor.phase(), EffectorPhase::Ready);

  let ok = TokioPersistenceBundle::persist_events(
    &ok_driver,
    &mut reg,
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
  let cfg = PersistenceConfig::new("tokio-corr".into(), "w-corr".into());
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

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
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};

use fraktor_persistence::StdPersistenceBundle;
#[cfg(feature = "tokio")]
use fraktor_persistence::TokioPersistenceBundle;
#[cfg(feature = "tokio")]
use fraktor_persistence_adaptor_tokio::supervisor::TokioPersistenceResponse;
use fraktor_persistence_domain::effector::EffectorPhase;
use fraktor_persistence_kernel::{
  durable_state::DurableStateOutcome,
  lifecycle::{PersistenceConfig, PersistenceOutcome},
};
use fraktor_persistence_port::{
  durable_state::DurableStateRecord, journal::JournalRecord, snapshot::SnapshotRecord, PersistencePluginId,
};
use fraktor_persistence_testkit::dilated;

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
    assert_eq!((p1.len(), actor.last_sequence_nr()), (2, 2));

    driver
      .drive_snapshot_store(&mut reg, None, |s| s.save_snapshot_erased(snapshot_rec(pid, 2, b"snap-2")))
      .expect("driver")
      .expect("save snapshot");
    let p2 = StdPersistenceBundle::persist_events(&driver, &mut reg, &cfg, &mut actor, vec![event_rec(pid, b"e3")])
      .expect("driver")
      .expect("persist 3");
    assert_eq!((p2.len(), actor.last_sequence_nr()), (1, 3));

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
    assert_eq!((persisted.len(), actor.last_sequence_nr()), (2, 2));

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

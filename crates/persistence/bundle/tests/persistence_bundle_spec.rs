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

//! End-to-end integration tests for [`PersistenceBundle`] wiring file-based and Tokio-backed
//! plugins onto the actor-based `Persistence` extension (#2587, #2799).

use std::{
  env, fs,
  num::NonZeroUsize,
  path::{Path, PathBuf},
  process,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  drop_one_by_one::DropOneByOne,
  message::Message,
};
use fraktor_persistence::PersistenceBundle;
#[cfg(feature = "tokio")]
use fraktor_persistence_adaptor_tokio::TokioPluginExecutor;
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup},
  journal::protocol::{AtomicWrite, PersistentEnvelope, ReplayMessages, ReplayResponse, WriteMessages, WriteResponse},
  snapshot::protocol::{LoadSnapshot, LoadSnapshotResult, SaveSnapshot, SaveSnapshotSuccess, SnapshotMetadata},
};
use fraktor_persistence_port::snapshot::SnapshotSelection;
use fraktor_persistence_testkit::dilated;
#[cfg(feature = "tokio")]
use fraktor_persistence_testkit::memory::{InMemoryJournal, InMemorySnapshotStore};
use fraktor_testkit::test_kit::TestProbe;
#[cfg(feature = "tokio")]
use tokio::runtime::Builder;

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
    drop(fs::remove_dir_all(&self.0));
  }
}

fn system_with_persistence(name: &str, persistence: PersistenceSetup) -> ActorSystem {
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn file_persistence_setup_persists_replays_and_snapshots_across_restart() {
  let root = TempDir::new("file-bundle");

  let entities = ["agg-1", "agg-2"];
  {
    let setup = PersistenceBundle::file_persistence_setup(root.path(), "bundle.journal", "bundle.snapshot");
    let mut system = system_with_persistence("BundleWrite", setup);
    persist_entities(&mut system, &entities);
    // The drop of a system does not wait for its end, and its plugins own their files until then.
    system.terminate().await_result(dilated(Duration::from_secs(5)));
  }

  {
    let setup = PersistenceBundle::file_persistence_setup(root.path(), "bundle.journal", "bundle.snapshot");
    let mut system = system_with_persistence("BundleRecover", setup);
    let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
    let journal = persistence.journal_for("").expect("default journal");
    let snapshot_store = persistence.snapshot_store_for("").expect("default snapshot store");
    let mut probe = TestProbe::new(&mut system);

    for (idx, entity_id) in entities.into_iter().enumerate() {
      let seq = (idx + 1) as u64;
      journal.tell(
        ReplayMessages {
          from_sequence_nr: 1,
          to_sequence_nr: u64::MAX,
          max: u64::MAX,
          persistence_id: String::from(entity_id),
          persistent_actor: probe.ref_handle(),
        },
        probe.ref_handle(),
      );
      assert!(matches!(probe.expect_msg_type::<ReplayResponse>(), ReplayResponse::ReplayedMessage(_)));
      assert!(matches!(
        probe.expect_msg_type::<ReplayResponse>(),
        ReplayResponse::RecoverySuccess { highest_sequence_nr } if highest_sequence_nr == seq
      ));

      snapshot_store.tell(
        LoadSnapshot {
          persistence_id: String::from(entity_id),
          criteria: SnapshotSelection::latest(),
          to_sequence_nr: u64::MAX,
        },
        probe.ref_handle(),
      );
      let loaded = probe.expect_msg_type::<LoadSnapshotResult>();
      assert_eq!(loaded.snapshot.expect("recovered snapshot").metadata.sequence_nr, seq);
    }
    system.terminate().await_result(dilated(Duration::from_secs(5)));
  }
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_plugin_builders_wire_into_persistence_setup() {
  let runtime = Builder::new_multi_thread().worker_threads(1).enable_time().build().expect("rt");
  let handle = runtime.handle().clone();
  let setup = PersistenceSetup::new()
    .with_plugin("tokio.j", PersistenceBundle::tokio_journal_plugin(handle.clone(), InMemoryJournal::new))
    .with_default_journal("tokio.j")
    .with_plugin("tokio.s", PersistenceBundle::tokio_snapshot_store_plugin(handle, InMemorySnapshotStore::new))
    .with_default_snapshot_store("tokio.s");
  let system = system_with_persistence("BundleTokio", setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  for plugin_id in ["", "tokio.j"] {
    assert!(persistence.journal_for(plugin_id).is_ok());
  }
  for plugin_id in ["", "tokio.s"] {
    assert!(persistence.snapshot_store_for(plugin_id).is_ok());
  }
  system.terminate();
  runtime.shutdown_timeout(dilated(Duration::from_secs(5)));
}

fn persist_entities(system: &mut ActorSystem, entities: &[&str]) {
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  let journal = persistence.journal_for("").expect("default journal");
  let snapshot_store = persistence.snapshot_store_for("").expect("default snapshot store");
  let mut probe = TestProbe::new(system);

  for (idx, entity_id) in entities.iter().copied().enumerate() {
    let seq = (idx + 1) as u64;
    let repr = PersistentRepr {
      persistence_id: entity_id.into(),
      sequence_nr: seq,
      writer_uuid: "w1".into(),
      timestamp_millis: 0,
      manifest: Default::default(),
      tags: Vec::new(),
      deleted: false,
      payload: Message::new(format!("evt-{seq}")),
      sender: None,
    };
    let batch = AtomicWrite::new(vec![Arc::new(repr)]).expect("batch");
    journal.tell(
      WriteMessages {
        messages: DropOneByOne(vec![PersistentEnvelope::Atomic(batch)]),
        persistent_actor: probe.ref_handle(),
        actor_instance_id: seq as i32,
        bypass_circuit_breaker: false,
      },
      probe.ref_handle(),
    );
    assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessagesSuccessful));
    assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessageSuccess { .. }));

    snapshot_store.tell(
      SaveSnapshot {
        metadata: SnapshotMetadata { persistence_id: String::from(entity_id), sequence_nr: seq, timestamp_millis: 100 },
        snapshot: Message::new(format!("snap-{seq}")),
      },
      probe.ref_handle(),
    );
    assert_eq!(probe.expect_msg_type::<SaveSnapshotSuccess>().metadata.sequence_nr, seq);
  }
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_owned_bundle_plugins_persist_and_drain_on_system_termination() {
  let executor = TokioPluginExecutor::new(NonZeroUsize::MIN).expect("worker");
  let setup = PersistenceSetup::new()
    .with_plugin("owned.j", PersistenceBundle::tokio_owned_journal_plugin(&executor, InMemoryJournal::new))
    .with_default_journal("owned.j")
    .with_plugin("owned.s", PersistenceBundle::tokio_owned_snapshot_store_plugin(&executor, InMemorySnapshotStore::new))
    .with_default_snapshot_store("owned.s");
  let mut system = system_with_persistence("OwnedPlugins", setup);
  persist_entities(&mut system, &["owned"]);
  system.terminate().await_result(dilated(Duration::from_secs(5)));
  executor.shutdown_and_wait().expect("workers stopped");
}

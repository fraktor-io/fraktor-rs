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

//! Recovery from file plugins after retention deleted old events and snapshots.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};

use fraktor_persistence::StdPersistenceBundle;
use fraktor_persistence_adaptor_std::{driver::SyncDriver, StdPluginRegistry};
use fraktor_persistence_domain::event_sourcing::{Recovery, RetentionCriteria, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor,
};
use fraktor_persistence_port::{
  journal::{JournalRecord, WriterUuid},
  snapshot::SnapshotRecord,
  PersistencePluginId,
};
use fraktor_persistence_testkit::dilated;

const PID: &str = "orders";

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

/// A writer for one incarnation of the actor.
fn new_writer() -> WriterUuid {
  static WRITERS: AtomicU64 = AtomicU64::new(1);
  WriterUuid::new(format!("w-{}", WRITERS.fetch_add(1, Ordering::Relaxed))).expect("not empty")
}

struct TempDir(PathBuf);

impl TempDir {
  fn new() -> Self {
    let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-snapshot-retention-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  /// Snapshot files, the oldest first.
  fn snapshot_files(&self) -> Vec<PathBuf> {
    let mut files = Vec::new();
    collect_snapshots(&self.0, &mut files);
    files.sort();
    files
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

fn collect_snapshots(dir: &Path, files: &mut Vec<PathBuf>) {
  for entry in fs::read_dir(dir).expect("list the store") {
    let path = entry.expect("a store entry").path();
    if path.is_dir() {
      collect_snapshots(&path, files);
    } else if path.extension().is_some_and(|extension| extension == "snap") {
      files.push(path);
    }
  }
}

struct Entity {
  dir: TempDir,
  driver: SyncDriver,
  plugins: StdPluginRegistry,
  config: PersistenceConfig,
  actor: PersistentActor<String>,
}

impl Entity {
  /// Stores `events` events, and a snapshot whenever `retention` recommends one.
  fn new(retention: Option<RetentionCriteria>, events: u64) -> Self {
    let dir = TempDir::new();
    let id = |name| PersistencePluginId::new(name).expect("a plugin id");
    let plugins = StdPersistenceBundle::file_plugin_registry(&dir.0, id("journal"), id("snapshot"), id("state"));
    let mut config = PersistenceConfig::new(PID.into());
    config.retention = retention.expect("valid retention");
    let actor = StdPersistenceBundle::persistent_actor(config.clone(), new_writer());
    let driver = StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_secs(5)));
    let mut entity = Self { dir, driver, plugins: plugins.expect("file plugins"), config, actor };
    entity.recover(Recovery::Default).expect("an empty store recovers");
    for _ in 0..events {
      entity.persist();
    }
    entity
  }

  fn persist(&mut self) {
    let Self { driver, plugins, config, actor, .. } = self;
    let persisted = StdPersistenceBundle::persist_events(driver, plugins, config, actor, vec![event()]);
    persisted.expect("driver").expect("stored");
    if self.actor.snapshot_recommended() {
      self.save_snapshot(self.actor.last_sequence_nr());
    }
  }

  fn save_snapshot(&mut self, sequence_nr: u64) {
    let saved =
      self.driver.drive_snapshot_store(&self.plugins, None, |store| store.save_snapshot_erased(snapshot(sequence_nr)));
    let session = self.actor.session_id();
    let (_, mut commands) = self.actor.on_snapshot_saved(session, sequence_nr, saved.expect("driver"), false);
    while let Some(command) = commands.pop() {
      commands.extend(self.delete(command));
    }
  }

  fn delete(&mut self, command: PersistenceCommand) -> Option<PersistenceCommand> {
    match command {
      | PersistenceCommand::DeleteMessages { session_id, to_sequence_nr, .. } => {
        let deleted = self
          .driver
          .drive_journal(&self.plugins, None, |journal| journal.delete_messages_to_erased(PID, to_sequence_nr));
        self.actor.on_messages_deleted(session_id, to_sequence_nr, &deleted.expect("driver"), false)
      },
      | PersistenceCommand::DeleteSnapshots { session_id, selection, .. } => {
        let deleted =
          self.driver.drive_snapshot_store(&self.plugins, None, |store| store.delete_snapshots_erased(PID, selection));
        deleted.expect("driver").expect("deleted");
        self.actor.on_snapshots_deleted(session_id);
        None
      },
      | other => panic!("expected a deletion, got {other:?}"),
    }
  }

  /// Recovers in a new actor, and returns the offered snapshot and the replayed events.
  fn recover(&mut self, recovery: Recovery) -> Result<(Option<u64>, Vec<u64>), String> {
    self.config.recovery = recovery;
    self.actor = StdPersistenceBundle::persistent_actor(self.config.clone(), new_writer());
    let Self { driver, plugins, config, actor, .. } = self;
    let outcomes = StdPersistenceBundle::recover_actor(driver, plugins, config, actor).expect("driver");
    let (mut offered, mut replayed) = (None, Vec::new());
    for outcome in outcomes {
      match outcome {
        | PersistenceOutcome::SnapshotOffer(snapshot) => offered = Some(snapshot.sequence_nr),
        | PersistenceOutcome::RecoveredEvent(event) => replayed.push(event.sequence_nr),
        | PersistenceOutcome::RecoveryCompleted { .. } => {},
        | failure => return Err(format!("{failure:?}")),
      }
    }
    Ok((offered, replayed))
  }
}

fn event() -> JournalRecord {
  JournalRecord {
    persistence_id: PID.into(),
    sequence_nr: 0,
    payload: b"event".to_vec(),
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

fn snapshot(sequence_nr: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: PID.into(),
    sequence_nr,
    timestamp_millis: sequence_nr,
    payload: b"state".to_vec(),
    serializer_id: 1,
    manifest: String::new(),
  }
}

fn up_to(to_sequence_nr: u64) -> Recovery {
  Recovery::Custom { from_snapshot: SnapshotSelectionCriteria::LATEST, to_sequence_nr, replay_max: u64::MAX }
}

#[test]
fn should_keep_the_snapshot_that_the_remaining_events_start_from() {
  let mut entity = Entity::new(RetentionCriteria::snapshot_every(10, 1, true), 20);
  assert_eq!(entity.recover(up_to(15)), Ok((Some(10), vec![11, 12, 13, 14, 15])));
  assert_eq!(entity.recover(Recovery::Default), Ok((Some(20), vec![])));
}

#[test]
fn should_recover_from_an_older_snapshot_when_the_newest_ones_are_damaged() {
  let mut entity = Entity::new(RetentionCriteria::snapshot_every(10, 1, true), 20);
  let newest = entity.dir.snapshot_files().pop().expect("a snapshot");
  fs::write(newest, b"damaged").expect("damage the newest snapshot");
  assert_eq!(entity.recover(Recovery::Default), Ok((Some(10), (11..=20).collect())));
}

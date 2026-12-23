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

//! `replay_max` over a file journal that keeps deleted rows (`InmemJournal.scala:128-137, 187-190`).

use std::{env, fs, path::PathBuf, process, time::Duration};

use fraktor_persistence::StdPersistenceBundle;
use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::lifecycle::{PersistenceConfig, PersistenceOutcome};
use fraktor_persistence_port::{
  journal::{JournalRecord, WriterUuid},
  PersistencePluginId,
};
use fraktor_persistence_testkit::dilated;

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

fn event(number: u8) -> JournalRecord {
  JournalRecord {
    persistence_id: "orders".into(),
    sequence_nr: 0,
    payload: vec![number],
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 100,
    tags: Vec::new(),
    deleted: false,
  }
}

fn writer_uuid(name: &str) -> WriterUuid {
  WriterUuid::new(name).expect("not empty")
}

#[test]
fn a_limited_recovery_replays_the_first_events_that_still_exist() {
  let dir = TempDir(env::temp_dir().join(format!("fraktor-replay-max-{}", process::id())));
  let id = |name: &str| PersistencePluginId::new(name).expect("plugin id");
  let registry =
    StdPersistenceBundle::file_plugin_registry(&dir.0, id("journal"), id("snapshot"), id("state")).expect("registry");
  let driver = StdPersistenceBundle::sync_driver_with_timeout(dilated(Duration::from_secs(5)));
  let mut config = PersistenceConfig::new("orders".into());
  config.replay_page_size = 4;

  let mut writer = StdPersistenceBundle::persistent_actor::<String>(config.clone(), writer_uuid("writer"));
  StdPersistenceBundle::recover_actor(&driver, &registry, &config, &mut writer).expect("recover");
  StdPersistenceBundle::persist_events(&driver, &registry, &config, &mut writer, (1..=10).map(event).collect())
    .expect("driver")
    .expect("persist");
  driver
    .drive_journal(&registry, None, |journal| journal.delete_messages_to_erased("orders", 6))
    .expect("driver")
    .expect("delete");

  config.recovery =
    Recovery::Custom { from_snapshot: SnapshotSelectionCriteria::NONE, to_sequence_nr: u64::MAX, replay_max: 3 };
  let mut reader = StdPersistenceBundle::persistent_actor::<String>(config.clone(), writer_uuid("reader"));
  let outcomes = StdPersistenceBundle::recover_actor(&driver, &registry, &config, &mut reader).expect("recover");
  let replayed: Vec<u64> = outcomes
    .iter()
    .filter_map(|outcome| match outcome {
      | PersistenceOutcome::RecoveredEvent(record) => Some(record.sequence_nr),
      | _ => None,
    })
    .collect();
  assert_eq!(replayed, [7, 8, 9]);
  let Some(PersistenceOutcome::RecoveryCompleted { highest_sequence_nr, last_sequence_nr }) = outcomes.last() else {
    panic!("the recovery did not complete: {outcomes:?}");
  };
  assert_eq!((*highest_sequence_nr, *last_sequence_nr), (10, 10), "the limit does not change the next number");
}

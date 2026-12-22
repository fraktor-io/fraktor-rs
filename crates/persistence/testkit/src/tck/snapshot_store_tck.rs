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

//! Reusable third-party Plugin TCK conformance suite for [`SnapshotStorePort`].

use fraktor_persistence_kernel::resolve_snapshot_store;
use fraktor_persistence_port::{
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId,
};

use crate::{
  memory::InMemoryPluginRegistry,
  tck::{
    driver::{drive_mode, plugin_id},
    TckMode,
  },
};

enum SnapshotTarget<S> {
  Direct(S),
  Registry { registry: Box<InMemoryPluginRegistry>, id: PersistencePluginId },
}

impl<S: SnapshotStorePort> SnapshotTarget<S> {
  fn new(mode: TckMode, store: S) -> Self {
    if !mode.uses_registry() {
      return Self::Direct(store);
    }
    let id = plugin_id("tck.snapshot");
    let mut registry = Box::new(InMemoryPluginRegistry::new());
    registry.register_snapshot_store(id.clone(), store);
    registry.set_default_snapshot_store(id.clone());
    Self::Registry { registry, id }
  }

  fn load(&mut self, mode: TckMode, pid: &str, c: SnapshotSelection) -> Result<Option<SnapshotRecord>, SnapshotError> {
    match self {
      | Self::Direct(s) => drive_mode(mode, s.load_snapshot(pid, c)),
      | Self::Registry { registry, id } => {
        let erased = resolve_snapshot_store(registry.as_mut(), Some(id)).expect("registered snapshot store");
        drive_mode(mode, erased.load_snapshot_erased(pid, c))
      },
    }
  }

  fn save(&mut self, mode: TckMode, rec: SnapshotRecord) -> Result<(), SnapshotError> {
    match self {
      | Self::Direct(s) => drive_mode(mode, s.save_snapshot(rec)),
      | Self::Registry { registry, id } => {
        let erased = resolve_snapshot_store(registry.as_mut(), Some(id)).expect("registered snapshot store");
        drive_mode(mode, erased.save_snapshot_erased(rec))
      },
    }
  }

  fn delete_one(&mut self, mode: TckMode, pid: &str, seq: u64, ts: Option<u64>) -> Result<(), SnapshotError> {
    match self {
      | Self::Direct(s) => drive_mode(mode, s.delete_snapshot(pid, seq, ts)),
      | Self::Registry { registry, id } => {
        let erased = resolve_snapshot_store(registry.as_mut(), Some(id)).expect("registered snapshot store");
        drive_mode(mode, erased.delete_snapshot_erased(pid, seq, ts))
      },
    }
  }

  fn delete_many(&mut self, mode: TckMode, pid: &str, c: SnapshotSelection) -> Result<(), SnapshotError> {
    match self {
      | Self::Direct(s) => drive_mode(mode, s.delete_snapshots(pid, c)),
      | Self::Registry { registry, id } => {
        let erased = resolve_snapshot_store(registry.as_mut(), Some(id)).expect("registered snapshot store");
        drive_mode(mode, erased.delete_snapshots_erased(pid, c))
      },
    }
  }

  fn drop_unpolled_save(&mut self, rec: SnapshotRecord) {
    match self {
      | Self::Direct(s) => drop(s.save_snapshot(rec)),
      | Self::Registry { registry, id } => {
        let erased = resolve_snapshot_store(registry.as_mut(), Some(id)).expect("registered snapshot store");
        drop(erased.save_snapshot_erased(rec));
      },
    }
  }
}

/// Reusable conformance test suite verifying any [`SnapshotStorePort`] implementation against
/// Apache Pekko v2.0.0 and `#941` port contracts.
pub struct SnapshotStoreTck;

impl SnapshotStoreTck {
  /// Runs the full snapshot store conformance suite across all four [`TckMode`] routes.
  ///
  /// # Panics
  ///
  /// Panics if the supplied [`SnapshotStorePort`] violates any conformance invariant.
  pub fn run<S: SnapshotStorePort>(mut factory: impl FnMut() -> S) {
    for mode in TckMode::all() {
      Self::run_mode(mode, &mut factory);
    }
  }

  /// Runs the full snapshot store conformance suite for a single [`TckMode`] route.
  ///
  /// # Panics
  ///
  /// Panics if the supplied [`SnapshotStorePort`] violates any conformance invariant.
  pub fn run_mode<S: SnapshotStorePort>(mode: TckMode, mut factory: impl FnMut() -> S) {
    let mut target = SnapshotTarget::new(mode, factory());
    target.drop_unpolled_save(snap("lazy", 1, 10));
    assert_eq!(target.load(mode, "lazy", SnapshotSelection::latest()).expect("load empty"), None);
    assert_eq!(target.load(mode, "lazy", SnapshotSelection::none()).expect("load none"), None);

    for (pid, seq, ts) in [("a", 1, 10), ("a", 2, 20), ("a", 2, 30), ("a", 4, 40), ("b", 9, 90)] {
      target.save(mode, snap(pid, seq, ts)).expect("save snapshot");
    }
    let max2 = SnapshotSelection {
      min_sequence_nr: 0,
      max_sequence_nr: 2,
      min_timestamp_millis: 0,
      max_timestamp_millis: u64::MAX,
    };
    let exact =
      SnapshotSelection { min_sequence_nr: 2, max_sequence_nr: 2, min_timestamp_millis: 20, max_timestamp_millis: 20 };
    assert_eq!(target.load(mode, "a", SnapshotSelection::latest()).expect("load latest"), Some(snap("a", 4, 40)));
    assert_eq!(target.load(mode, "a", max2).expect("load max2"), Some(snap("a", 2, 30)));
    assert_eq!(target.load(mode, "a", exact).expect("load exact"), Some(snap("a", 2, 20)));

    target.delete_one(mode, "a", 2, Some(999)).expect("delete wrong ts");
    assert_eq!(target.load(mode, "a", max2).expect("load after wrong ts"), Some(snap("a", 2, 30)));
    target.delete_one(mode, "a", 2, Some(30)).expect("delete exact ts");
    assert_eq!(target.load(mode, "a", max2).expect("load after exact ts"), Some(snap("a", 2, 20)));
    target.delete_one(mode, "a", 1, None).expect("delete seq 1");

    let range = SnapshotSelection {
      min_sequence_nr: 2,
      max_sequence_nr: 4,
      min_timestamp_millis: 0,
      max_timestamp_millis: u64::MAX,
    };
    target.delete_many(mode, "a", range).expect("delete range");
    assert_eq!(target.load(mode, "a", SnapshotSelection::latest()).expect("load after delete range"), None);
    assert_eq!(target.load(mode, "b", SnapshotSelection::latest()).expect("load b"), Some(snap("b", 9, 90)));
  }
}

fn snap(pid: &str, seq: u64, ts: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: ts,
    payload: ts.to_be_bytes().to_vec(),
    serializer_id: 7,
    manifest: "snap".into(),
  }
}

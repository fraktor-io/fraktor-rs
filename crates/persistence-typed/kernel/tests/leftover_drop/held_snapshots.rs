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

//! A snapshot store that answers when the test says so.

use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_persistence_port::snapshot::{SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_persistence_testkit::fault::WakeGate;
use fraktor_persistence_testkit::memory::InMemorySnapshotStore;

use crate::state_sourced_effector::now;

/// A call that waits for [`HeldSnapshots::answer`].
#[derive(Clone, Copy, Eq, PartialEq)]
enum Call {
  Load,
  Save,
}

#[derive(Default)]
struct Shared {
  memory: InMemorySnapshotStore,
  open: Mutex<Option<(Call, WakeGate)>>,
}

/// Holds every save, and every load that finds a snapshot, until [`Self::answer`].
#[derive(Clone, Default)]
pub(super) struct HeldSnapshots(Arc<Shared>);

impl HeldSnapshots {
  /// Stores a snapshot of the first event of `persistence_id` at once.
  pub(super) fn store(&self, persistence_id: &str, payload: &[u8], serializer_id: i32) {
    let record = SnapshotRecord {
      persistence_id: persistence_id.to_owned(),
      sequence_nr: 1,
      timestamp_millis: 0,
      payload: payload.to_vec(),
      serializer_id,
      manifest: String::new(),
    };
    assert_eq!(now(self.0.memory.save_snapshot(record)), Ok(()));
  }

  /// Lets the open call do its work.
  pub(super) fn answer(&self) {
    let (_, gate) = self.lock().take().expect("a call is waiting");
    gate.release();
  }

  pub(super) fn is_loading(&self) -> bool {
    self.is_open(Call::Load)
  }

  pub(super) fn is_saving(&self) -> bool {
    self.is_open(Call::Save)
  }

  fn is_open(&self, call: Call) -> bool {
    self.lock().as_ref().is_some_and(|(open, _)| *open == call)
  }

  /// Lets the next call of the memory wait.
  fn hold(&self, call: Call) {
    let gate = WakeGate::new();
    self.0.memory.arm_gate(gate.clone());
    *self.lock() = Some((call, gate));
  }

  fn lock(&self) -> MutexGuard<'_, Option<(Call, WakeGate)>> {
    self.0.open.lock().expect("no panic holds the open call")
  }
}

impl SnapshotStorePort for HeldSnapshots {
  type DeleteFuture<'a> = <InMemorySnapshotStore as SnapshotStorePort>::DeleteFuture<'a>;
  type DeleteManyFuture<'a> = <InMemorySnapshotStore as SnapshotStorePort>::DeleteManyFuture<'a>;
  type LoadFuture<'a> = <InMemorySnapshotStore as SnapshotStorePort>::LoadFuture<'a>;
  type SaveFuture<'a> = <InMemorySnapshotStore as SnapshotStorePort>::SaveFuture<'a>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    if self.0.memory.snapshot_count(persistence_id) > 0 {
      self.hold(Call::Load);
    }
    self.0.memory.load_snapshot(persistence_id, criteria)
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    self.hold(Call::Save);
    self.0.memory.save_snapshot(snapshot)
  }

  fn delete_snapshot<'a>(&'a self, id: &'a str, sequence_nr: u64, timestamp: Option<u64>) -> Self::DeleteFuture<'a> {
    self.0.memory.delete_snapshot(id, sequence_nr, timestamp)
  }

  fn delete_snapshots<'a>(&'a self, id: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    self.0.memory.delete_snapshots(id, criteria)
  }
}

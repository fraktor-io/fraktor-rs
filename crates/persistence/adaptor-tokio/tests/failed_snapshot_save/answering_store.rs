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

//! A snapshot store that keeps its snapshots in memory and leaves each save open until the test answers it.

use std::{
  collections::BTreeMap,
  future::Future,
  pin::Pin,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex, MutexGuard,
  },
};

use fraktor_persistence_adaptor_tokio::TokioPluginRegistry;
use fraktor_persistence_port::{
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId,
};
use tokio::sync::oneshot;

type Operation<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// How the store ends a save.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SaveEnd {
  Saved,
  Failed,
  /// The store has the data, but answers with an error.
  FailedButStored,
  Panicked,
}

#[derive(Default)]
struct StoreState {
  snapshots: Vec<SnapshotRecord>,
  /// The open saves by the timestamp of their snapshot.
  open: BTreeMap<u64, oneshot::Sender<SaveEnd>>,
  deletions: Vec<u64>,
  deletions_fail: bool,
  /// Whether a deletion of one sequence number stays open until the test answers it.
  deletions_wait: bool,
  /// The open deletions, each with its sequence number.
  open_deletions: Vec<(u64, oneshot::Sender<()>)>,
  /// The sequence numbers of the deletions that have ended.
  ended_deletions: Vec<u64>,
  /// Blocks the thread of the next save, which then ends at once, until the test drops the other end.
  save_block: Option<Receiver<()>>,
  /// Blocks the thread of the next bulk deletion until the test drops the other end.
  block: Option<Receiver<()>>,
}

#[derive(Clone, Default)]
pub(crate) struct AnsweringStore(Arc<Mutex<StoreState>>);

impl AnsweringStore {
  /// A store whose deletions of one sequence number fail and delete nothing.
  pub(crate) fn with_failing_deletions() -> Self {
    let store = Self::default();
    store.state().deletions_fail = true;
    store
  }

  pub(crate) fn registry(&self) -> TokioPluginRegistry {
    let mut registry = TokioPluginRegistry::new();
    let id = PersistencePluginId::new("answering.snapshots").expect("plugin id");
    registry.register_snapshot_store(id.clone(), self.clone());
    registry.set_default_snapshot_store(id);
    registry
  }

  fn state(&self) -> MutexGuard<'_, StoreState> {
    self.0.lock().expect("store")
  }

  /// Ends the open save of the snapshot with `timestamp`.
  pub(crate) fn answer(&self, timestamp: u64, end: SaveEnd) {
    let answer = self.state().open.remove(&timestamp).expect("an open save");
    answer.send(end).expect("the save goes on");
  }

  /// Keeps each deletion of one sequence number open until the test answers it.
  pub(crate) fn hold_deletions(&self) {
    self.state().deletions_wait = true;
  }

  /// Ends the oldest open deletion of `sequence_nr`.
  pub(crate) fn answer_deletion(&self, sequence_nr: u64) {
    let mut state = self.state();
    let oldest = state.open_deletions.iter().position(|(open, _)| *open == sequence_nr).expect("an open deletion");
    let (_, answer) = state.open_deletions.remove(oldest);
    answer.send(()).expect("the deletion goes on");
  }

  /// Makes the next bulk deletion block its thread until the result is dropped.
  pub(crate) fn block_bulk_deletion(&self) -> Sender<()> {
    let (release, block) = channel();
    self.state().block = Some(block);
    release
  }

  /// Makes the next save block its thread until the result is dropped, and then succeed at once.
  pub(crate) fn block_save(&self) -> Sender<()> {
    let (release, block) = channel();
    self.state().save_block = Some(block);
    release
  }

  /// Whether a save has taken the block.
  pub(crate) fn has_blocked_save(&self) -> bool {
    self.state().save_block.is_none()
  }

  /// Whether a bulk deletion has taken the block.
  pub(crate) fn is_blocked(&self) -> bool {
    self.state().block.is_none()
  }

  pub(crate) fn has_open_save(&self, timestamp: u64) -> bool {
    self.state().open.contains_key(&timestamp)
  }

  /// The timestamps of the stored snapshots.
  pub(crate) fn timestamps(&self) -> Vec<u64> {
    self.state().snapshots.iter().map(|snapshot| snapshot.timestamp_millis).collect()
  }

  /// The sequence numbers of the deletions that the store has received.
  pub(crate) fn deletions(&self) -> Vec<u64> {
    self.state().deletions.clone()
  }

  /// The sequence numbers of the deletions that have ended.
  pub(crate) fn ended_deletions(&self) -> Vec<u64> {
    self.state().ended_deletions.clone()
  }
}

impl SnapshotStorePort for AnsweringStore {
  type DeleteFuture<'a> = Operation<'a, Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Operation<'a, Result<(), SnapshotError>>;
  type LoadFuture<'a> = Operation<'a, Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Operation<'a, Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    Box::pin(async move {
      let state = self.state();
      let own = state.snapshots.iter().filter(|snapshot| snapshot.persistence_id == persistence_id);
      Ok(own.max_by_key(|snapshot| (snapshot.sequence_nr, snapshot.timestamp_millis)).cloned())
    })
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(async move {
      let block = self.state().save_block.take();
      if let Some(block) = block {
        block.recv().ok();
        self.state().snapshots.push(snapshot);
        return Ok(());
      }
      let (answer, answered) = oneshot::channel();
      self.state().open.insert(snapshot.timestamp_millis, answer);
      let end = answered.await.expect("the test answers");
      assert_ne!(end, SaveEnd::Panicked, "the plugin panics");
      if end != SaveEnd::Failed {
        self.state().snapshots.push(snapshot);
      }
      if end == SaveEnd::Saved {
        Ok(())
      } else {
        Err(SnapshotError::IoFailure("the save fails".into()))
      }
    })
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    Box::pin(async move {
      let held = {
        let mut state = self.state();
        state.deletions.push(sequence_nr);
        state.deletions_wait.then(|| {
          let (answer, held) = oneshot::channel();
          state.open_deletions.push((sequence_nr, answer));
          held
        })
      };
      if let Some(held) = held {
        held.await.expect("the test answers");
      }
      let mut state = self.state();
      state.ended_deletions.push(sequence_nr);
      if state.deletions_fail {
        return Err(SnapshotError::IoFailure("the deletion fails".into()));
      }
      state.snapshots.retain(|snapshot| {
        snapshot.persistence_id != persistence_id
          || snapshot.sequence_nr != sequence_nr
          || timestamp_millis.is_some_and(|timestamp| snapshot.timestamp_millis != timestamp)
      });
      Ok(())
    })
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    Box::pin(async move {
      let block = self.state().block.take();
      if let Some(block) = block {
        block.recv().ok();
      }
      Ok(())
    })
  }
}

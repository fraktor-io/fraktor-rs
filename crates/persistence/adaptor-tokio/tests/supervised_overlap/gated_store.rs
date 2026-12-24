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

//! Plugins whose calls stay open until the test answers them.

use std::{
  future::{ready, Future},
  pin::Pin,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex, MutexGuard,
  },
};

use fraktor_persistence_adaptor_tokio::TokioPluginRegistry;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId,
};
use tokio::sync::oneshot;

type Operation<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A call that the store has received.
pub(crate) struct ReceivedCall {
  pub(crate) kind: &'static str,
  pub(crate) persistence_id: String,
  pub(crate) is_finished: bool,
  /// Dropping it answers the call.
  answer: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
struct StoreState {
  received: Vec<ReceivedCall>,
  blocks: Vec<(&'static str, String, Receiver<()>)>,
}

/// Records the calls in the order in which it receives them.
#[derive(Clone, Default)]
pub(crate) struct GatedStore(Arc<Mutex<StoreState>>);

impl GatedStore {
  pub(crate) fn registry(&self) -> TokioPluginRegistry {
    let mut registry = TokioPluginRegistry::new();
    let journal = PersistencePluginId::new("gated.journal").expect("plugin id");
    registry.register_journal(journal.clone(), self.clone());
    registry.set_default_journal(journal);
    let snapshots = PersistencePluginId::new("gated.snapshots").expect("plugin id");
    registry.register_snapshot_store(snapshots.clone(), self.clone());
    registry.set_default_snapshot_store(snapshots);
    let states = PersistencePluginId::new("gated.states").expect("plugin id");
    registry.register_durable_state_store(states.clone(), self.clone());
    registry.set_default_durable_state_store(states);
    registry
  }

  fn state(&self) -> MutexGuard<'_, StoreState> {
    self.0.lock().expect("store")
  }

  pub(crate) fn received<T>(&self, map: impl Fn(&ReceivedCall) -> T) -> Vec<T> {
    self.state().received.iter().map(map).collect()
  }

  /// Whether the store has the call and nobody has answered it.
  pub(crate) fn is_open(&self, kind: &'static str, persistence_id: &str) -> bool {
    self.state().received.iter().any(|call| call.is_open(kind, persistence_id))
  }

  /// Answers the oldest open call of `kind` for `persistence_id`.
  pub(crate) fn answer(&self, kind: &'static str, persistence_id: &str) {
    let mut state = self.state();
    let call = state.received.iter_mut().find(|call| call.is_open(kind, persistence_id)).expect("an open call");
    drop(call.answer.take().expect("an open call"));
  }

  /// Makes the next such call block its thread in its first poll until the result is dropped.
  pub(crate) fn block_next(&self, kind: &'static str, persistence_id: &str) -> Sender<()> {
    let (release, released) = channel();
    self.state().blocks.push((kind, persistence_id.to_owned(), released));
    release
  }

  /// Whether a call has reached the block that waits for it.
  pub(crate) fn has_reached_block(&self) -> bool {
    self.state().blocks.is_empty()
  }

  async fn wait(&self, kind: &'static str, persistence_id: &str) {
    self.pass_block(kind, persistence_id);
    let (answer, answered) = oneshot::channel();
    let index = {
      let mut state = self.state();
      let persistence_id = persistence_id.to_owned();
      state.received.push(ReceivedCall { kind, persistence_id, is_finished: false, answer: Some(answer) });
      state.received.len() - 1
    };
    answered.await.expect_err("the test only drops the sender");
    self.state().received[index].is_finished = true;
  }

  fn pass_block(&self, kind: &str, persistence_id: &str) {
    let block = {
      let mut state = self.state();
      let index = state.blocks.iter().position(|(blocked, id, _)| *blocked == kind && id == persistence_id);
      index.map(|index| state.blocks.remove(index))
    };
    if let Some((_, _, released)) = block {
      released.recv().expect_err("the test only drops the sender");
    }
  }
}

impl ReceivedCall {
  fn is_open(&self, kind: &str, persistence_id: &str) -> bool {
    self.kind == kind && self.persistence_id == persistence_id && self.answer.is_some()
  }
}

impl JournalPort for GatedStore {
  type DeleteFuture<'a> = Operation<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Operation<'a, Result<u64, JournalError>>;
  type ReplayFuture<'a> = Operation<'a, Result<(), JournalError>>;
  type WriteFuture<'a> = Operation<'a, WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    Box::pin(async move {
      for batch in &batches {
        assert_ne!(batch.persistence_id(), "panics", "the plugin panics");
        self.wait("write", batch.persistence_id()).await;
      }
      Ok(vec![Ok(()); batches.len()])
    })
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    _: u64,
    _: u64,
    _: u64,
    _: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    Box::pin(async move {
      self.wait("replay", persistence_id).await;
      Ok(())
    })
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    Box::pin(ready(Ok(())))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    Box::pin(ready(Ok(0)))
  }
}

impl SnapshotStorePort for GatedStore {
  type DeleteFuture<'a> = Operation<'a, Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Operation<'a, Result<(), SnapshotError>>;
  type LoadFuture<'a> = Operation<'a, Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Operation<'a, Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    Box::pin(ready(Ok(None)))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(async move {
      self.wait("saveSnapshot", &snapshot.persistence_id).await;
      Ok(())
    })
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    Box::pin(ready(Ok(())))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    Box::pin(ready(Ok(())))
  }
}

impl DurableStateStorePort for GatedStore {
  type DeleteFuture<'a> = Operation<'a, Result<(), DurableStateError>>;
  type GetFuture<'a> = Operation<'a, Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Operation<'a, Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    Box::pin(async move {
      self.wait("getState", persistence_id).await;
      Ok((None, 0))
    })
  }

  fn upsert_object(&self, _: DurableStateRecord) -> Self::UpsertFuture<'_> {
    Box::pin(ready(Ok(())))
  }

  fn delete_object<'a>(&'a self, _: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    Box::pin(ready(Ok(())))
  }
}

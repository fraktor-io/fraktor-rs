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

//! Pause real plugin calls at their first poll and record when they return.

use std::{
  future::{poll_fn, ready, Future, Ready},
  pin::Pin,
  sync::{mpsc::Sender, Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{PersistenceSetup, PluginSettings},
  journal::{
    protocol::{AtomicWrite, PersistentEnvelope, WriteMessages},
    AsyncWriteJournal,
  },
  snapshot::{
    protocol::{SaveSnapshot, SnapshotMetadata},
    SnapshotStore,
  },
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};

type Call<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Default)]
struct Gate {
  resume: Option<bool>,
  waker: Option<Waker>,
}

#[derive(Clone)]
pub(crate) struct GatedStore {
  gates: Arc<[Mutex<Gate>; 3]>,
  started: Sender<u64>,
  finished: Sender<u64>,
}

impl GatedStore {
  pub(crate) fn new(started: Sender<u64>, finished: Sender<u64>) -> Self {
    Self { gates: Arc::default(), started, finished }
  }

  pub(crate) fn setup(&self) -> PersistenceSetup {
    let journal = self.clone();
    let snapshots = self.clone();
    PersistenceSetup::new()
      .with_plugin(
        "journal",
        PluginSettings::new(move |_, _| {
          let journal = journal.clone();
          Ok(AsyncWriteJournal::props(move || journal.clone()))
        }),
      )
      .with_plugin(
        "snapshots",
        PluginSettings::new(move |_, _| {
          let snapshots = snapshots.clone();
          Ok(SnapshotStore::props(move || snapshots.clone()))
        }),
      )
  }

  pub(crate) fn release(&self, id: u64, success: bool) {
    let mut gate = self.gates[id as usize - 1].lock().expect("gate");
    gate.resume = Some(success);
    let wake = gate.waker.take();
    drop(gate);
    if let Some(wake) = wake {
      wake.wake();
    }
  }

  async fn enter(&self, id: u64) {
    let success = poll_fn(|cx| {
      let mut gate = self.gates[id as usize - 1].lock().expect("gate");
      if let Some(result) = gate.resume {
        return Poll::Ready(result);
      }
      if gate.waker.is_none() {
        self.started.send(id).expect("record entry");
      }
      gate.waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await;
    assert!(success, "storage panic");
    self.finished.send(id).expect("record return");
  }
}

impl JournalPort for GatedStore {
  type WriteFuture<'a> = Call<'a, WriteResult>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    Box::pin(async move {
      self.enter(batches[0].records()[0].sequence_nr).await;
      Ok(Vec::new())
    })
  }

  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    ready(Ok(()))
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(0))
  }
}

impl SnapshotStorePort for GatedStore {
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Call<'a, Result<(), SnapshotError>>;
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }

  fn save_snapshot(&self, record: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(async move {
      self.enter(record.sequence_nr).await;
      Ok(())
    })
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

pub(crate) fn submit(actor: &ActorRef, id: u64, snapshot: bool) {
  let persistence_id = "entity".to_owned();
  let payload = Message::new(format!("value-{id}"));
  if snapshot {
    let metadata = SnapshotMetadata { persistence_id, sequence_nr: id, timestamp_millis: 1 };
    actor.tell(SaveSnapshot { metadata, snapshot: payload }, actor.no_sender());
  } else {
    let event = PersistentRepr {
      persistence_id: persistence_id.into(),
      sequence_nr: id,
      writer_uuid: "w".into(),
      timestamp_millis: 0,
      manifest: Default::default(),
      tags: Vec::new(),
      deleted: false,
      payload,
      sender: None,
    };
    let write = AtomicWrite::new(vec![Arc::new(event)]).expect("event");
    let mut request = WriteMessages::new(vec![PersistentEnvelope::Atomic(write)], actor.no_sender(), 1);
    request.bypass_circuit_breaker = id == 2;
    actor.tell(request, actor.no_sender());
  }
}

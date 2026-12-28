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
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  task::{Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, extension::ExtensionError},
  message::Message,
  pattern::circuit_breaker::config::CircuitBreakerSettings,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{PersistenceSetup, PluginSettings},
  journal::{
    protocol::{AtomicWrite, PersistentEnvelope, WriteMessages},
    AsyncWriteJournal, JournalSettings,
  },
  snapshot::{
    protocol::{SaveSnapshot, SnapshotMetadata},
    SnapshotStore, SnapshotStoreSettings,
  },
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

pub(crate) const CLEANUP: u64 = 4;

pub(crate) type Call<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

enum Outcome {
  Success,
  FailedSave,
  Panic,
}

#[derive(Default)]
struct Gate {
  resume: Option<Outcome>,
  waker: Option<Waker>,
}

#[derive(Clone)]
pub(crate) struct GatedStore {
  gates: Arc<[Mutex<Gate>; 4]>,
  started: Sender<u64>,
  finished: Sender<u64>,
}

impl GatedStore {
  pub(crate) fn new(started: Sender<u64>, finished: Sender<u64>) -> Self {
    Self { gates: Arc::default(), started, finished }
  }

  pub(crate) fn setup(&self) -> PersistenceSetup {
    self.setup_with_timeout(Duration::from_secs(10))
  }

  pub(crate) fn setup_with_timeout(&self, timeout: Duration) -> PersistenceSetup {
    let settings = CircuitBreakerSettings::new(10, timeout, Duration::from_secs(30));
    let journal = self.clone();
    let snapshots = self.clone();
    PersistenceSetup::new()
      .with_plugin(
        "journal",
        PluginSettings::new(move |_, _| {
          let journal = journal.clone();
          Ok(AsyncWriteJournal::props(move || journal.clone()))
        })
        .with_journal(JournalSettings::new().with_circuit_breaker(settings)),
      )
      .with_plugin(
        "snapshots",
        PluginSettings::new(move |_, _| {
          let snapshots = snapshots.clone();
          Ok(SnapshotStore::props(move || snapshots.clone()))
        })
        .with_snapshot_store(SnapshotStoreSettings::new().with_circuit_breaker(settings)),
      )
  }

  pub(crate) fn release(&self, id: u64, success: bool) {
    self.end(id, if success { Outcome::Success } else { Outcome::Panic });
  }

  pub(crate) fn fail_save(&self, id: u64) {
    self.end(id, Outcome::FailedSave);
  }

  fn end(&self, id: u64, result: Outcome) {
    let mut gate = self.gates[id as usize - 1].lock().expect("gate");
    gate.resume = Some(result);
    let wake = gate.waker.take();
    drop(gate);
    if let Some(wake) = wake {
      wake.wake();
    }
  }

  pub(crate) async fn enter(&self, id: u64) -> Result<(), SnapshotError> {
    let result = poll_fn(|cx| {
      let mut gate = self.gates[id as usize - 1].lock().expect("gate");
      if let Some(result) = gate.resume.take() {
        return Poll::Ready(result);
      }
      if gate.waker.is_none() {
        self.started.send(id).expect("record entry");
      }
      gate.waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await;
    let response = match result {
      | Outcome::Success => Ok(()),
      | Outcome::FailedSave => Err(SnapshotError::Unavailable("failed save".into())),
      | Outcome::Panic => panic!("storage panic"),
    };
    self.finished.send(id).expect("record return");
    response
  }
}

impl JournalPort for GatedStore {
  type WriteFuture<'a> = Call<'a, WriteResult>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    Box::pin(async move {
      self.enter(batches[0].records()[0].sequence_nr).await.expect("write");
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
  type DeleteFuture<'a> = Call<'a, Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }

  fn save_snapshot(&self, record: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(self.enter(record.sequence_nr))
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    Box::pin(self.enter(CLEANUP))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

pub(crate) fn submit(actor: &ActorRef, id: u64, snapshot: bool) {
  submit_to(actor, id, snapshot, actor.no_sender());
}

pub(crate) fn submit_to(actor: &ActorRef, id: u64, snapshot: bool, reply: ActorRef) {
  let persistence_id = "entity".to_owned();
  let payload = Message::new(format!("value-{id}"));
  if snapshot {
    let metadata = SnapshotMetadata { persistence_id, sequence_nr: id, timestamp_millis: 1 };
    actor.tell(SaveSnapshot { metadata, snapshot: payload }, reply);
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
    let mut request = WriteMessages::new(vec![PersistentEnvelope::Atomic(write)], reply.clone(), 1);
    request.bypass_circuit_breaker = id == 2;
    actor.tell(request, reply);
  }
}

pub(crate) enum FactoryResult {
  Start,
  Fail,
  Panic,
}

/// Pause construction on the plugin dispatcher, before the actor can process requests.
pub(crate) struct FactoryGate {
  entered: Receiver<()>,
  resume: Sender<FactoryResult>,
}

impl FactoryGate {
  pub(crate) fn plugin(store: &GatedStore, snapshot: bool) -> (Self, PluginSettings) {
    Self::with_mailbox(store, snapshot, None)
  }

  pub(crate) fn with_mailbox(
    store: &GatedStore,
    snapshot: bool,
    mailbox: Option<&'static str>,
  ) -> (Self, PluginSettings) {
    let (started, entered) = channel();
    let (resume, released) = channel();
    let released = Arc::new(Mutex::new(released));
    let backend = store.clone();
    let plugin = PluginSettings::new(move |_, _| {
      let (started, released, backend) = (started.clone(), Arc::clone(&released), backend.clone());
      let create = move || {
        started.send(()).expect("observe factory");
        let result = released.lock().expect("factory gate").recv_timeout(wait()).expect("release factory");
        match result {
          | FactoryResult::Start => Ok(backend.clone()),
          | FactoryResult::Fail => Err(ExtensionError::new("StoreUnavailable", "backend refused startup")),
          | FactoryResult::Panic => panic!("backend construction panicked"),
        }
      };
      let props = if snapshot {
        SnapshotStore::props_with_context(move |_| create())
      } else {
        AsyncWriteJournal::props_with_context(move |_| create())
      };
      Ok(match mailbox {
        | Some(id) => props.with_mailbox(id),
        | None => props,
      })
    });
    (Self { entered, resume }, plugin.with_dispatcher("factory-dispatcher"))
  }

  pub(crate) fn wait_for_entry(&self) {
    self.entered.recv_timeout(wait()).expect("factory entered");
  }

  pub(crate) fn finish(&self, result: FactoryResult) {
    self.resume.send(result).expect("factory is waiting");
  }
}

/// Waits until the user guardian has stopped, and so the drain of the plugins can begin.
pub(crate) fn await_guardian_end(system: &ActorSystem) {
  let limit = Instant::now() + wait();
  while !system.is_actor_terminated(&system.guardian()) {
    assert!(Instant::now() < limit, "user guardian still running");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
}

pub(crate) fn wait() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

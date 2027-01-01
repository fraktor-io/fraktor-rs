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

//! Integration tests proving Tokio-backed journal and snapshot store plugins run as
//! `Persistence` extension actors on a non-Tokio actor system dispatcher (#2587, #2799).

mod support;

use std::{
  future::{Future, Ready},
  num::NonZeroUsize,
  pin::Pin,
  sync::{mpsc, Arc, Barrier},
  task::{Context, Waker},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, message::Message};
use fraktor_persistence_adaptor_tokio::{TokioJournal, TokioPluginExecutor, TokioPortFuture, TokioSnapshotStore};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup, PluginLookupError},
  journal::protocol::{AtomicWrite, PersistentEnvelope, ReplayMessages, ReplayResponse, WriteMessages, WriteResponse},
  snapshot::protocol::{LoadSnapshot, LoadSnapshotResult, SaveSnapshot, SaveSnapshotSuccess, SnapshotMetadata},
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};
use fraktor_persistence_tck::drive_port_future;
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemorySnapshotStore},
};
use fraktor_testkit::test_kit::TestProbe;
use support::{system_with_persistence, write_request, TokioTimerJournal};
use tokio::{
  runtime::{Builder, Handle, Id as RuntimeId},
  time::sleep,
};

struct TokioTimerSnapshotStore {
  inner: Arc<InMemorySnapshotStore>,
}

impl SnapshotStorePort for TokioTimerSnapshotStore {
  type DeleteFuture<'a>
    = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send + 'a>>
  where
    Self: 'a;
  type DeleteManyFuture<'a>
    = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send + 'a>>
  where
    Self: 'a;
  type LoadFuture<'a>
    = Pin<Box<dyn Future<Output = Result<Option<SnapshotRecord>, SnapshotError>> + Send + 'a>>
  where
    Self: 'a;
  type SaveFuture<'a>
    = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send + 'a>>
  where
    Self: 'a;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let inner = Arc::clone(&self.inner);
    let pid = persistence_id.to_owned();
    Box::pin(async move {
      sleep(dilated(Duration::from_millis(1))).await;
      inner.load_snapshot(&pid, criteria).await
    })
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let inner = Arc::clone(&self.inner);
    Box::pin(async move {
      sleep(dilated(Duration::from_millis(1))).await;
      inner.save_snapshot(snapshot).await
    })
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let inner = Arc::clone(&self.inner);
    let pid = persistence_id.to_owned();
    Box::pin(async move {
      sleep(dilated(Duration::from_millis(1))).await;
      inner.delete_snapshot(&pid, sequence_nr, timestamp_millis).await
    })
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    let inner = Arc::clone(&self.inner);
    let pid = persistence_id.to_owned();
    Box::pin(async move {
      sleep(dilated(Duration::from_millis(1))).await;
      inner.delete_snapshots(&pid, criteria).await
    })
  }
}

#[test]
fn tokio_journal_and_snapshot_store_run_as_persistence_extension_actors() {
  let runtime = Builder::new_multi_thread().worker_threads(1).enable_time().build().expect("tokio runtime");
  let handle = runtime.handle().clone();
  let journal_mem = Arc::new(InMemoryJournal::new());
  let snapshot_mem = Arc::new(InMemorySnapshotStore::new());

  let persistence_setup = PersistenceSetup::new()
    .with_plugin(
      "tokio.journal",
      TokioJournal::plugin_settings(handle.clone(), move || TokioTimerJournal {
        started: None,
        inner: Arc::clone(&journal_mem),
      }),
    )
    .with_default_journal("tokio.journal")
    .with_plugin(
      "tokio.snapshot",
      TokioSnapshotStore::plugin_settings(handle, move || TokioTimerSnapshotStore { inner: Arc::clone(&snapshot_mem) }),
    )
    .with_default_snapshot_store("tokio.snapshot");

  let mut system = system_with_persistence(persistence_setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  let journal_actor = persistence.journal_for("").expect("default journal actor");
  let snapshot_actor = persistence.snapshot_store_for("").expect("default snapshot store actor");

  let mut probe = TestProbe::new(&mut system);
  let wait = dilated(Duration::from_secs(5));

  for (idx, entity_id) in ["entity-1", "entity-2"].into_iter().enumerate() {
    let seq = (idx + 1) as u64;
    // Write one event through AsyncWriteJournal actor backed by TokioJournal.
    let repr = PersistentRepr {
      persistence_id: entity_id.into(),
      sequence_nr: seq,
      writer_uuid: "writer-1".into(),
      timestamp_millis: 0,
      manifest: Default::default(),
      tags: Vec::new(),
      deleted: false,
      payload: Message::new(format!("ev-{seq}")),
      sender: None,
    };
    let batch = AtomicWrite::new(vec![Arc::new(repr)]).expect("non-empty batch");
    journal_actor.tell(
      WriteMessages {
        messages: DropOneByOne(vec![PersistentEnvelope::Atomic(batch)]),
        persistent_actor: probe.ref_handle(),
        actor_instance_id: seq as i32,
        bypass_circuit_breaker: false,
      },
      probe.ref_handle(),
    );
    let first = probe.expect_msg_type::<WriteResponse>();
    assert!(matches!(first, WriteResponse::WriteMessagesSuccessful), "expected WriteMessagesSuccessful");
    let second = probe.expect_msg_type::<WriteResponse>();
    assert!(matches!(second, WriteResponse::WriteMessageSuccess { .. }), "expected WriteMessageSuccess");

    // Replay through AsyncWriteJournal actor.
    journal_actor.tell(
      ReplayMessages {
        from_sequence_nr: 1,
        to_sequence_nr: u64::MAX,
        max: u64::MAX,
        persistence_id: String::from(entity_id),
        persistent_actor: probe.ref_handle(),
      },
      probe.ref_handle(),
    );
    let replayed = probe.expect_msg_type::<ReplayResponse>();
    assert!(matches!(replayed, ReplayResponse::ReplayedMessage(_)), "expected ReplayedMessage");
    let done = probe.expect_msg_type::<ReplayResponse>();
    assert!(
      matches!(done, ReplayResponse::RecoverySuccess { highest_sequence_nr } if highest_sequence_nr == seq),
      "expected RecoverySuccess({seq})"
    );

    // Save and load snapshot through SnapshotStore actor backed by TokioSnapshotStore.
    let metadata =
      SnapshotMetadata { persistence_id: String::from(entity_id), sequence_nr: seq, timestamp_millis: seq * 100 };
    snapshot_actor.tell(SaveSnapshot { metadata, snapshot: Message::new(format!("snap-{seq}")) }, probe.ref_handle());
    let saved = probe.expect_msg_type::<SaveSnapshotSuccess>();
    assert_eq!(saved.metadata.sequence_nr, seq);

    snapshot_actor.tell(
      LoadSnapshot {
        persistence_id: String::from(entity_id),
        criteria: SnapshotSelection::latest(),
        to_sequence_nr: u64::MAX,
      },
      probe.ref_handle(),
    );
    let loaded = probe.expect_msg_type::<LoadSnapshotResult>();
    assert_eq!(loaded.snapshot.expect("snapshot").metadata.sequence_nr, seq);
  }

  let term = system.terminate();
  drive_port_future(term, wait).expect("system terminated").expect("no report of the end failed");
  drop(system);
  runtime.shutdown_timeout(wait);
}

struct DropRequiresTokioJournal {
  expected_runtime: RuntimeId,
  dropped_in_runtime: mpsc::Sender<RuntimeId>,
  inner: InMemoryJournal,
}

impl Drop for DropRequiresTokioJournal {
  fn drop(&mut self) {
    let current = Handle::current().id();
    assert_eq!(current, self.expected_runtime, "journal Drop must run inside its Tokio handle");
    match self.dropped_in_runtime.send(current) {
      | Ok(()) | Err(_) => {},
    }
  }
}

impl JournalPort for DropRequiresTokioJournal {
  type DeleteFuture<'a>
    = <InMemoryJournal as JournalPort>::DeleteFuture<'a>
  where
    Self: 'a;
  type HighestSeqNrFuture<'a>
    = <InMemoryJournal as JournalPort>::HighestSeqNrFuture<'a>
  where
    Self: 'a;
  type ReplayFuture<'a>
    = <InMemoryJournal as JournalPort>::ReplayFuture<'a>
  where
    Self: 'a;
  type WriteFuture<'a>
    = <InMemoryJournal as JournalPort>::WriteFuture<'a>
  where
    Self: 'a;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.inner.write_messages(batches)
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback)
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    self.inner.delete_messages_to(persistence_id, to_sequence_nr)
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr)
  }
}

struct DropRequiresTokioSnapshotStore {
  expected_runtime: RuntimeId,
  dropped_in_runtime: mpsc::Sender<RuntimeId>,
  inner: InMemorySnapshotStore,
}

impl Drop for DropRequiresTokioSnapshotStore {
  fn drop(&mut self) {
    let current = Handle::current().id();
    assert_eq!(current, self.expected_runtime, "snapshot store Drop must run inside its Tokio handle");
    match self.dropped_in_runtime.send(current) {
      | Ok(()) | Err(_) => {},
    }
  }
}

impl SnapshotStorePort for DropRequiresTokioSnapshotStore {
  type DeleteFuture<'a>
    = <InMemorySnapshotStore as SnapshotStorePort>::DeleteFuture<'a>
  where
    Self: 'a;
  type DeleteManyFuture<'a>
    = <InMemorySnapshotStore as SnapshotStorePort>::DeleteManyFuture<'a>
  where
    Self: 'a;
  type LoadFuture<'a>
    = <InMemorySnapshotStore as SnapshotStorePort>::LoadFuture<'a>
  where
    Self: 'a;
  type SaveFuture<'a>
    = <InMemorySnapshotStore as SnapshotStorePort>::SaveFuture<'a>
  where
    Self: 'a;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    self.inner.load_snapshot(persistence_id, criteria)
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    self.inner.save_snapshot(snapshot)
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    self.inner.delete_snapshot(persistence_id, sequence_nr, timestamp_millis)
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    self.inner.delete_snapshots(persistence_id, criteria)
  }
}

#[test]
fn tokio_journal_and_snapshot_store_enter_runtime_on_drop_on_non_tokio_thread() {
  let runtime = Builder::new_multi_thread().worker_threads(1).enable_time().build().expect("tokio runtime");
  let handle = runtime.handle().clone();
  let runtime_id = handle.id();
  let wait = dilated(Duration::from_secs(5));

  // Direct drop on a plain OS thread without an entered Tokio context.
  let (direct_j_tx, direct_j_rx) = mpsc::channel();
  let (direct_s_tx, direct_s_rx) = mpsc::channel();
  let j_wrapped = TokioJournal::new(
    DropRequiresTokioJournal {
      expected_runtime: runtime_id,
      dropped_in_runtime: direct_j_tx,
      inner: InMemoryJournal::new(),
    },
    handle.clone(),
  );
  let s_wrapped = TokioSnapshotStore::new(
    DropRequiresTokioSnapshotStore {
      expected_runtime: runtime_id,
      dropped_in_runtime: direct_s_tx,
      inner: InMemorySnapshotStore::new(),
    },
    handle.clone(),
  );
  thread::spawn(move || drop((j_wrapped, s_wrapped))).join().expect("non-Tokio drop must not panic");
  assert_eq!(direct_j_rx.recv_timeout(wait).expect("direct journal drop observed"), runtime_id);
  assert_eq!(direct_s_rx.recv_timeout(wait).expect("direct snapshot drop observed"), runtime_id);

  // Drop through Persistence extension actor teardown on non-Tokio ForkJoin dispatcher threads.
  let (actor_j_tx, actor_j_rx) = mpsc::channel();
  let (actor_s_tx, actor_s_rx) = mpsc::channel();
  let persistence_setup = PersistenceSetup::new()
    .with_plugin(
      "tokio.drop-journal",
      TokioJournal::plugin_settings(handle.clone(), move || DropRequiresTokioJournal {
        expected_runtime: runtime_id,
        dropped_in_runtime: actor_j_tx.clone(),
        inner: InMemoryJournal::new(),
      }),
    )
    .with_default_journal("tokio.drop-journal")
    .with_plugin(
      "tokio.drop-snapshot",
      TokioSnapshotStore::plugin_settings(handle, move || DropRequiresTokioSnapshotStore {
        expected_runtime: runtime_id,
        dropped_in_runtime: actor_s_tx.clone(),
        inner: InMemorySnapshotStore::new(),
      }),
    )
    .with_default_snapshot_store("tokio.drop-snapshot");

  let mut system = system_with_persistence(persistence_setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  let journal_actor = persistence.journal_for("").expect("journal actor");
  let snapshot_actor = persistence.snapshot_store_for("").expect("snapshot store actor");

  let mut probe = TestProbe::new(&mut system);
  journal_actor.tell(
    ReplayMessages {
      from_sequence_nr: 1,
      to_sequence_nr: u64::MAX,
      max: u64::MAX,
      persistence_id: String::from("drop-check"),
      persistent_actor: probe.ref_handle(),
    },
    probe.ref_handle(),
  );
  assert!(matches!(probe.expect_msg_type::<ReplayResponse>(), ReplayResponse::RecoverySuccess { .. }));

  snapshot_actor.tell(
    LoadSnapshot {
      persistence_id: String::from("drop-check"),
      criteria: SnapshotSelection::latest(),
      to_sequence_nr: u64::MAX,
    },
    probe.ref_handle(),
  );
  assert!(probe.expect_msg_type::<LoadSnapshotResult>().snapshot.is_none());

  drop((probe, persistence));
  let term = system.terminate();
  drive_port_future(term, wait).expect("system terminated").expect("no report of the end failed");
  drop(system);

  assert_eq!(actor_j_rx.recv_timeout(wait).expect("journal actor drop ran inside Tokio handle"), runtime_id);
  assert_eq!(actor_s_rx.recv_timeout(wait).expect("snapshot actor drop ran inside Tokio handle"), runtime_id);
  runtime.shutdown_timeout(wait);
}

#[test]
fn owned_write_survives_application_and_owner_shutdown() {
  for workers in [1, 2] {
    check_open_write(NonZeroUsize::new(workers).expect("worker count"), false);
  }
}

#[test]
fn actor_system_termination_drains_open_owned_tokio_write() {
  for workers in [1, 2] {
    check_open_write(NonZeroUsize::new(workers).expect("worker count"), true);
  }
}

fn check_open_write(workers: NonZeroUsize, terminate_open: bool) {
  let application = Builder::new_current_thread().enable_all().build().expect("application");
  let runtime = TokioPluginExecutor::new(workers).expect("plugin workers");
  let journal = Arc::new(InMemoryJournal::new());
  let storage = journal.clone();
  let (started, open) = mpsc::channel();
  let settings = application.block_on(async {
    TokioJournal::owned_plugin_settings(&runtime, move || TokioTimerJournal {
      started: Some(started.clone()),
      inner: storage.clone(),
    })
  });
  let snapshots = TokioSnapshotStore::owned_plugin_settings(&runtime, || TokioTimerSnapshotStore {
    inner: Arc::new(InMemorySnapshotStore::new()),
  });
  let setup = PersistenceSetup::new()
    .with_plugin("owned", settings)
    .with_default_journal("owned")
    .with_plugin("snapshots", snapshots)
    .with_default_snapshot_store("snapshots");
  let mut system = system_with_persistence(setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence");
  let journal_actor = persistence.journal_for("").expect("journal");
  let mut probe = TestProbe::new(&mut system);
  let wait = dilated(Duration::from_secs(5));
  let snapshot_actor = persistence.snapshot_store_for("").expect("snapshot actor");
  snapshot_actor.tell(
    LoadSnapshot { persistence_id: "owned".into(), criteria: SnapshotSelection::latest(), to_sequence_nr: u64::MAX },
    probe.ref_handle(),
  );
  assert!(probe.expect_msg_type::<LoadSnapshotResult>().snapshot.is_none());
  let entity_id = "owned";
  journal_actor.tell(write_request(entity_id, &probe), probe.ref_handle());

  let (worker, resume, threads, _) = open.recv_timeout(wait).expect("open write");
  assert_ne!(worker.id(), application.handle().id());
  assert_eq!(worker.metrics().num_workers(), workers.get());
  for observed in threads {
    assert!(observed.name().expect("worker name").starts_with("fraktor-persistence-tokio-"));
  }
  drop(application);
  let (closed, returned) = mpsc::channel();
  let release = thread::spawn(move || {
    drop(runtime);
    closed.send(()).expect("signal owner drop");
  });
  returned.recv_timeout(wait).expect("owner drop returned before the write finished");
  release.join().expect("owner dropped");
  if terminate_open {
    let mut term = Box::pin(system.terminate());
    assert!(drive_port_future(term.as_mut(), dilated(Duration::from_millis(150))).is_none(), "lost open write");
    resume.send(false).expect("write survives termination");
    drive_port_future(term, wait).expect("system terminated").expect("no report of the end failed");
    assert_eq!(drive_port_future(journal.read_highest_sequence_nr(entity_id, 0), wait), Some(Ok(1)));
    return;
  }
  resume.send(false).expect("write survives");
  assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessagesSuccessful));
  assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessageSuccess { .. }));
  assert_eq!(drive_port_future(journal.read_highest_sequence_nr(entity_id, 0), wait), Some(Ok(1)));
  drop((probe, persistence));
  drive_port_future(system.terminate(), wait).expect("system terminated").expect("no report of the end failed");
}

#[test]
fn owned_ports_reject_calls_after_shutdown() {
  for wait_for_stop in [false, true] {
    let runtime = TokioPluginExecutor::new(NonZeroUsize::MIN).expect("plugin workers");
    let journal = TokioJournal::owned(InMemoryJournal::new(), &runtime);
    let store = TokioSnapshotStore::owned(InMemorySnapshotStore::new(), &runtime);
    let wait = dilated(Duration::from_secs(5));
    if wait_for_stop {
      runtime.shutdown_and_wait().expect("runtime stopped");
    } else {
      drop(runtime);
    }
    assert!(matches!(drive_port_future(journal.write_messages(vec![]), wait), Some(Err(JournalError::Unavailable(_)))));
    assert!(matches!(
      drive_port_future(store.load_snapshot("s", SnapshotSelection::latest()), wait),
      Some(Err(SnapshotError::Unavailable(_)))
    ));
  }
}

#[test]
fn shutdown_waits_for_detached_writes_and_unpolled_calls() {
  let owner = TokioPluginExecutor::new(NonZeroUsize::MIN).expect("plugin workers");
  let (started, open) = mpsc::channel();
  let journal =
    TokioJournal::owned(TokioTimerJournal { started: Some(started), inner: Arc::new(InMemoryJournal::new()) }, &owner);
  let wait = dilated(Duration::from_secs(5));
  let unpolled = journal.read_highest_sequence_nr("open", 0);
  let cancelled = journal.delete_messages_to("cancelled", 1);
  let mut write = Box::pin(journal.write_messages(vec![]));
  assert!(write.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
  let (worker, resume, _, completed) = open.recv_timeout(wait).expect("open write");
  drop(write);
  let (done, stopped) = mpsc::channel();
  let waiter = thread::spawn(move || done.send(owner.shutdown_and_wait()).expect("notify shutdown"));
  drop(cancelled);
  assert_eq!(drive_port_future(unpolled, wait), Some(Ok(0)));
  assert!(stopped.recv_timeout(dilated(Duration::from_millis(25))).is_err());
  resume.send(false).expect("detached task survives");
  assert!(drive_port_future(completed, wait).expect("detached write").expect("completion"));
  stopped.recv_timeout(wait).expect("shutdown completed").expect("clean shutdown");
  waiter.join().expect("waiter");
  assert!(matches!(drive_port_future(worker.spawn(async {}), wait), Some(Err(error)) if error.is_cancelled()));
}

#[test]
fn last_concurrent_owner_drop_closes_admission_inside_tokio() {
  let owner = Arc::new(TokioPluginExecutor::new(NonZeroUsize::MIN).expect("workers"));
  let journal = TokioJournal::owned(InMemoryJournal::new(), &owner);
  let wait = dilated(Duration::from_secs(5));
  let barrier = Arc::new(Barrier::new(2));
  let other = Arc::clone(&owner);
  let other_barrier = Arc::clone(&barrier);
  let release = thread::spawn(move || {
    other_barrier.wait();
    drop(other);
  });
  let application = Builder::new_current_thread().enable_all().build().expect("application");
  application.block_on(async {
    barrier.wait();
    drop(owner);
  });
  release.join().expect("release clone");
  assert!(matches!(
    drive_port_future(journal.read_highest_sequence_nr("late", 0), wait),
    Some(Err(JournalError::Unavailable(_)))
  ));
}

#[test]
fn closed_owner_refuses_late_plugin_factories() {
  let owner = TokioPluginExecutor::new(NonZeroUsize::MIN).expect("workers");
  let setup = PersistenceSetup::new()
    .with_plugin("late.journal", TokioJournal::owned_plugin_settings(&owner, InMemoryJournal::new))
    .with_plugin("late.snapshots", TokioSnapshotStore::owned_plugin_settings(&owner, InMemorySnapshotStore::new));
  owner.shutdown_and_wait().expect("owner stopped");
  let system = system_with_persistence(setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence");
  for result in [persistence.journal_for("late.journal"), persistence.snapshot_store_for("late.snapshots")] {
    assert!(
      matches!(result, Err(PluginLookupError::Extension(error)) if error.to_string().contains("persistence runtime closed"))
    );
  }
  drive_port_future(system.terminate(), dilated(Duration::from_secs(5)))
    .expect("system terminated")
    .expect("no report of the end failed");
}

#[test]
fn handle_future_preserves_send_and_sync_independently() {
  fn needs_send<T: Send>() {}
  fn needs_sync<T: Sync>() {}
  fn check_send<F: Future + Send>() {
    needs_send::<TokioPortFuture<F>>();
  }
  fn check_sync<F: Future + Sync>() {
    needs_sync::<TokioPortFuture<F>>();
  }
  check_send::<Ready<()>>();
  check_sync::<Ready<()>>();
}

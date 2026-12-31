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

//! Read models that a projection stream builds from the files of a journal and a durable state store.

use std::{
  collections::BTreeMap,
  env, fs, mem,
  num::NonZeroUsize,
  path::{Path, PathBuf},
  process,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, scheduler::TaskExecutor, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::ExecutionFailure;
use fraktor_persistence_adaptor_std::storage::{FileDurableStateStore, FileJournal, FileReadJournal};
use fraktor_persistence_port::{
  durable_state::{DurableStateRecord, DurableStateStorePort},
  journal::{JournalPort, JournalRecord, JournalWriteBatch},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_query::{
  CurrentEventsByPersistenceIdQuery, CurrentEventsByTagQuery, CurrentPersistenceIdsQuery, DurableStateChange,
  DurableStateStoreQuery, EventEnvelope, EventsByTagQuery, Offset, PersistenceId, PersistenceQuery, PortReadJournal,
  ReadJournalSettings,
};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::dilated;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-projection-{prefix}-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// The write side, open on its files.
struct Files {
  journal: FileJournal,
  states: FileDurableStateStore,
}

impl Files {
  fn open(root: &Path) -> Self {
    Self::open_with(root, file_dispatcher())
  }

  fn open_with(root: &Path, replays: Arc<dyn TaskExecutor>) -> Self {
    let journal = FileJournal::open(root.join("journal"), replays).expect("open journal");
    let states = FileDurableStateStore::open(root.join("states"), file_dispatcher()).expect("open states");
    Self { journal, states }
  }

  fn read_side(&self) -> Arc<FileReadJournal> {
    Arc::new(FileReadJournal::new(&self.journal).with_durable_state(&self.states))
  }

  /// Persists one event whose payload is its amount.
  fn persist(&self, pid: &str, sequence_nr: u64, amount: u8, tag: &str) {
    let record = JournalRecord {
      persistence_id: pid.into(),
      sequence_nr,
      payload: vec![amount],
      serializer_id: 1,
      manifest: "added".into(),
      adapter_manifest: Arc::default(),
      writer_uuid: "writer".into(),
      timestamp_millis: sequence_nr,
      tags: vec![tag.into()],
      deleted: false,
    };
    let batch = JournalWriteBatch::new(pid.into(), vec![record]).expect("batch");
    let decisions = drive_port_future(self.journal.write_messages(vec![batch]), limit()).expect("write");
    assert_eq!(decisions, Ok(vec![Ok(())]));
  }

  fn store(&self, pid: &str, revision: u64, amount: u8, tag: &str) {
    let record = DurableStateRecord {
      persistence_id: pid.into(),
      revision,
      payload: vec![amount],
      serializer_id: 1,
      manifest: "total".into(),
      tag: tag.into(),
      timestamp_millis: revision,
    };
    drive_port_future(self.states.upsert_object(record), limit()).expect("upsert").expect("stored");
  }

  fn delete(&self, pid: &str, revision: u64) {
    drive_port_future(self.states.delete_object(pid, Some(revision)), limit()).expect("delete").expect("deleted");
  }
}

struct Registry(Arc<FileReadJournal>);

impl PersistencePluginRegistry for Registry {
  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    (id.as_str() == "file").then_some(&*self.0)
  }

  fn journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    None
  }

  fn snapshot_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    None
  }

  fn durable_state_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    None
  }
}

fn limit() -> Duration {
  dilated(Duration::from_secs(10))
}

fn settings() -> ReadJournalSettings {
  ReadJournalSettings { page_size: NonZeroUsize::new(2).expect("two"), refresh_interval: Duration::from_millis(5) }
}

fn host() -> (ActorSystem, StreamMaterializer) {
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().expect("default dispatcher");
  let internal = boundary.internal_dispatcher_executor_factory().expect("internal dispatcher");
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system = ActorSystem::with_setup("Projection", boundary, setup);
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  (system, StreamMaterializer::defaults().with_supervisor(&supervisor))
}

/// Which handle a projection reads through.
#[derive(Clone, Copy, Debug)]
enum Route {
  Port,
  Registry,
}

impl Route {
  fn events(self, files: &Files, live: bool, tag: &str, offset: Offset) -> Source<EventEnvelope> {
    fn query(
      journal: &(impl EventsByTagQuery + CurrentEventsByTagQuery),
      live: bool,
      tag: &str,
      offset: Offset,
    ) -> Source<EventEnvelope> {
      if live {
        journal.events_by_tag(tag.into(), offset)
      } else {
        journal.current_events_by_tag(tag.into(), offset)
      }
    }
    match self {
      | Self::Port => query(&PortReadJournal::new(files.read_side(), settings()), live, tag, offset),
      | Self::Registry => {
        let extension = PersistenceQuery::new(Arc::new(Registry(files.read_side())), settings());
        let id = PersistencePluginId::new("file").expect("id");
        query(&extension.read_journal_for(&id).expect("journal"), live, tag, offset)
      },
    }
  }

  fn changes(self, files: &Files, live: bool, tag: &str, offset: Offset) -> Source<DurableStateChange> {
    fn query(
      journal: &impl DurableStateStoreQuery,
      live: bool,
      tag: &str,
      offset: Offset,
    ) -> Source<DurableStateChange> {
      if live {
        journal.changes(tag, offset)
      } else {
        journal.current_changes(tag, offset)
      }
    }
    match self {
      | Self::Port => query(&PortReadJournal::new(files.read_side(), settings()), live, tag, offset),
      | Self::Registry => {
        let extension = PersistenceQuery::new(Arc::new(Registry(files.read_side())), settings());
        let id = PersistencePluginId::new("file").expect("id");
        query(&extension.read_journal_for(&id).expect("journal"), live, tag, offset)
      },
    }
  }
}

/// A read model that keeps its checkpoint next to its data.
#[derive(Clone, Default)]
struct ReadModel(Arc<Mutex<Totals>>);

#[derive(Default)]
struct Totals {
  checkpoint: Offset,
  totals: BTreeMap<String, u64>,
  applied: Vec<(String, u64)>,
}

impl ReadModel {
  fn checkpoint(&self) -> Offset {
    self.0.lock().expect("model").checkpoint.clone()
  }

  fn total(&self, pid: &str) -> Option<u64> {
    self.0.lock().expect("model").totals.get(pid).copied()
  }

  fn take_applied(&self) -> Vec<(String, u64)> {
    mem::take(&mut self.0.lock().expect("model").applied)
  }

  /// Adds the amount of each event. Returns the stream that does it under the demand of its sink.
  fn project(&self, events: Source<EventEnvelope>) -> Source<u64> {
    let model = self.clone();
    events.via(Flow::from_function(move |event: EventEnvelope| {
      let mut model = model.0.lock().expect("model");
      assert!(model.checkpoint == Offset::NoOffset || model.checkpoint < event.offset, "an event came twice");
      let pid = event.persistence_id.as_str().to_owned();
      *model.totals.entry(pid.clone()).or_default() += u64::from(event.event[0]);
      model.applied.push((pid, event.sequence_nr));
      model.checkpoint = event.offset;
      event.sequence_nr
    }))
  }

  /// Mirrors the most recent state of each entity.
  fn mirror(&self, changes: Source<DurableStateChange>) -> Source<u64> {
    let model = self.clone();
    changes.via(Flow::from_function(move |change: DurableStateChange| {
      let mut model = model.0.lock().expect("model");
      assert!(model.checkpoint == Offset::NoOffset || model.checkpoint < *change.offset(), "a change came twice");
      let pid = change.persistence_id().as_str().to_owned();
      model.checkpoint = change.offset().clone();
      let revision = match change {
        | DurableStateChange::Updated { revision, value, .. } => {
          model.totals.insert(pid.clone(), u64::from(value[0]));
          revision
        },
        | DurableStateChange::Deleted { revision, .. } => {
          model.totals.remove(&pid);
          revision
        },
      };
      model.applied.push((pid, revision));
      revision
    }))
  }
}

fn run(source: Source<u64>, mat: &StreamMaterializer) -> Arc<TestSubscriber<u64>> {
  source.run_with(&TestSink::probe(), mat).expect("materialized")
}

fn rows(expected: &[(&str, u64)]) -> Vec<(String, u64)> {
  expected.iter().map(|(pid, number)| ((*pid).to_owned(), *number)).collect()
}

/// Longer than several refresh intervals.
fn quiet(probe: &TestSubscriber<u64>) {
  thread::sleep(dilated(Duration::from_millis(60)));
  probe.expect_no_message();
}

#[test]
fn an_event_projection_resumes_from_its_checkpoint_after_a_restart() {
  let (_system, mat) = host();
  for route in [Route::Port, Route::Registry] {
    let dir = TempDir::new("events");
    let model = ReadModel::default();
    {
      let files = Files::open(&dir.0);
      for (pid, sequence_nr, amount, tag) in [
        ("order-1", 1, 10, "red"),
        ("order-2", 1, 20, "red"),
        ("cart-1", 1, 90, "blue"),
        ("order-1", 2, 1, "red"),
        ("order-3", 1, 30, "red"),
        ("order-2", 2, 2, "red"),
      ] {
        files.persist(pid, sequence_nr, amount, tag);
      }
      // The projection stops in the middle of its second page.
      let probe = run(model.project(route.events(&files, false, "red", model.checkpoint())), &mat);
      for sequence_nr in [1, 1, 2] {
        probe.request(1).expect_next(sequence_nr);
      }
      probe.cancel();
      assert_eq!(model.take_applied(), rows(&[("order-1", 1), ("order-2", 1), ("order-1", 2)]), "{route:?}");
      thread::sleep(dilated(Duration::from_millis(60)));
    }
    let files = reopen(&dir.0);
    files.persist("order-3", 2, 3, "red");
    files.persist("cart-1", 2, 9, "blue");
    let probe = run(model.project(route.events(&files, false, "red", model.checkpoint())), &mat);
    assert_eq!(probe.to_strict(limit()), [1, 2, 2]);
    assert_eq!(model.take_applied(), rows(&[("order-3", 1), ("order-2", 2), ("order-3", 2)]), "{route:?}");
    let totals = ["order-1", "order-2", "order-3", "cart-1"].map(|pid| model.total(pid));
    assert_eq!(totals, [Some(11), Some(22), Some(33), None], "{route:?}");
    // Nothing is left, so the next finite run ends without an element.
    let probe = run(model.project(route.events(&files, false, "red", model.checkpoint())), &mat);
    probe.request(1).expect_complete();
  }
}

/// A cancelled stream gives its handle back on its own thread, so the lock of the root may outlive the cancel.
fn reopen(root: &Path) -> Files {
  let deadline = Instant::now() + limit();
  while let Err(error) = FileJournal::open(root.join("journal"), file_dispatcher()) {
    assert!(Instant::now() < deadline, "{error}");
    thread::sleep(dilated(Duration::from_millis(5)));
  }
  Files::open(root)
}

#[test]
fn a_live_event_projection_follows_writes_of_other_entities() {
  let (_system, mat) = host();
  let dir = TempDir::new("live-events");
  let files = Files::open(&dir.0);
  let model = ReadModel::default();
  let probe = run(model.project(Route::Registry.events(&files, true, "red", Offset::NoOffset)), &mat);
  probe.request(10);
  quiet(&probe);
  files.persist("order-1", 1, 10, "red");
  probe.expect_next(1);
  files.persist("cart-1", 1, 90, "blue");
  quiet(&probe);
  files.persist("order-2", 1, 20, "red");
  files.persist("order-1", 2, 5, "red");
  probe.expect_next(1).expect_next(2);
  quiet(&probe);
  probe.cancel();
  assert_eq!((model.total("order-1"), model.total("order-2")), (Some(15), Some(20)));
}

#[test]
fn a_finite_projection_leaves_later_writes_to_the_next_run() {
  let (_system, mat) = host();
  for route in [Route::Port, Route::Registry] {
    let dir = TempDir::new("finite");
    let files = Files::open(&dir.0);
    let model = ReadModel::default();
    for (index, pid) in ["a", "b", "c"].into_iter().enumerate() {
      files.persist(pid, 1, index as u8, "red");
      files.store(pid, 1, index as u8, "red");
    }
    let events = run(model.project(route.events(&files, false, "red", Offset::NoOffset)), &mat);
    let states = ReadModel::default();
    let changes = run(states.mirror(route.changes(&files, false, "red", Offset::NoOffset)), &mat);
    for probe in [&events, &changes] {
      probe.request(1).expect_next(1);
    }
    files.persist("a", 2, 7, "red");
    files.store("a", 2, 7, "red");
    for probe in [&events, &changes] {
      probe.request(10).expect_next(1).expect_next(1).expect_complete();
    }
    let events = run(model.project(route.events(&files, false, "red", model.checkpoint())), &mat);
    let changes = run(states.mirror(route.changes(&files, false, "red", states.checkpoint())), &mat);
    assert_eq!((events.to_strict(limit()), changes.to_strict(limit())), (vec![2], vec![2]), "{route:?}");
    assert_eq!((model.total("a"), states.total("a")), (Some(7), Some(7)));
  }
}

#[test]
fn a_state_projection_mirrors_updates_and_deletions_across_a_restart() {
  let (_system, mat) = host();
  for route in [Route::Port, Route::Registry] {
    let dir = TempDir::new("states");
    let model = ReadModel::default();
    {
      let files = Files::open(&dir.0);
      files.store("account-1", 1, 10, "red");
      files.store("account-2", 1, 20, "red");
      files.store("other", 1, 90, "blue");
      files.store("account-1", 2, 11, "red");
      // Only the last change of an account is left.
      let probe = run(model.mirror(route.changes(&files, false, "red", model.checkpoint())), &mat);
      assert_eq!(probe.to_strict(limit()), [1, 2]);
      assert_eq!(model.take_applied(), rows(&[("account-2", 1), ("account-1", 2)]), "{route:?}");
      files.delete("account-2", 2);
      files.delete("other", 2);
    }
    let files = reopen(&dir.0);
    let probe = run(model.mirror(route.changes(&files, true, "red", model.checkpoint())), &mat);
    // The deletion has kept its tag and its place in the order.
    probe.request(10).expect_next(2);
    quiet(&probe);
    files.store("account-3", 1, 30, "red");
    probe.expect_next(1);
    files.store("account-2", 3, 21, "red");
    probe.expect_next(3);
    probe.cancel();
    assert_eq!(model.take_applied(), rows(&[("account-2", 2), ("account-3", 1), ("account-2", 3)]), "{route:?}");
    let totals = ["account-1", "account-2", "account-3", "other"].map(|pid| model.total(pid));
    assert_eq!(totals, [Some(11), Some(21), Some(30), None], "{route:?}");
  }
}

/// Counts the reads of files that the queries order.
struct CountedReads {
  dispatcher: Arc<dyn TaskExecutor>,
  count: Arc<AtomicUsize>,
}

impl TaskExecutor for CountedReads {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.count.fetch_add(1, Ordering::SeqCst);
    self.dispatcher.execute(task)
  }
}

#[test]
fn a_slow_projection_holds_up_the_reads_of_its_files() {
  let (_system, mat) = host();
  let dir = TempDir::new("slow");
  let count = Arc::new(AtomicUsize::new(0));
  let reads = Arc::new(CountedReads { dispatcher: file_dispatcher(), count: Arc::clone(&count) });
  let files = Files::open_with(&dir.0, reads);
  for sequence_nr in 1..=6 {
    files.persist("order-1", sequence_nr, 1, "red");
  }
  let model = ReadModel::default();
  let probe = run(model.project(Route::Port.events(&files, true, "red", Offset::NoOffset)), &mat);
  probe.expect_subscription();
  quiet(&probe);
  assert_eq!(count.load(Ordering::SeqCst), 0, "no demand, no read");
  for (sequence_nr, reads) in [(1, 1), (2, 1), (3, 2), (4, 2), (5, 3), (6, 3)] {
    probe.request(1).expect_next(sequence_nr);
    quiet(&probe);
    assert_eq!(count.load(Ordering::SeqCst), reads, "a page holds two events");
    assert_eq!(model.total("order-1"), Some(sequence_nr), "one event for each request");
  }
  probe.cancel();
}

#[test]
fn entity_queries_read_one_entity_and_the_names() {
  let (_system, mat) = host();
  let dir = TempDir::new("entity");
  let files = Files::open(&dir.0);
  for (pid, sequence_nr) in [("b", 1), ("a", 1), ("a", 2), ("a", 3)] {
    files.persist(pid, sequence_nr, 1, "red");
  }
  let journal = PortReadJournal::new(files.read_side(), settings());
  let a = PersistenceId::new("a").expect("name");
  let events = journal.current_events_by_persistence_id(a, 2, u64::MAX);
  let events = events.run_with(&TestSink::probe(), &mat).expect("materialized").to_strict(limit());
  assert_eq!(events.iter().map(|event| event.sequence_nr).collect::<Vec<_>>(), [2, 3]);
  let names = journal.current_persistence_ids().run_with(&TestSink::probe(), &mat).expect("materialized");
  assert_eq!(names.to_strict(limit()).iter().map(PersistenceId::as_str).collect::<Vec<_>>(), ["a", "b"]);
}

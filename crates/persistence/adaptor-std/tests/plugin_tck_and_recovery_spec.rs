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

//! Plugin TCK conformance, crash recovery, and `Persistence` extension wiring tests for
//! file-backed storage plugins (#945, #2587, #2799).

use std::{
  env,
  fs::{self, OpenOptions},
  future::Future,
  io::{self, ErrorKind, Write},
  num::NonZeroUsize,
  panic::{catch_unwind, AssertUnwindSafe},
  path::{Path, PathBuf},
  pin::Pin,
  process,
  sync::{
    atomic::{AtomicU64, Ordering},
    mpsc, Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{
      filter::{LoggingFilter, LoggingFilterSetup},
      ActorLogClass, Error, LogEvent,
    },
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  drop_one_by_one::DropOneByOne,
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable,
};
use fraktor_persistence_adaptor_std::storage::{FileDurableStateStore, FileJournal, LocalSnapshotStore};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceDispatchers, PersistenceSetup, PluginLookupError},
  journal::protocol::{AtomicWrite, PersistentEnvelope, ReplayMessages, ReplayResponse, WriteMessages, WriteResponse},
  replay::collect_replay,
  snapshot::protocol::{LoadSnapshot, LoadSnapshotResult, SaveSnapshot, SaveSnapshotSuccess, SnapshotMetadata},
};
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch},
  snapshot::{SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PortFuture,
};
use fraktor_persistence_tck::{
  drive_port_future, file_dispatcher, DurableStateStoreTck, JournalTck, SnapshotStoreTck, TckMode,
};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit::test_kit::TestProbe;

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-persist-{prefix}-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

struct TestDriver(Duration);

impl TestDriver {
  fn drive<F: PortFuture>(&self, future: F) -> Result<F::Output, ()> {
    drive_port_future(future, self.0).ok_or(())
  }
}

fn journal_rec(pid: &str, seq: u64, writer: &str, deleted: bool) -> JournalRecord {
  JournalRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    payload: vec![seq as u8, 0xAB],
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: format!("adp-{seq}").into(),
    writer_uuid: writer.into(),
    timestamp_millis: seq * 100,
    tags: vec!["tag-a".into(), "tag-b".into()],
    deleted,
  }
}

fn snap_rec(pid: &str, seq: u64, ts: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: pid.into(),
    sequence_nr: seq,
    timestamp_millis: ts,
    payload: ts.to_be_bytes().to_vec(),
    serializer_id: 7,
    manifest: "snap".into(),
  }
}

fn state_rec(pid: &str, rev: u64, tag: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: pid.into(),
    revision: rev,
    payload: rev.to_le_bytes().to_vec(),
    serializer_id: 3,
    manifest: "state".into(),
    tag: tag.into(),
    timestamp_millis: rev * 50,
  }
}

#[test]
fn file_plugins_pass_full_plugin_tck_in_isolated_temp_dirs() {
  for mode in TckMode::all() {
    let mut dirs = Vec::new();
    JournalTck::run_mode(mode, || {
      let dir = TempDir::new("journal-tck");
      let store = FileJournal::open(dir.path(), file_dispatcher()).expect("open file journal");
      dirs.push(dir);
      store
    });
    SnapshotStoreTck::run_mode(mode, || {
      let dir = TempDir::new("snap-tck");
      let store = LocalSnapshotStore::open(dir.path(), file_dispatcher()).expect("open snapshot store");
      dirs.push(dir);
      store
    });
    DurableStateStoreTck::run_mode(mode, || {
      let dir = TempDir::new("state-tck");
      let store = FileDurableStateStore::open(dir.path(), file_dispatcher()).expect("open durable state store");
      dirs.push(dir);
      store
    });
    assert!(!dirs.is_empty(), "isolated temp dirs must be created for {mode:?}");
  }
}

#[test]
fn file_journal_and_local_snapshot_store_run_via_persistence_extension() {
  let root = TempDir::new("persistence-ext");
  let journal_dir = root.path().join("journal");
  let snapshot_dir = root.path().join("snapshots");

  let persistence_setup = PersistenceSetup::new()
    .with_plugin("std.file-journal", FileJournal::plugin_settings(&journal_dir))
    .with_default_journal("std.file-journal")
    .with_plugin("std.local-snapshot", LocalSnapshotStore::plugin_settings(&snapshot_dir))
    .with_default_snapshot_store("std.local-snapshot");

  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence_setup);
  let mut system = ActorSystem::with_setup("StdFilePlugins", Arc::new(ChannelBoundary::new()), setup);

  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  let journal_actor = persistence.journal_for("").expect("default file journal actor");
  let snapshot_actor = persistence.snapshot_store_for("").expect("default local snapshot store actor");

  let mut probe = TestProbe::new(&mut system);

  for (idx, entity_id) in ["orders-1", "orders-2"].into_iter().enumerate() {
    let seq = (idx + 1) as u64;
    let repr = PersistentRepr {
      persistence_id: entity_id.into(),
      sequence_nr: seq,
      writer_uuid: "w1".into(),
      timestamp_millis: 0,
      manifest: Default::default(),
      tags: Vec::new(),
      deleted: false,
      payload: Message::new(format!("order-created-{seq}")),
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
    assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessagesSuccessful));
    assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessageSuccess { .. }));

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
    assert!(matches!(probe.expect_msg_type::<ReplayResponse>(), ReplayResponse::ReplayedMessage(_)));
    assert!(matches!(
      probe.expect_msg_type::<ReplayResponse>(),
      ReplayResponse::RecoverySuccess { highest_sequence_nr } if highest_sequence_nr == seq
    ));

    snapshot_actor.tell(
      SaveSnapshot {
        metadata: SnapshotMetadata { persistence_id: String::from(entity_id), sequence_nr: seq, timestamp_millis: 200 },
        snapshot: Message::new(format!("snap-state-{seq}")),
      },
      probe.ref_handle(),
    );
    assert_eq!(probe.expect_msg_type::<SaveSnapshotSuccess>().metadata.sequence_nr, seq);

    snapshot_actor.tell(
      LoadSnapshot {
        persistence_id: String::from(entity_id),
        criteria: SnapshotSelection::latest(),
        to_sequence_nr: u64::MAX,
      },
      probe.ref_handle(),
    );
    let loaded = probe.expect_msg_type::<LoadSnapshotResult>();
    assert_eq!(loaded.snapshot.expect("saved snapshot").metadata.sequence_nr, seq);
  }

  let term = system.terminate();
  drive_port_future(term, dilated(Duration::from_secs(5)))
    .expect("system terminated")
    .expect("no report of the end failed");
}

const SNAPSHOT_PLUGIN: &str = "std.local-snapshot";

/// A system whose snapshot store has loaded the older of two snapshots, because the newer one is damaged.
struct DamagedSnapshot {
  system: ActorSystem,
  snapshots: ActorRef,
  /// Subscribed to the errors of the system since before the load.
  errors: TestProbe,
}

impl DamagedSnapshot {
  fn load(name: &str, snapshot_dir: &Path, setup: ActorSystemSetup) -> Self {
    let persistence_setup =
      PersistenceSetup::new().with_plugin(SNAPSHOT_PLUGIN, LocalSnapshotStore::plugin_settings(snapshot_dir));
    let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
    let setup = setup
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
      .with_setup(persistence_setup);
    let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
    let snapshots = persistence.snapshot_store_for(SNAPSHOT_PLUGIN).expect("local snapshot store actor");
    let mut probe = TestProbe::new(&mut system);
    let errors = TestProbe::new(&mut system);
    assert!(system.event_stream().subscribe(Some(errors.ref_handle()), EventClass::of::<Error>()));

    for sequence_nr in 1..=2 {
      let metadata = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr, timestamp_millis: 0 };
      let snapshot = Message::new(format!("state-{sequence_nr}"));
      snapshots.tell(SaveSnapshot { metadata, snapshot }, probe.ref_handle());
      assert_eq!(probe.expect_msg_type::<SaveSnapshotSuccess>().metadata.sequence_nr, sequence_nr);
    }
    let newest = fs::read_dir(snapshot_dir)
      .expect("snapshot directory")
      .map(|entry| entry.expect("entry").path())
      .filter(|path| path.extension().is_some_and(|extension| extension == "snap"))
      .max()
      .expect("the newest snapshot");
    fs::write(newest, b"not a snapshot").expect("damage the newest snapshot");

    let criteria = SnapshotSelection::latest();
    let load = LoadSnapshot { persistence_id: "p1".into(), criteria, to_sequence_nr: u64::MAX };
    snapshots.tell(load, probe.ref_handle());
    let loaded = probe.expect_msg_type::<LoadSnapshotResult>();
    assert_eq!(loaded.snapshot.expect("the older snapshot").metadata.sequence_nr, 1);
    Self { system, snapshots, errors }
  }
}

/// Turns down the errors of the local snapshot store alone, and notes the sources of those.
struct WithoutSnapshotStore(Arc<Mutex<Vec<String>>>);

impl LoggingFilter for WithoutSnapshotStore {
  fn is_error_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool {
    let turned_down = log_class == Some(ActorLogClass::of::<LocalSnapshotStore>());
    if turned_down {
      self.0.lock().expect("turned down").push(log_source.to_owned());
    }
    !turned_down
  }

  fn is_warning_enabled(&self, _: Option<ActorLogClass>, _: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, _: Option<ActorLogClass>, _: &str) -> bool {
    true
  }

  fn is_debug_enabled(&self, _: Option<ActorLogClass>, _: &str) -> bool {
    false
  }
}

/// The `log` of an actor asks the filter of its system (`Logging.scala:583-586`, `Actor.scala:342-350`).
#[test]
fn the_logging_filter_of_the_system_turns_down_a_snapshot_that_cannot_be_read() {
  let root = TempDir::new("load-failure-filter");
  let turned_down = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&turned_down);
  let filter = LoggingFilterSetup::new(move |_| Arc::new(WithoutSnapshotStore(Arc::clone(&noted))));
  let DamagedSnapshot { system, snapshots, mut errors } =
    DamagedSnapshot::load("LoadFailureFilter", root.path(), ActorSystemSetup::empty().with_setup(filter));

  // The store reports a failure before it answers the load, so an error of the store would be the first.
  system.event_stream().publish(Error::new("test".to_owned(), 0, "after the load"));
  assert_eq!(errors.expect_msg_type::<Error>().message(), Some("after the load"));
  assert_eq!(*turned_down.lock().expect("turned down"), [snapshots.path().to_string()]);
  drive_port_future(system.terminate(), dilated(Duration::from_secs(5)))
    .expect("system terminated")
    .expect("no report of the end failed");
}

/// `LocalSnapshotStore.scala:40,108-127`: the store logs each snapshot that it cannot read as an error of
/// the plugin actor, tries the next older one, and keeps nothing of a system that has ended.
#[test]
fn a_snapshot_that_cannot_be_read_is_an_error_in_the_log_of_the_system() {
  let root = TempDir::new("load-failure-log");
  let snapshot_dir = root.path().join("snapshots");
  let timeout = dilated(Duration::from_secs(5));
  let DamagedSnapshot { system, snapshots, mut errors } =
    DamagedSnapshot::load("LoadFailureLog", &snapshot_dir, ActorSystemSetup::empty());
  let error = errors.expect_msg_type::<Error>();
  let message = error.message().expect("a message");
  assert!(message.starts_with("Error loading snapshot [p1, 2, "), "{message}");
  assert!(message.ends_with("], remaining attempts: [1]"), "{message}");
  assert!(error.cause_message().is_some_and(|cause| !cause.is_empty()), "the error carries why the read failed");
  assert!(error.is_cause::<io::Error>());
  assert_eq!(error.log_source(), snapshots.path().to_string());
  assert_eq!(error.log_class(), 3, "the class of the log of an actor");
  assert_eq!(error.actor_log_class(), Some(ActorLogClass::of::<LocalSnapshotStore>()));

  let weak = system.downgrade();
  drop((snapshots, errors, error));
  drive_port_future(system.terminate(), timeout).expect("system terminated").expect("no report of the end failed");
  let reopened = LocalSnapshotStore::open(&snapshot_dir, file_dispatcher());
  assert!(reopened.is_ok(), "the system has released the store: {:?}", reopened.err());
  drop(system);
  let deadline = Instant::now() + timeout;
  while weak.event_stream().is_some() && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(5)));
  }
  assert!(weak.event_stream().is_none(), "the store does not keep the system");
}

/// Notes the executors that the dispatchers of a system make, and those that they shut down.
#[derive(Default)]
struct ExecutorLog {
  made: Mutex<Vec<String>>,
  ended: Mutex<Vec<String>>,
}

struct LoggedFactory {
  threads: ForkJoinExecutorFactory,
  log: Arc<ExecutorLog>,
}

struct LoggedExecutor {
  threads: Box<dyn DispatcherExecutor>,
  name: String,
  log: Arc<ExecutorLog>,
}

impl LoggedFactory {
  fn log(&self, name: &str, threads: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    self.log.made.lock().expect("made").push(name.to_owned());
    Box::new(LoggedExecutor { threads, name: name.to_owned(), log: Arc::clone(&self.log) })
  }
}

impl DispatcherExecutorFactory for LoggedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.log(name, self.threads.create(name))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.log(name, self.threads.create_with_settings(name, settings))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.log(name, self.threads.create_pinned(name))
  }
}

impl DispatcherExecutor for LoggedExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.threads.execute(task)
  }

  fn offer(&self, task: Runnable) -> Result<Option<Runnable>, ExecutionFailure> {
    self.threads.offer(task)
  }

  fn is_at_full_throttle(&self) -> bool {
    self.threads.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.log.ended.lock().expect("ended").push(self.name.clone());
    self.threads.shutdown();
  }
}

fn sorted(names: &Mutex<Vec<String>>) -> Vec<String> {
  let mut names = names.lock().expect("names").clone();
  names.sort();
  names
}

/// `LocalSnapshotStore.scala:47,64-72,83-97` and `reference.conf:280-282,299-301`: the plugin actors and
/// their file work run on the dispatchers of the system, which ends their threads.
#[test]
fn file_plugins_run_on_the_persistence_dispatchers_that_end_with_the_system() {
  let root = TempDir::new("dispatchers");
  let timeout = dilated(Duration::from_secs(5));
  let log = Arc::new(ExecutorLog::default());
  let threads = ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads"));
  let factory = Arc::new(LoggedFactory { threads, log: Arc::clone(&log) });
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5))
    .with_shutdown_timeout(DEFAULT_DISPATCHER_ID, dilated(Duration::from_secs(60)));
  let persistence_setup = PersistenceSetup::new()
    .with_plugin("std.file-journal", FileJournal::plugin_settings(root.path().join("journal")))
    .with_plugin("std.local-snapshot", LocalSnapshotStore::plugin_settings(root.path().join("snapshots")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(persistence_setup);
  let mut system = ActorSystem::with_setup("FileIo", Arc::new(ChannelBoundary::new()), setup);
  let count_of = |id: &str| {
    let name = format!("FileIo-{id}");
    log.made.lock().expect("made").iter().filter(|made| made.starts_with(&name)).count()
  };

  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  let snapshots = persistence.snapshot_store_for("std.local-snapshot").expect("snapshot store actor");
  let mut probe = TestProbe::new(&mut system);
  let metadata = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: 1, timestamp_millis: 100 };
  assert_eq!(count_of(PersistenceDispatchers::DEFAULT_STREAM_DISPATCHER_ID), 0, "no file work yet");
  snapshots.tell(SaveSnapshot { metadata, snapshot: Message::new("state".to_owned()) }, probe.ref_handle());
  assert_eq!(probe.expect_msg_type::<SaveSnapshotSuccess>().metadata.sequence_nr, 1);
  assert_eq!(
    count_of(PersistenceDispatchers::DEFAULT_STREAM_DISPATCHER_ID),
    1,
    "the save ran on the stream dispatcher"
  );
  assert_eq!(count_of(PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID), 1, "the actor has a thread of its own");

  let journal = persistence.journal_for("std.file-journal").expect("journal actor");
  let read = ReplayMessages {
    from_sequence_nr: 1,
    to_sequence_nr: u64::MAX,
    max: u64::MAX,
    persistence_id: "p1".into(),
    persistent_actor: probe.ref_handle(),
  };
  assert_eq!(count_of(PersistenceDispatchers::DEFAULT_REPLAY_DISPATCHER_ID), 0, "no replay yet");
  journal.tell(read, probe.ref_handle());
  assert!(matches!(probe.expect_msg_type::<ReplayResponse>(), ReplayResponse::RecoverySuccess { .. }));
  assert_eq!(
    count_of(PersistenceDispatchers::DEFAULT_REPLAY_DISPATCHER_ID),
    1,
    "the read ran on the replay dispatcher"
  );
  assert_eq!(count_of(PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID), 2, "one thread for each plugin actor");
  let event = PersistentRepr {
    persistence_id: "p1".into(),
    sequence_nr: 1,
    writer_uuid: "w1".into(),
    timestamp_millis: 0,
    manifest: Default::default(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new("event".to_owned()),
    sender: None,
  };
  let write = AtomicWrite::new(vec![Arc::new(event)]).expect("one event");
  journal.tell(
    WriteMessages {
      messages: DropOneByOne(vec![PersistentEnvelope::Atomic(write)]),
      persistent_actor: probe.ref_handle(),
      actor_instance_id: 1,
      bypass_circuit_breaker: false,
    },
    probe.ref_handle(),
  );
  assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessagesSuccessful));
  assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessageSuccess { .. }));
  assert_eq!(
    count_of(PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID),
    2,
    "the write ran inside the journal actor"
  );

  assert_eq!(sorted(&log.ended), Vec::<String>::new());
  drop(persistence);
  drive_port_future(system.terminate(), timeout).expect("system terminated").expect("no report of the end failed");
  let deadline = Instant::now() + timeout;
  while sorted(&log.ended) != sorted(&log.made) && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(5)));
  }
  assert_eq!(sorted(&log.ended), sorted(&log.made), "every executor ends with the system");
}

/// A plugin reads the names of its dispatchers from its configuration (`LocalSnapshotStore.scala:47`,
/// `LeveldbRecovery.scala:33-34`, `Persistence.scala:409`), so the default ones need not exist.
#[test]
fn file_plugins_run_on_the_dispatchers_that_their_settings_name() {
  let root = TempDir::new("named-dispatchers");
  let log = Arc::new(ExecutorLog::default());
  let threads = ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads"));
  let factory = Arc::new(LoggedFactory { threads, log: Arc::clone(&log) });
  let dispatchers = ["app.blocking", "app.replay", "app.stream"].into_iter().fold(
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::clone(&factory) as _, Throughput::new(5)),
    |defined, id| defined.with_executor(id, Arc::clone(&factory) as _, Throughput::new(1)),
  );
  let journal = FileJournal::plugin_settings_with(root.path().join("journal"), "app.replay");
  let snapshots = LocalSnapshotStore::plugin_settings_with(root.path().join("snapshots"), "app.stream");
  let persistence_setup = PersistenceSetup::new()
    .with_plugin("app.journal", journal.with_dispatcher("app.blocking"))
    .with_plugin("app.snapshots", snapshots.with_dispatcher("app.blocking"));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(persistence_setup);
  let mut system = ActorSystem::with_setup("NamedFileIo", Arc::new(ChannelBoundary::new()), setup);
  let made = |id: &str| {
    let name = format!("NamedFileIo-{id}");
    log.made.lock().expect("made").iter().any(|made| made.starts_with(&name))
  };
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  let journal = persistence.journal_for("app.journal").expect("journal actor");
  let snapshots = persistence.snapshot_store_for("app.snapshots").expect("snapshot store actor");
  let mut probe = TestProbe::new(&mut system);

  assert!(!made("app.replay"), "no replay yet");
  let read = ReplayMessages {
    from_sequence_nr: 1,
    to_sequence_nr: u64::MAX,
    max: u64::MAX,
    persistence_id: "p1".into(),
    persistent_actor: probe.ref_handle(),
  };
  journal.tell(read, probe.ref_handle());
  assert!(matches!(probe.expect_msg_type::<ReplayResponse>(), ReplayResponse::RecoverySuccess { .. }));
  assert!(made("app.replay") && made("app.blocking"));

  assert!(!made("app.stream"), "no file work of the snapshot store yet");
  let metadata = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: 1, timestamp_millis: 100 };
  snapshots.tell(SaveSnapshot { metadata, snapshot: Message::new("state".to_owned()) }, probe.ref_handle());
  assert_eq!(probe.expect_msg_type::<SaveSnapshotSuccess>().metadata.sequence_nr, 1);
  assert!(made("app.stream"));
}

#[test]
fn a_store_does_its_file_work_on_the_threads_of_its_dispatcher() {
  let dir = TempDir::new("thread-names");
  let driver = TestDriver(dilated(Duration::from_secs(5)));
  let (loads, load_threads) = mpsc::channel();
  let attempts = NonZeroUsize::new(2).expect("two attempts");
  let store = LocalSnapshotStore::open_with(dir.path(), file_dispatcher(), attempts, move |_| {
    drop(loads.send(thread::current().name().map(str::to_owned)));
  })
  .expect("open snapshot store");
  driver.drive(store.save_snapshot(snap_rec("p1", 1, 100))).expect("driver").expect("save");
  let saved = fs::read_dir(dir.path()).expect("list").map(|entry| entry.expect("entry").path());
  let saved: Vec<_> = saved.filter(|path| path.extension().is_some_and(|kind| kind == "snap")).collect();
  fs::write(&saved[0], b"damaged").expect("damage the snapshot");
  assert!(driver.drive(store.load_snapshot("p1", SnapshotSelection::latest())).expect("driver").is_err());
  let name = load_threads.try_recv().expect("a failed attempt").expect("a named thread");
  let expected = format!("FileDispatcher-{}", PersistenceDispatchers::DEFAULT_STREAM_DISPATCHER_ID);
  assert!(name.starts_with(&expected), "ran on {name}");
}

/// `Dispatchers.lookup` fails for an id that no configuration has (`Dispatchers.scala:149`).
#[test]
fn file_plugins_do_not_start_on_a_dispatcher_that_nothing_defines() {
  let root = TempDir::new("no-dispatchers");
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let persistence_setup = PersistenceSetup::new()
    .with_plugin(
      "std.file-journal",
      FileJournal::plugin_settings_with(root.path().join("journal"), "no-such-dispatcher"),
    )
    .with_plugin(
      "std.local-snapshot",
      LocalSnapshotStore::plugin_settings_with(root.path().join("snapshots"), "no-such-dispatcher"),
    );
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence_setup);
  let system = ActorSystem::with_setup("NoFileDispatchers", Arc::new(ChannelBoundary::new()), setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  let journal = persistence.journal_for("std.file-journal").expect_err("no dispatcher for the journal");
  let snapshots = persistence.snapshot_store_for("std.local-snapshot").expect_err("no dispatcher for the store");
  for error in [journal, snapshots] {
    assert!(
      matches!(&error, PluginLookupError::Extension(cause) if cause.cause_name() == "ConfigurationException"),
      "{error:?}"
    );
  }
}

#[test]
fn file_plugin_settings_hold_root_lock_without_reopen_and_reject_locked_roots() {
  let root = TempDir::new("plugin-root-lock");
  let journal_dir = root.path().join("journal");
  let snapshot_dir = root.path().join("snapshots");

  let held_journal = FileJournal::open(&journal_dir, file_dispatcher()).expect("hold journal root lock");
  let held_snapshot = LocalSnapshotStore::open(&snapshot_dir, file_dispatcher()).expect("hold snapshot root lock");

  let persistence_setup = PersistenceSetup::new()
    .with_plugin("std.file-journal", FileJournal::plugin_settings(&journal_dir))
    .with_default_journal("std.file-journal")
    .with_plugin("std.local-snapshot", LocalSnapshotStore::plugin_settings(&snapshot_dir))
    .with_default_snapshot_store("std.local-snapshot");

  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence_setup);
  let system = ActorSystem::with_setup("StdFileLockCheck", Arc::new(ChannelBoundary::new()), setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");

  let j_err = persistence.journal_for("").expect_err("locked journal root must fail plugin startup");
  assert!(matches!(&j_err, PluginLookupError::Extension(cause) if cause.cause_name() == "IoError"), "{j_err:?}");
  let s_err = persistence.snapshot_store_for("").expect_err("locked snapshot root must fail plugin startup");
  assert!(matches!(&s_err, PluginLookupError::Extension(cause) if cause.cause_name() == "IoError"), "{s_err:?}");

  drop((held_journal, held_snapshot));

  let _journal_actor = persistence.journal_for("").expect("journal starts after root lock is released");
  let _snapshot_actor = persistence.snapshot_store_for("").expect("snapshot store starts after root lock is released");

  let competing_j =
    FileJournal::open(&journal_dir, file_dispatcher()).err().expect("running journal actor must keep root lock");
  assert_eq!(competing_j.kind(), ErrorKind::WouldBlock);
  let competing_s = LocalSnapshotStore::open(&snapshot_dir, file_dispatcher())
    .err()
    .expect("running snapshot actor must keep root lock");
  assert_eq!(competing_s.kind(), ErrorKind::WouldBlock);

  drop(persistence);
  let term = system.terminate();
  drive_port_future(term, dilated(Duration::from_secs(5)))
    .expect("system terminated")
    .expect("no report of the end failed");
  drop(system);

  FileJournal::open(&journal_dir, file_dispatcher()).expect("journal root lock released after system termination");
  LocalSnapshotStore::open(&snapshot_dir, file_dispatcher())
    .expect("snapshot root lock released after system termination");
}

#[test]
fn blocking_port_future_isolates_io_off_caller_thread_and_panics_if_polled_after_done() {
  let dir = TempDir::new("blocking-isolation");
  let journal = FileJournal::open(dir.path(), file_dispatcher()).expect("open journal");
  for pid in ["orders", "accounts"] {
    let mut fut = journal.read_highest_sequence_nr(pid, 0);
    let mut pinned = Pin::new(&mut fut);
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(pinned.as_mut().poll(&mut cx), Poll::Pending, "first poll must offload blocking I/O");

    let mut ready_out = None;
    for _ in 0..500 {
      if let Poll::Ready(val) = pinned.as_mut().poll(&mut cx) {
        ready_out = Some(val);
        break;
      }
      thread::sleep(dilated(Duration::from_millis(2)));
    }
    assert_eq!(ready_out, Some(Ok(0)));
    let panicked = catch_unwind(AssertUnwindSafe(|| {
      let mut cx2 = Context::from_waker(Waker::noop());
      drop(pinned.as_mut().poll(&mut cx2));
    }));
    assert!(panicked.is_err(), "polling BlockingPortFuture after completion must panic");
  }
}

#[test]
fn crash_recovery_recovers_truncated_journal_leftover_tmps_and_replay_failure_prefix() {
  let dir = TempDir::new("crash-recovery");
  let driver = TestDriver(dilated(Duration::from_secs(5)));

  let (r1, r2a, r2b, r3) = (
    journal_rec("orders", 1, "wA", false),
    journal_rec("orders", 2, "wA", false),
    journal_rec("orders", 2, "wB", false),
    journal_rec("orders", 3, "wB", false),
  );
  let journal_dir = dir.path().join("journal");
  {
    let journal = FileJournal::open(&journal_dir, file_dispatcher()).expect("open journal");
    let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone(), r2a.clone()]).expect("b1");
    let b2 = JournalWriteBatch::new("orders".into(), vec![r2b.clone(), r3.clone()]).expect("b2");
    driver.drive(journal.write_messages(vec![b1, b2])).expect("driver").expect("write");
  }

  let tmp_file = journal_dir.join("j_6f7264657273.log.9999.1.tmp");
  fs::write(&tmp_file, b"partial-temp-data").expect("plant tmp");
  let log_file = journal_dir.join("j_6f7264657273.log");
  let existing_log = fs::read(&log_file).expect("read existing log");
  let mut handle = OpenOptions::new().append(true).open(&log_file).expect("open log");
  handle.write_all(&existing_log[..24]).expect("append crash tail");
  drop(handle);

  {
    let recovered = FileJournal::open(&journal_dir, file_dispatcher()).expect("recover journal");
    assert!(!tmp_file.exists(), "leftover .tmp must be removed on open");
    assert_eq!(driver.drive(recovered.read_highest_sequence_nr("orders", 0)).expect("driver").expect("high"), 3);
    let rows = driver.drive(collect_replay(&recovered, "orders", 1, 3, 10)).expect("driver").expect("replay");
    assert_eq!(rows, vec![r1.clone(), r2a.clone(), r2b.clone(), r3.clone()]);
    driver.drive(recovered.delete_messages_to("orders", 2)).expect("driver").expect("delete");
  }
  {
    let reopened = FileJournal::open(&journal_dir, file_dispatcher()).expect("reopen after delete");
    assert_eq!(driver.drive(reopened.read_highest_sequence_nr("orders", 0)).expect("driver").expect("high"), 3);
    let rows = driver.drive(collect_replay(&reopened, "orders", 1, 3, 10)).expect("driver").expect("replay");
    assert_eq!(rows, vec![r3.clone()]);
  }

  for mode in TckMode::all() {
    let corrupt_dir = TempDir::new("corrupt-prefix");
    let journal = FileJournal::open(corrupt_dir.path(), file_dispatcher()).expect("open");
    let b1 = JournalWriteBatch::new("orders".into(), vec![r1.clone(), r2a.clone()]).expect("b1");
    let b2 = JournalWriteBatch::new("orders".into(), vec![r2b.clone(), r3.clone()]).expect("b2");
    driver.drive(journal.write_messages(vec![b1])).expect("driver").expect("write b1");
    let path = corrupt_dir.path().join("j_6f7264657273.log");
    let first_len = fs::metadata(&path).expect("meta").len() as usize;
    driver.drive(journal.write_messages(vec![b2])).expect("driver").expect("write b2");
    let mut bytes = fs::read(&path).expect("read log");
    bytes[first_len + 14] ^= 0xFF;
    fs::write(&path, bytes).expect("corrupt second frame");
    let cause = JournalTck::verify_replay_failure(journal, mode, "orders", &[r1.clone(), r2a.clone()]);
    assert!(matches!(cause, JournalError::IoFailure(_)), "expected IoFailure, got {cause:?}");
  }

  let snap_dir = dir.path().join("snaps");
  {
    let snaps = LocalSnapshotStore::open(&snap_dir, file_dispatcher()).expect("open snaps");
    driver.drive(snaps.save_snapshot(snap_rec("p1", 5, 500))).expect("driver").expect("save");
  }
  let snap_tmp = snap_dir.join("s_7031_00000000000000000006_00000000000000000600.snap.1.1.tmp");
  fs::write(&snap_tmp, b"incomplete").expect("plant snap tmp");
  let snaps = LocalSnapshotStore::open(&snap_dir, file_dispatcher()).expect("reopen snaps");
  assert!(!snap_tmp.exists());
  assert_eq!(
    driver.drive(snaps.load_snapshot("p1", SnapshotSelection::latest())).expect("driver").expect("load"),
    Some(snap_rec("p1", 5, 500))
  );

  let state_dir = dir.path().join("states");
  {
    let states = FileDurableStateStore::open(&state_dir, file_dispatcher()).expect("open states");
    driver.drive(states.upsert_object(state_rec("p1", 1, "t1"))).expect("driver").expect("rev 1");
    driver.drive(states.upsert_object(state_rec("p1", 2, "t2"))).expect("driver").expect("rev 2");
    driver.drive(states.delete_object("p1", Some(3))).expect("driver").expect("tombstone rev 3");
  }
  let state_tmp = state_dir.join("d_7031.state.1.1.tmp");
  fs::write(&state_tmp, b"incomplete").expect("plant state tmp");
  {
    let states = FileDurableStateStore::open(&state_dir, file_dispatcher()).expect("reopen states");
    assert!(!state_tmp.exists());
    assert_eq!(driver.drive(states.get_object("p1")).expect("driver").expect("get"), (None, 3));
    assert_eq!(
      driver.drive(states.upsert_object(state_rec("p1", 1, "stale"))).expect("driver"),
      Err(DurableStateError::RevisionConflict { expected: 4, actual: 1 })
    );
    driver.drive(states.upsert_object(state_rec("p1", 4, "t4"))).expect("driver").expect("rev 4");
  }
  let states = FileDurableStateStore::open(&state_dir, file_dispatcher()).expect("reopen states after rev 4");
  assert_eq!(driver.drive(states.get_object("p1")).expect("driver").expect("get"), (Some(state_rec("p1", 4, "t4")), 4));
}

/// `reference.conf:74-95`: the module brings its dispatchers itself, so a setup of the plugins alone starts them.
#[test]
fn file_plugins_start_with_the_persistence_setup_alone() {
  let root = TempDir::new("setup-alone");
  let persistence_setup = PersistenceSetup::new()
    .with_plugin("std.file-journal", FileJournal::plugin_settings(root.path().join("journal")))
    .with_plugin("std.local-snapshot", LocalSnapshotStore::plugin_settings(root.path().join("snapshots")));
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence_setup);
  let mut system = ActorSystem::with_setup("SetupAlone", Arc::new(ChannelBoundary::new()), setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  persistence.journal_for("std.file-journal").expect("journal actor");
  let snapshots = persistence.snapshot_store_for("std.local-snapshot").expect("snapshot store actor");

  let mut probe = TestProbe::new(&mut system);
  let metadata = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: 1, timestamp_millis: 100 };
  snapshots.tell(SaveSnapshot { metadata, snapshot: Message::new("state".to_owned()) }, probe.ref_handle());
  assert_eq!(probe.expect_msg_type::<SaveSnapshotSuccess>().metadata.sequence_nr, 1);
}

/// `ActorSystem.scala:857`: an application's own definition goes ahead of the `reference.conf` of the module, and
/// the dispatchers that it does not define stay as the module has them.
#[test]
fn a_dispatcher_of_the_application_goes_ahead_of_the_one_of_the_persistence_setup() {
  let root = TempDir::new("setup-override");
  let logged = || {
    let log = Arc::new(ExecutorLog::default());
    let threads = ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads"));
    (Arc::new(LoggedFactory { threads, log: Arc::clone(&log) }), log)
  };
  let ((default_factory, default_log), (own_factory, own_log)) = (logged(), logged());
  let stream = PersistenceDispatchers::DEFAULT_STREAM_DISPATCHER_ID;
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default_factory, Throughput::new(5))
    .with_executor(stream, own_factory, Throughput::new(1));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(
      PersistenceSetup::new().with_plugin("std.local-snapshot", LocalSnapshotStore::plugin_settings(root.path())),
    )
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("OwnStream", Arc::new(ChannelBoundary::new()), setup);
  let persistence = Persistence::get(&system.downgrade()).expect("persistence extension");
  let snapshots = persistence.snapshot_store_for("std.local-snapshot").expect("snapshot store actor");
  let mut probe = TestProbe::new(&mut system);
  let metadata = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: 1, timestamp_millis: 100 };
  snapshots.tell(SaveSnapshot { metadata, snapshot: Message::new("state".to_owned()) }, probe.ref_handle());
  assert_eq!(probe.expect_msg_type::<SaveSnapshotSuccess>().metadata.sequence_nr, 1);

  let made_for = |log: &ExecutorLog, id: &str| {
    let name = format!("OwnStream-{id}");
    log.made.lock().expect("made").iter().filter(|made| made.starts_with(&name)).count()
  };
  let plugin = PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID;
  assert_eq!((made_for(&own_log, stream), made_for(&default_log, stream)), (1, 0), "the file work ran on the own pool");
  assert_eq!((made_for(&own_log, plugin), made_for(&default_log, plugin)), (0, 1), "the plugin actor kept the default");
}

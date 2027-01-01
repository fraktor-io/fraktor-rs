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

//! Replays `specs/interface/persistence_file_plugin_release_contract.qnt` on the file journal of a real
//! [`ActorSystem`], and checks the snapshot store and a running replay in the same way (#3740).
//!
//! The thread of a plugin that stops waits right after it has told its end, before it lets go of its actor.
//! So whatever the plugin releases only then is still held while the test looks.

use std::{
  any::Any,
  collections::VecDeque,
  env, fs, io,
  num::NonZeroUsize,
  path::{Path, PathBuf},
  process,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Condvar, Mutex,
  },
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::DebugSettings, ActorSystem},
    logging::{EventSink, LogEvent},
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  drop_one_by_one::DropOneByOne,
  message::Message,
};
use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable,
};
use fraktor_persistence_adaptor_std::storage::{FileJournal, LocalSnapshotStore};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceDispatchers, PersistenceSetup, PluginLookupError},
  journal::{
    protocol::{AtomicWrite, PersistentEnvelope, ReplayMessages, WriteMessages, WriteResponse},
    JournalSettings, ReplayFilterSettings,
  },
};
use fraktor_persistence_tck::file_dispatcher;
use fraktor_persistence_testkit::dilated;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{run_mbt, Walks};

const SPEC: &str = "specs/interface/persistence_file_plugin_release_contract.qnt";
const SYSTEM: &str = "FileRelease";
const JOURNAL: &str = "release.journal";
const SNAPSHOTS: &str = "release.snapshots";
const LIMIT: Duration = Duration::from_secs(20);

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new() -> Self {
    let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    Self(env::temp_dir().join(format!("fraktor-file-release-{}-{id}", process::id())))
  }

  fn journal(&self) -> PathBuf {
    self.0.join("journal")
  }

  fn snapshots(&self) -> PathBuf {
    self.0.join("snapshots")
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

#[derive(Default)]
struct Seen {
  holding: bool,
  restarted: usize,
  stopped: usize,
}

/// Holds the thread of a plugin that has told its end.
///
/// `FaultHandling.finishTerminate` publishes "stopped" after the parent and the watchers know of the end, and
/// before it clears the fields of the cell (`FaultHandling.scala:263-274`).
#[derive(Default)]
struct PluginThreads {
  seen: Mutex<Seen>,
  changed: Condvar,
}

impl PluginThreads {
  fn change(&self, change: impl FnOnce(&mut Seen)) {
    change(&mut self.seen.lock().expect("seen"));
    self.changed.notify_all();
  }

  /// Returns whether `holds` ended in time.
  fn wait_while(&self, holds: impl FnMut(&mut Seen) -> bool) -> bool {
    let seen = self.seen.lock().expect("seen");
    let (_seen, wait) = self.changed.wait_timeout_while(seen, dilated(LIMIT), holds).expect("seen");
    !wait.timed_out()
  }
}

impl EventSink for PluginThreads {
  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }

  fn publish(&self, event: &dyn LogEvent) {
    if ![JOURNAL, SNAPSHOTS].iter().any(|plugin| event.log_source().ends_with(&format!("/system/{plugin}"))) {
      return;
    }
    match event.message() {
      | Some("stopped") => {
        self.change(|seen| seen.stopped += 1);
        // The test reports a thread that nobody let go. A panic here would end the process.
        self.wait_while(|seen| seen.holding);
      },
      | Some("restarted") => self.change(|seen| seen.restarted += 1),
      | _ => {},
    }
  }
}

/// The probe has handled everything that was sent to it before.
#[derive(Clone, Debug)]
struct Watched;

/// An actor system whose plugins keep their files below one directory.
struct Host {
  system: ActorSystem,
  probe: TestProbe,
  threads: Arc<PluginThreads>,
}

impl Host {
  fn start(dir: &TempDir, pools: Arc<dyn DispatcherExecutorFactory>, journal: JournalSettings) -> Self {
    let persistence = PersistenceSetup::new()
      .with_plugin(JOURNAL, FileJournal::plugin_settings(dir.journal()).with_journal(journal))
      .with_plugin(SNAPSHOTS, LocalSnapshotStore::plugin_settings(dir.snapshots()));
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pools, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatchers)
      .with_setup(DebugSettings::defaults().with_lifecycle(true))
      .with_setup(persistence);
    let mut system = ActorSystem::with_setup(SYSTEM, Arc::new(ChannelBoundary::new()), setup);
    let threads = Arc::new(PluginThreads::default());
    system.set_event_sink(Arc::clone(&threads) as Arc<dyn EventSink>);
    let probe = TestProbe::new(&mut system);
    Self { system, probe, threads }
  }

  fn persistence(&self) -> Arc<Persistence> {
    Persistence::get(&self.system.downgrade()).expect("the persistence extension")
  }

  fn journal(&self) -> Result<ActorRef, PluginLookupError> {
    self.persistence().journal_for(JOURNAL)
  }

  fn replay(&self, journal: &ActorRef) {
    let request = ReplayMessages {
      from_sequence_nr: 1,
      to_sequence_nr: u64::MAX,
      max: u64::MAX,
      persistence_id: "p1".into(),
      persistent_actor: self.probe.ref_handle(),
    };
    journal.tell(request, self.probe.ref_handle());
  }

  /// Writes one event and waits until the journal has confirmed it.
  fn write(&mut self, journal: &ActorRef, sequence_nr: u64) {
    let event = PersistentRepr {
      persistence_id: "p1".into(),
      sequence_nr,
      writer_uuid: "w1".into(),
      timestamp_millis: 0,
      manifest: Default::default(),
      tags: Vec::new(),
      deleted: false,
      payload: Message::new(format!("event-{sequence_nr}")),
      sender: None,
    };
    let write = AtomicWrite::new(vec![Arc::new(event)]).expect("one event");
    let request = WriteMessages {
      messages: DropOneByOne(vec![PersistentEnvelope::Atomic(write)]),
      persistent_actor: self.probe.ref_handle(),
      actor_instance_id: 1,
      bypass_circuit_breaker: false,
    };
    journal.tell(request, self.probe.ref_handle());
    assert!(matches!(self.probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessagesSuccessful));
    assert!(matches!(self.probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessageSuccess { .. }));
  }

  /// Makes the journal fail, and returns when its next incarnation runs. A replay fails its actor when the
  /// filter has no window.
  fn restart(&self, journal: &ActorRef) {
    let restarted = self.threads.seen.lock().expect("seen").restarted;
    self.replay(journal);
    assert!(self.threads.wait_while(|seen| seen.restarted == restarted), "the journal restarts");
  }

  /// Starts a journal that refuses its settings, and returns when it has told its end.
  fn journal_ends_at_start(&self) {
    self.threads.change(|seen| seen.holding = true);
    self.journal().expect("the journal");
    assert!(self.threads.wait_while(|seen| seen.stopped == 0), "the journal ends");
  }

  /// Stops `plugin` alone, and returns when its watcher knows.
  ///
  /// The probe watches in its own turn. A `Watch` that reaches the plugin behind its `Terminate` is answered only
  /// after the held thread goes on (`Mailbox.scala:312-330`), so the plugin stops when the probe has watched.
  fn stop(&mut self, plugin: &ActorRef) {
    self.probe.watch(plugin);
    let probe = self.probe.ref_handle();
    probe.tell(Watched, probe.no_sender());
    self.probe.expect_msg_type::<Watched>();
    self.threads.change(|seen| seen.holding = true);
    self.system.stop(plugin);
    self.probe.expect_terminated(plugin, LIMIT);
  }

  /// Returns when `when_terminated` is complete.
  fn terminate(&self) {
    self.threads.change(|seen| seen.holding = true);
    self.system.terminate().await_result(dilated(LIMIT));
  }
}

impl Drop for Host {
  fn drop(&mut self) {
    self.threads.change(|seen| seen.holding = false);
  }
}

fn pools() -> Arc<ForkJoinExecutorFactory> {
  Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")))
}

/// Settings that a journal refuses before it takes its store (`AsyncWriteJournal.scala:76-77`).
fn refused_settings() -> JournalSettings {
  JournalSettings::new().with_replay_batch_size(0)
}

fn open_journal(dir: &Path) -> io::Result<FileJournal> {
  FileJournal::open(dir, file_dispatcher())
}

/// What the plugin dispatcher runs besides the actor: the calls that the actor has started.
#[derive(Default)]
struct Calls {
  held: Mutex<Option<VecDeque<Runnable>>>,
}

impl Calls {
  fn hold(&self) {
    *self.held.lock().expect("calls") = Some(VecDeque::new());
  }

  /// Runs the call that has waited longest, and returns whether there was one.
  fn run_next(&self) -> bool {
    let next = self.held.lock().expect("calls").as_mut().and_then(VecDeque::pop_front);
    next.map(Runnable::run).is_some()
  }

  /// Keeps `task` if it is a call while the calls are held. Only the task of a mailbox has an affinity key.
  fn keep(&self, task: Runnable) -> Option<Runnable> {
    let mut held = self.held.lock().expect("calls");
    match held.as_mut() {
      | Some(calls) if task.affinity_key().is_none() => {
        calls.push_back(task);
        None
      },
      | _ => Some(task),
    }
  }
}

struct CallHoldingFactory {
  pools: Arc<ForkJoinExecutorFactory>,
  calls: Arc<Calls>,
}

impl CallHoldingFactory {
  fn wrap(&self, name: &str, pool: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    if name.starts_with(&format!("{SYSTEM}-{}", PersistenceDispatchers::DEFAULT_PLUGIN_DISPATCHER_ID)) {
      Box::new(CallHoldingExecutor { pool, calls: Arc::clone(&self.calls) })
    } else {
      pool
    }
  }
}

impl DispatcherExecutorFactory for CallHoldingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.wrap(name, self.pools.create(name))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.wrap(name, self.pools.create_with_settings(name, settings))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.wrap(name, self.pools.create_pinned(name))
  }
}

struct CallHoldingExecutor {
  pool: Box<dyn DispatcherExecutor>,
  calls: Arc<Calls>,
}

impl DispatcherExecutor for CallHoldingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.calls.keep(task).map_or(Ok(()), |task| self.pool.execute(task))
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum SystemState {
  Down,
  Up,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum Journal {
  Absent,
  Serving,
  Refused,
  Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum Root {
  Free,
  HeldByJournal,
  HeldByOther,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReleaseState {
  system: SystemState,
  journal: Journal,
  root: Root,
}

struct Scene {
  dir: TempDir,
  /// The running system, or the last one, whose plugin threads wait until the next step.
  host: Option<Host>,
  system: SystemState,
  journal: Journal,
  journal_ref: Option<ActorRef>,
  other: Option<FileJournal>,
  sequence_nr: u64,
}

impl Scene {
  fn new() -> Self {
    Self {
      dir: TempDir::new(),
      host: None,
      system: SystemState::Down,
      journal: Journal::Absent,
      journal_ref: None,
      other: None,
      sequence_nr: 0,
    }
  }

  fn running(&mut self) -> (&mut Host, ActorRef) {
    (self.host.as_mut().expect("a system"), self.journal_ref.clone().expect("a journal"))
  }

  /// Proves that the journal answers.
  fn serve(&mut self) {
    self.sequence_nr += 1;
    let sequence_nr = self.sequence_nr;
    let (host, journal) = self.running();
    host.write(&journal, sequence_nr);
    self.journal = Journal::Serving;
  }

  fn start_system(&mut self) {
    // The journal fails at each replay, which is how a step restarts it.
    let failing = JournalSettings::new().with_replay_filter(ReplayFilterSettings::new().with_window_size(0));
    let host = Host::start(&self.dir, pools(), failing);
    self.journal_ref = host.journal().ok();
    self.host = Some(host);
    self.system = SystemState::Up;
    if self.journal_ref.is_some() {
      self.serve();
    } else {
      self.journal = Journal::Refused;
    }
  }

  fn start_system_with_refused_settings(&mut self) {
    let host = Host::start(&self.dir, pools(), refused_settings());
    host.journal_ends_at_start();
    self.host = Some(host);
    (self.system, self.journal) = (SystemState::Up, Journal::Ended);
  }

  fn restart_journal(&mut self) {
    let (host, journal) = self.running();
    host.restart(&journal);
    self.serve();
  }

  fn stop_journal(&mut self) {
    let (host, journal) = self.running();
    host.stop(&journal);
    self.journal = Journal::Ended;
  }

  fn terminate_system(&mut self) {
    self.host.as_ref().expect("a system").terminate();
    (self.system, self.journal, self.journal_ref) = (SystemState::Down, Journal::Absent, None);
  }

  /// Lets the plugin threads of the last step go on. A system that has ended goes with them.
  fn let_go(&mut self) {
    if let Some(host) = &self.host {
      host.threads.change(|seen| seen.holding = false);
    }
    if self.system == SystemState::Down {
      self.host = None;
    }
  }
}

impl ReplayDriver for Scene {
  type State = ReleaseState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.let_go();
    match step.action_taken() {
      | "init" => *self = Self::new(),
      | "startSystem" => self.start_system(),
      | "startSystemWithRefusedSettings" | "mutantRefusedStartKeepsRoot" => self.start_system_with_refused_settings(),
      | "restartJournal" | "mutantRestartGivesRootUp" => self.restart_journal(),
      | "stopJournal" | "mutantStopKeepsRoot" => self.stop_journal(),
      | "terminateSystem" | "mutantTerminateKeepsRoot" => self.terminate_system(),
      | "takeRoot" => self.other = Some(open_journal(&self.dir.journal())?),
      | "giveRootBack" => self.other = None,
      | unknown => return Err(io::Error::other(format!("unexpected Quint action `{unknown}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let root = match (&self.other, open_journal(&self.dir.journal())) {
      | (Some(_), _) => Root::HeldByOther,
      | (None, Ok(_)) => Root::Free,
      | (None, Err(_)) => Root::HeldByJournal,
    };
    Ok(ReleaseState { system: self.system, journal: self.journal, root })
  }

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }
}

impl State<Scene> for ReleaseState {
  fn from_driver(driver: &Scene) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Scene {
  type State = ReleaseState;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }

  fn config() -> Config {
    Config { state: &["state"], ..Config::default() }
  }
}

fn walks(step: &str) -> Walks<'_> {
  Walks { step, count: 10, steps: 16 }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_file_plugin_release_matches_quint_spec() {
  let states = run_mbt(SPEC, &walks("step"), Scene::new()).unwrap_or_else(|divergence| panic!("{divergence}"));
  assert!(states > 100, "replayed only {states} states");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_file_plugin_release_rejects_mutants() {
  let (free, held) = (r#"{"tag":"Free"}"#, r#"{"tag":"HeldByJournal"}"#);
  for (step, action, model, journal) in [
    ("mutantRefusedStartStep", "mutantRefusedStartKeepsRoot", held, free),
    ("mutantTerminateStep", "mutantTerminateKeepsRoot", held, free),
    ("mutantStopStep", "mutantStopKeepsRoot", held, free),
    ("mutantRestartStep", "mutantRestartGivesRootUp", free, held),
  ] {
    let divergence = run_mbt(SPEC, &walks(step), Scene::new()).expect_err(step);
    let expected = format!(" {action}.root: expected {model}, got {journal}");
    assert!(divergence.ends_with(&expected), "{divergence}");
  }
}

#[test]
fn both_roots_are_free_when_the_system_has_terminated() {
  let dir = TempDir::new();
  let host = Host::start(&dir, pools(), JournalSettings::new());
  host.journal().expect("the journal");
  host.persistence().snapshot_store_for(SNAPSHOTS).expect("the snapshot store");
  assert!(open_journal(&dir.journal()).is_err(), "the journal owns its root");
  assert!(LocalSnapshotStore::open(dir.snapshots(), file_dispatcher()).is_err(), "the store owns its root");
  host.terminate();
  let journal = open_journal(&dir.journal());
  assert!(journal.is_ok(), "{:?}", journal.err());
  let snapshots = LocalSnapshotStore::open(dir.snapshots(), file_dispatcher());
  assert!(snapshots.is_ok(), "{:?}", snapshots.err());
}

#[test]
fn a_root_is_free_when_a_watcher_knows_that_its_plugin_has_stopped() {
  let dir = TempDir::new();
  let mut host = Host::start(&dir, pools(), JournalSettings::new());
  let journal = host.journal().expect("the journal");
  host.stop(&journal);
  let reopened = open_journal(&dir.journal());
  assert!(reopened.is_ok(), "{:?}", reopened.err());
  let snapshots = host.persistence().snapshot_store_for(SNAPSHOTS).expect("the snapshot store");
  host.stop(&snapshots);
  let reopened = LocalSnapshotStore::open(dir.snapshots(), file_dispatcher());
  assert!(reopened.is_ok(), "{:?}", reopened.err());
}

#[test]
fn a_root_is_free_when_the_journal_has_refused_its_settings() {
  let dir = TempDir::new();
  let host = Host::start(&dir, pools(), refused_settings());
  host.journal_ends_at_start();
  let reopened = open_journal(&dir.journal());
  assert!(reopened.is_ok(), "{:?}", reopened.err());
}

/// The admission of a replay ends before the call that started it goes on, so the end of the system does not
/// wait for the rest of that call.
#[test]
fn the_root_is_free_when_the_system_has_terminated_after_a_replay() {
  let dir = TempDir::new();
  let calls = Arc::new(Calls::default());
  let mut host = Host::start(
    &dir,
    Arc::new(CallHoldingFactory { pools: pools(), calls: Arc::clone(&calls) }),
    JournalSettings::new(),
  );
  let journal = host.journal().expect("the journal");
  host.write(&journal, 1);
  calls.hold();
  host.replay(&journal);
  let ended = host.system.when_terminated();
  assert!(host.system.terminate().try_await_result(dilated(Duration::from_millis(100))).is_err(), "a replay runs");
  let deadline = Instant::now() + dilated(LIMIT);
  while ended.try_await_result(dilated(Duration::from_millis(50))).is_err() {
    calls.run_next();
    assert!(Instant::now() < deadline, "the system terminates");
  }
  let reopened = open_journal(&dir.journal());
  assert!(reopened.is_ok(), "{:?}", reopened.err());
}

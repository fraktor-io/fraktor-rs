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

//! Durable state change queries of both lookup routes over a store that keeps one change per state.

use std::{
  collections::BTreeMap,
  future::{ready, Ready},
  num::NonZeroUsize,
  path::Path,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_persistence_port::{
  read_journal::{
    QueryPage, ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort,
  },
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_query::{
  DurableStateChange, DurableStateStoreQuery, Offset, PersistenceId, PersistenceQuery, PortReadJournal,
  ReadJournalSettings,
};
use fraktor_stream_kernel::kernel::{
  boundary::{Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSink};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};

type Page<T, M = ReadJournalOffset> = Result<QueryPage<T, M>, ReadJournalError>;

fn sequence(offset: &ReadJournalOffset) -> u64 {
  match offset {
    | ReadJournalOffset::NoOffset => 0,
    | ReadJournalOffset::Sequence(n) => *n,
    | other => panic!("unexpected offset {other:?}"),
  }
}

/// How a broken store departs from the port contract.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
  None,
  /// Returns the change at the offset it was asked to start after.
  InclusiveOffset,
  /// Returns changes that carry another tag.
  AnyTag,
  /// Leaves out deletions.
  NoTombstones,
  /// Returns changes beyond the upper offset of a finite query.
  IgnoresUpperOffset,
}

struct Store {
  changes: Mutex<BTreeMap<&'static str, ReadJournalChange>>,
  last: AtomicUsize,
  reads: AtomicUsize,
  fault: Fault,
}

impl Store {
  fn new(fault: Fault) -> Self {
    Self { changes: Mutex::default(), last: AtomicUsize::new(0), reads: AtomicUsize::new(0), fault }
  }

  fn write(&self, id: &'static str, payload: Option<Vec<u8>>) {
    let offset = self.last.fetch_add(1, Ordering::SeqCst) as u64 + 1;
    let mut changes = self.changes.lock().unwrap();
    let revision = changes.get(id).map_or(1, |change| change.revision + 1);
    changes.insert(
      id,
      ReadJournalChange {
        offset: ReadJournalOffset::Sequence(offset),
        persistence_id: id.into(),
        revision,
        payload,
        serializer_id: 1,
        manifest: "state".into(),
        tag: if id == "other" { "blue" } else { "red" }.into(),
        timestamp_millis: 100 + offset,
      },
    );
  }

  fn upsert(&self, id: &'static str) {
    self.write(id, Some(id.as_bytes().to_vec()));
  }

  /// Waits for a read that needs no demand.
  fn await_reads(&self, count: usize) {
    let deadline = Instant::now() + timeout();
    while self.reads.load(Ordering::SeqCst) < count {
      assert!(Instant::now() < deadline, "no read ahead");
      sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
  }
}

impl ReadJournalPort for Store {
  type ChangesFuture<'a> = Ready<Page<ReadJournalChange>>;
  type EventsByIdFuture<'a> = Ready<Page<ReadJournalEnvelope, u64>>;
  type EventsByTagFuture<'a> = Ready<Page<ReadJournalEnvelope>>;
  type IdsFuture<'a> = Ready<Page<String>>;

  fn events_by_persistence_id(&self, _: &str, _: u64, _: u64, _: usize) -> Self::EventsByIdFuture<'_> {
    ready(Err(ReadJournalError::UnsupportedQuery("events".into())))
  }

  fn events_by_tag(
    &self,
    _: &str,
    _: &ReadJournalOffset,
    _: Option<&ReadJournalOffset>,
    _: usize,
  ) -> Self::EventsByTagFuture<'_> {
    ready(Err(ReadJournalError::UnsupportedQuery("events".into())))
  }

  fn persistence_ids(&self, _: Option<&str>, _: Option<&ReadJournalOffset>, _: usize) -> Self::IdsFuture<'_> {
    ready(Err(ReadJournalError::UnsupportedQuery("names".into())))
  }

  fn durable_state_changes(
    &self,
    tag: &str,
    offset: &ReadJournalOffset,
    to: Option<&ReadJournalOffset>,
    limit: usize,
  ) -> Self::ChangesFuture<'_> {
    let from = sequence(offset) + u64::from(self.fault != Fault::InclusiveOffset || sequence(offset) == 0);
    let to = to.filter(|_| self.fault != Fault::IgnoresUpperOffset).map_or(u64::MAX, sequence);
    let mut rows: Vec<_> = self.changes.lock().unwrap().values().cloned().collect();
    rows.retain(|row| self.fault == Fault::AnyTag || row.tag == tag);
    rows.retain(|row| self.fault != Fault::NoTombstones || row.payload.is_some());
    rows.sort_by_key(|row| sequence(&row.offset));
    let highest = rows.last().map_or(ReadJournalOffset::NoOffset, |row| row.offset.clone());
    rows.retain(|row| (from..=to).contains(&sequence(&row.offset)));
    rows.truncate(limit);
    self.reads.fetch_add(1, Ordering::SeqCst);
    ready(Ok(QueryPage { rows, highest }))
  }
}

impl PersistencePluginRegistry for Store {
  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    (id.as_str() == "states").then_some(self)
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

fn host() -> (ActorSystem, StreamMaterializer) {
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().unwrap();
  let internal = boundary.internal_dispatcher_executor_factory().unwrap();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system = ActorSystem::with_setup("StateQuery", boundary, setup);
  let mat = StreamMaterializer::defaults().with_supervisor(&StreamSupervisor::start(&system).unwrap());
  (system, mat)
}

fn settings(page_size: usize) -> ReadJournalSettings {
  ReadJournalSettings { page_size: NonZeroUsize::new(page_size).unwrap(), refresh_interval: Duration::from_millis(5) }
}

fn timeout() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

/// Several refresh intervals.
fn silence() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(40))
}

/// `PersistenceTestKitDurableStateStoreSpec.scala:58-100`, and the elements of `DurableStateChange.scala:26-83`.
#[test]
fn a_live_query_yields_updates_and_deletions_with_their_metadata() {
  let (_system, mat) = host();
  let store = Arc::new(Store::new(Fault::None));
  store.upsert("a");
  let journal = PortReadJournal::new(store.clone(), settings(2));
  let probe = journal.changes("red", Offset::NoOffset).run_with(&TestSink::probe(), &mat).unwrap();
  let id = PersistenceId::new("a").unwrap();
  let updated = |revision| DurableStateChange::Updated {
    persistence_id: id.clone(),
    revision,
    value: b"a".to_vec(),
    offset: Offset::Sequence(revision),
    timestamp_millis: 100 + revision,
  };
  probe.request(1).expect_next(updated(1));
  store.upsert("a");
  probe.request(1).expect_next(updated(2));
  store.write("a", None);
  let deleted = DurableStateChange::Deleted {
    persistence_id: id.clone(),
    revision: 3,
    offset: Offset::Sequence(3),
    timestamp_millis: 103,
  };
  assert_eq!((deleted.persistence_id(), deleted.offset()), (&id, &Offset::Sequence(3)));
  assert_eq!((updated(2).persistence_id(), updated(2).offset()), (&id, &Offset::Sequence(2)));
  probe.request(1).expect_next(deleted);
  probe.cancel();
}

#[test]
fn a_state_without_a_name_fails_the_stream() {
  let row = ReadJournalChange {
    offset: ReadJournalOffset::Sequence(1),
    persistence_id: " ".into(),
    revision: 1,
    payload: None,
    serializer_id: 0,
    manifest: String::new(),
    tag: "red".into(),
    timestamp_millis: 0,
  };
  assert_eq!(DurableStateChange::try_from(row), Err(ReadJournalError::InvalidOffset("empty persistence id".into())));
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Phase {
  tag: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  id: String,
  revision: u64,
  offset: u64,
  deleted: bool,
}

type Record = Arc<Mutex<String>>;

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Observed {
  phase: Phase,
  seen: Vec<Seen>,
  #[serde(skip)]
  record: Option<Record>,
}

fn list(seen: &[Seen]) -> String {
  let rows = seen.iter().map(|s| format!("{}{}@{}{}", s.id, s.revision, s.offset, if s.deleted { "x" } else { "" }));
  rows.collect::<Vec<_>>().join(",")
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (actual, expected) = if self.record.is_some() { (self, other) } else { (other, self) };
    let difference = if expected.seen != actual.seen {
      format!("seen {} not {}", list(&actual.seen), list(&expected.seen))
    } else if expected.phase != actual.phase {
      format!("phase {} not {}", actual.phase.tag, expected.phase.tag)
    } else {
      return true;
    };
    if let Some(record) = &actual.record {
      record.lock().unwrap().push_str(&format!(" {difference}"));
    }
    false
  }
}

/// How a broken subscriber departs from the query contract.
#[derive(Clone, Copy, PartialEq)]
enum Misuse {
  None,
  /// Follows the store instead of reading what it holds.
  LiveForCurrent,
  /// Reads what the store holds instead of following it.
  CurrentForLive,
  /// Forgets the last offset when it starts again.
  StartsOver,
}

/// Collects the signals of one stream without a deadline of its own.
struct Inbox {
  signals: Sender<SubscriberEvent<DurableStateChange>>,
}

impl Inbox {
  fn put(&self, signal: SubscriberEvent<DurableStateChange>) -> Result<(), StreamError> {
    self.signals.send(signal).map_err(|_| StreamError::from_message("the subscriber is gone"))
  }
}

impl Subscriber<DurableStateChange> for Inbox {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.put(SubscriberEvent::OnSubscribe(subscription))
  }

  fn on_next(&self, change: DurableStateChange) -> Result<(), StreamError> {
    self.put(SubscriberEvent::OnNext(change))
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.put(SubscriberEvent::OnError(error))
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.put(SubscriberEvent::OnComplete)
  }
}

struct Stream {
  subscription: Arc<dyn Subscription>,
  signals: Receiver<SubscriberEvent<DurableStateChange>>,
  live: bool,
  received: usize,
}

struct World {
  _system: ActorSystem,
  mat: StreamMaterializer,
  store: Arc<Store>,
  registered: bool,
  fault: Fault,
  misuse: Misuse,
  stream: Option<Stream>,
  state: Observed,
}

impl World {
  fn source(&self, live: bool, offset: Offset) -> Source<DurableStateChange> {
    fn query(journal: &impl DurableStateStoreQuery, live: bool, offset: Offset) -> Source<DurableStateChange> {
      if live {
        journal.changes("red", offset)
      } else {
        journal.current_changes("red", offset)
      }
    }
    if self.registered {
      let extension = PersistenceQuery::new(self.store.clone(), settings(1));
      let id = PersistencePluginId::new("states").unwrap();
      query(&extension.read_journal_for(&id).unwrap(), live, offset)
    } else {
      query(&PortReadJournal::new(self.store.clone(), settings(1)), live, offset)
    }
  }

  fn start(&mut self, live: bool) {
    let offset = match self.state.seen.last() {
      | Some(seen) if self.misuse != Misuse::StartsOver => Offset::Sequence(seen.offset),
      | _ => Offset::NoOffset,
    };
    let follows = match self.misuse {
      | Misuse::LiveForCurrent => true,
      | Misuse::CurrentForLive => false,
      | _ => live,
    };
    self.store.reads.store(0, Ordering::SeqCst);
    let (tx, signals) = channel();
    let sink = Sink::from_subscriber(Arc::new(Inbox { signals: tx }));
    let NotUsed = self.source(follows, offset).run_with(&sink, &self.mat).unwrap();
    let SubscriberEvent::OnSubscribe(subscription) = signals.recv_timeout(timeout()).unwrap() else {
      panic!("a stream starts with its subscription");
    };
    self.stream = Some(Stream { subscription, signals, live, received: 0 });
    self.phase("Following");
  }

  fn phase(&mut self, phase: &str) {
    self.state.phase.tag = phase.into();
  }

  /// Requests one change, and waits for a signal if one is due.
  fn request(&mut self, due: bool) {
    self.stream.as_ref().unwrap().subscription.request(1).unwrap();
    self.phase("Waiting");
    self.receive(due);
  }

  /// Takes every signal until the stream has been silent for several refresh intervals.
  fn receive(&mut self, due: bool) {
    let mut wait = if due { TestTimeFactor::from_env().dilated(Duration::from_secs(1)) } else { silence() };
    while let Ok(signal) = self.stream.as_ref().unwrap().signals.recv_timeout(wait) {
      let stream = self.stream.as_mut().unwrap();
      let phase = match signal {
        | SubscriberEvent::OnNext(change) => {
          stream.received += 1;
          self.state.seen.push(seen(&change));
          if stream.live { "Following" } else { "Draining" }.into()
        },
        | SubscriberEvent::OnComplete => "Completed".into(),
        | SubscriberEvent::OnError(error) => format!("Failed({error})"),
        | SubscriberEvent::OnSubscribe(_) => panic!("subscribed twice"),
      };
      self.phase(&phase);
      wait = silence();
    }
  }

  /// Writes, and takes the change if the subscriber waits for one.
  fn write(&mut self, id: &'static str, payload: Option<Vec<u8>>) {
    self.store.write(id, payload);
    if self.state.phase.tag == "Waiting" {
      self.receive(id != "other");
    }
  }

  /// A finite query with a page of one row holds the row after the last delivered one.
  fn replace(&mut self, id: &'static str) {
    self.store.await_reads(self.stream.as_ref().unwrap().received + 1);
    self.store.upsert(id);
  }

  fn apply(&mut self, action: &str) {
    let state = |id: &str| Some(id.as_bytes().to_vec());
    match action {
      | "Init" => {
        self.stream = None;
        self.store = Arc::new(Store::new(self.fault));
        self.state.seen.clear();
        self.phase("Idle");
      },
      | "UpsertA" => self.write("a", state("a")),
      | "UpsertB" => self.write("b", state("b")),
      | "UpsertC" => self.write("c", state("c")),
      | "UpsertOther" => self.write("other", state("other")),
      | "DeleteA" => self.write("a", None),
      | "ReplaceRead" => self.replace("b"),
      | "ReplaceUnread" => self.replace("c"),
      | "Live" => self.start(true),
      | "Current" => {
        self.start(false);
        self.request(true);
      },
      | "Receive" => self.request(true),
      | "Wait" => self.request(false),
      | "Cancel" => {
        self.stream.as_ref().unwrap().subscription.cancel().unwrap();
        self.phase("Cancelled");
      },
      | other => panic!("unexpected action {other}"),
    }
  }
}

fn seen(change: &DurableStateChange) -> Seen {
  let Offset::Sequence(offset) = *change.offset() else { panic!("unexpected offset {:?}", change.offset()) };
  let (revision, deleted) = match change {
    | DurableStateChange::Updated { revision, value, persistence_id, .. } => {
      assert_eq!(value, persistence_id.as_str().as_bytes());
      (*revision, false)
    },
    | DurableStateChange::Deleted { revision, .. } => (*revision, true),
  };
  Seen { id: change.persistence_id().as_str().into(), revision, offset, deleted }
}

impl ReplayDriver for World {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["state", "actionName"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    self.apply(action);
    *self.state.record.as_ref().unwrap().lock().unwrap() = action.into();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(self.state.clone())
  }
}

impl Driver for World {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<World> for Observed {
  fn from_driver(driver: &World) -> QuintResult<Self> {
    driver.observe_state()
  }
}

const SPEC: &str = "specs/interface/durable_state_store_query_contract.qnt";

/// Returns the result with the last action and, after a divergence, the difference.
fn replay(test: &str, registered: bool, fault: Fault, misuse: Misuse) -> (QuintResult, String) {
  let (system, mat) = host();
  let record = Record::default();
  let state = Observed { phase: Phase { tag: "Idle".into() }, seen: vec![], record: Some(record.clone()) };
  let store = Arc::new(Store::new(fault));
  let world = World { _system: system, mat, store, registered, fault, misuse, stream: None, state };
  let result = match ReplayMode::from_env().unwrap() {
    | ReplayMode::Cache => {
      let entry = format!("durable_state_store_query_contract/{test}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, world)
    },
    | ReplayMode::Live => run_test(
      world,
      TestRunner {
        test_name: test.into(),
        gen_config: TestConfig {
          spec: SPEC.into(),
          main: None,
          test: test.into(),
          max_samples: Some(1),
          seed: "0x952".into(),
        },
      },
    ),
  };
  let last = record.lock().unwrap().clone();
  (result, last)
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn durable_state_changes_match_quint() {
  for registered in [false, true] {
    for test in ["changesTest", "currentChangesTest"] {
      let (result, last) = replay(test, registered, Fault::None, Misuse::None);
      result.unwrap();
      assert_eq!(last, "Cancel", "{test}");
    }
  }
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn durable_state_changes_reject_mutants() {
  let failed = "Failed(invalid read journal offset: read journal returned a non-advancing or out-of-range row)";
  let (live, finite) = ("changesTest", "currentChangesTest");
  for (test, fault, misuse, divergence) in [
    (live, Fault::InclusiveOffset, Misuse::None, "Receive seen a1@2,b1@4 not a1@2,b1@4,a3@5".into()),
    (live, Fault::AnyTag, Misuse::None, "UpsertOther seen other1@1 not ".into()),
    (live, Fault::NoTombstones, Misuse::None, "Receive seen a1@2,b1@4,a3@5 not a1@2,b1@4,a3@5,a4@6x".into()),
    (live, Fault::None, Misuse::CurrentForLive, "Wait phase Completed not Waiting".into()),
    (
      live,
      Fault::None,
      Misuse::StartsOver,
      "Receive seen a1@2,b1@4,a3@5,a4@6x,b1@4 not a1@2,b1@4,a3@5,a4@6x,c1@7".into(),
    ),
    (finite, Fault::IgnoresUpperOffset, Misuse::None, format!("Receive phase {failed} not Completed")),
    (finite, Fault::None, Misuse::LiveForCurrent, "Current phase Waiting not Completed".into()),
  ] {
    let (result, last) = replay(test, true, fault, misuse);
    assert_eq!(last, divergence, "{result:?}");
    let error = format!("{:#}", result.expect_err(&divergence)).to_lowercase();
    assert!(error.contains("state invariant failed"), "{divergence}: {error}");
  }
}

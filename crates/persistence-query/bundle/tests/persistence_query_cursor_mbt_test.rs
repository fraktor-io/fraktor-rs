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

//! Materialized read-journal queries under controlled storage completions.

use std::{
  collections::BTreeMap,
  fmt::Debug,
  future::{ready, Future, Ready},
  num::NonZeroUsize,
  path::Path,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, extension::ExtensionId, setup::ActorSystemSetup};
use fraktor_actor_kernel::kernel::{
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
  CurrentEventsByPersistenceIdQuery, CurrentEventsByTagQuery, CurrentPersistenceIdsQuery, EventEnvelope,
  EventsByPersistenceIdQuery, EventsByTagQuery, Offset, PersistenceId, PersistenceIdsQuery, PersistenceQuery,
  PortReadJournal, ReadJournalSettings,
};
use fraktor_stream_kernel::kernel::{dsl::Source, materializer::StreamMaterializer, stage_actor::StreamSupervisor};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};

#[test]
fn offsets_and_envelope_identity() {
  assert!(PersistenceId::new("").is_none());
  assert!(PersistenceId::new(" \t").is_none());
  assert_eq!(PersistenceId::new(" a ").unwrap().as_str(), " a ");
  assert!(Offset::try_from(ReadJournalOffset::TimeBasedUuid("12345678-0000-4000-8000-000000000000".into())).is_err());
  assert!(Offset::Sequence(1) < Offset::Sequence(2));
  let uuid = "ffffffff-ffff-1000-8000-000000000000";
  let raw = ReadJournalOffset::TimeBasedUuid(uuid.into());
  let position = Offset::try_from(raw.clone()).unwrap();
  assert_eq!(position, Offset::TimeBasedUuid(uuid.to_uppercase().into()));
  assert!(position < Offset::TimeBasedUuid("00000000-0000-1001-8000-000000000000".into()));
  assert_eq!(ReadJournalOffset::from(position), raw);
  // OffsetSpec.scala:27-36.
  let time = |uuid: &str| Offset::try_from(ReadJournalOffset::TimeBasedUuid(uuid.into())).unwrap();
  let sorted = [
    time("49225740-2019-11ea-a752-ffae2393b6e4"),
    time("91be23d0-2019-11ea-a752-ffae2393b6e4"),
    time("91f95810-2019-11ea-a752-ffae2393b6e4"),
  ];
  assert!(sorted.is_sorted_by(|a, b| a < b));
  assert!(sorted[2] > sorted[0]);
  // UUIDComparator.scala:36-38. Equal timestamps compare the lower half without a sign.
  assert!(time("49225740-2019-11ea-7fff-ffffffffffff") < time("49225740-2019-11ea-8000-000000000000"));
  for malformed in [
    "",
    "49225740-2019-11ea-a752-ffae2393b6e",
    "49225740-2019-11ea-a752-ffae2393b6e44",
    "49225740-2019-11ea-a752-ffae2393b6eg",
    "4922574-02019-11ea-a752-ffae2393b6e4",
    "49225740-2019-01ea-a752-ffae2393b6e4",
  ] {
    let raw = ReadJournalOffset::TimeBasedUuid(malformed.into());
    assert!(Offset::try_from(raw).is_err(), "{malformed}");
  }
  let mut row = event(1);
  let original = EventEnvelope::try_from(row.clone()).unwrap();
  row.timestamp_millis += 1;
  row.tags.clear();
  assert_eq!(original, EventEnvelope::try_from(row).unwrap());
}

fn event(n: u64) -> ReadJournalEnvelope {
  ReadJournalEnvelope {
    offset: ReadJournalOffset::Sequence(n),
    persistence_id: "a".into(),
    sequence_nr: n,
    payload: vec![7],
    serializer_id: 1,
    manifest: "raw".into(),
    timestamp_millis: 42,
    tags: vec!["red".into()],
  }
}

type Page<T, M = ReadJournalOffset> = Result<QueryPage<T, M>, ReadJournalError>;

fn page<T>(rows: Vec<T>, highest: u64) -> QueryPage<T, ReadJournalOffset> {
  let highest = if highest == 0 { ReadJournalOffset::NoOffset } else { ReadJournalOffset::Sequence(highest) };
  QueryPage { rows, highest }
}

fn position(offset: Option<&ReadJournalOffset>) -> u64 {
  match offset {
    | None => u64::MAX,
    | Some(ReadJournalOffset::NoOffset) => 0,
    | Some(ReadJournalOffset::Sequence(n)) => *n,
    | _ => panic!("unexpected token"),
  }
}

#[derive(Default)]
struct Port {
  calls: AtomicUsize,
  gate: Mutex<Option<Sender<Option<Waker>>>>,
  released: AtomicBool,
  /// Each name with the position at which it was created.
  ids: Mutex<BTreeMap<&'static str, u64>>,
  appended: AtomicU64,
}

impl Port {
  fn create(&self, name: &'static str) {
    let mut ids = self.ids.lock().unwrap();
    let position = ids.len() as u64 + 1;
    ids.insert(name, position);
  }

  fn create_all(&self, names: &[&'static str]) {
    for name in names {
      self.create(name);
    }
  }

  /// Number of stored events of an entity or a tag.
  fn stored(&self, name: &str) -> u64 {
    match name {
      | "Live" | "Finite" => 0,
      | "one" | "Exact" => 1,
      | "two" | "Snapshot" => 2 + self.appended.load(Ordering::SeqCst),
      | "three" => 3 + self.appended.load(Ordering::SeqCst),
      | _ => 3,
    }
  }
}

struct Pending<'a>(&'a Port);

impl Future for Pending<'_> {
  type Output = Page<ReadJournalEnvelope>;
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.0.released.load(Ordering::Acquire) {
      return Poll::Ready(Ok(page(vec![event(1), event(2)], 2)));
    }
    self.0.gate.lock().unwrap().as_ref().unwrap().send(Some(cx.waker().clone())).unwrap();
    Poll::Pending
  }
}

impl Drop for Pending<'_> {
  fn drop(&mut self) {
    if let Some(tx) = self.0.gate.lock().unwrap().take() {
      drop(tx.send(None));
    }
  }
}

impl ReadJournalPort for Port {
  type EventsByIdFuture<'a> = Ready<Page<ReadJournalEnvelope, u64>>;
  type EventsByTagFuture<'a> = Pin<Box<dyn Future<Output = Page<ReadJournalEnvelope>> + Send + 'a>>;
  type IdsFuture<'a> = Ready<Page<String>>;
  type ChangesFuture<'a> = Ready<Page<ReadJournalChange>>;

  fn events_by_persistence_id(&self, id: &str, from: u64, to: u64, limit: usize) -> Self::EventsByIdFuture<'_> {
    assert_eq!(limit, 2);
    let row = |n| ReadJournalEnvelope { persistence_id: id.into(), ..event(n) };
    let highest = self.stored(id);
    ready(Ok(QueryPage { rows: (from.max(1)..=to.min(highest)).take(limit).map(row).collect(), highest }))
  }

  fn events_by_tag<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::EventsByTagFuture<'a> {
    assert_eq!(limit, 2);
    let call = self.calls.fetch_add(1, Ordering::SeqCst);
    let next = position(Some(offset)) + 1;
    let highest = self.stored(tag);
    match tag {
      | "Pending" => Box::pin(Pending(self)),
      | "Live" if call > 0 => Box::pin(Pending(self)),
      | "Error" => Box::pin(ready(Err(ReadJournalError::Unavailable("offline".into())))),
      | "Broken" if next > 1 => Box::pin(ready(Err(ReadJournalError::Unavailable("offline".into())))),
      | "Broken" => Box::pin(ready(Ok(page(vec![event(1)], 2)))),
      | "duplicate" => Box::pin(ready(Ok(page(vec![event(1), event(1)], 3)))),
      | "oversize" => Box::pin(ready(Ok(page(vec![event(1), event(2), event(3)], 3)))),
      | "beyond" => Box::pin(ready(Ok(page(vec![event(1)], 0)))),
      | _ => Box::pin(ready(Ok(page((next..=highest.min(position(to))).take(limit).map(event).collect(), highest)))),
    }
  }

  fn persistence_ids(&self, cursor: Option<&str>, to: Option<&ReadJournalOffset>, limit: usize) -> Self::IdsFuture<'_> {
    let ids = self.ids.lock().unwrap();
    let limit = if ids.contains_key("oversize") { usize::MAX } else { limit };
    let last = position(to);
    let names = ids.iter().filter(|(id, created)| Some(**id) > cursor && **created <= last);
    ready(Ok(page(names.take(limit).map(|(id, _)| String::from(*id)).collect(), ids.len() as u64)))
  }

  fn durable_state_changes(
    &self,
    _: &str,
    _: &ReadJournalOffset,
    _: Option<&ReadJournalOffset>,
    _: usize,
  ) -> Self::ChangesFuture<'_> {
    ready(Err(ReadJournalError::UnsupportedQuery("changes".into())))
  }
}

impl PersistencePluginRegistry for Port {
  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    (id.as_str() == "journal").then_some(self)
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
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(
      INTERNAL_DISPATCHER_ID,
      boundary.internal_dispatcher_executor_factory().unwrap(),
      Throughput::new(5),
    );
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system = ActorSystem::with_setup("Query", boundary, setup);
  let mat = StreamMaterializer::defaults().with_supervisor(&StreamSupervisor::start(&system).unwrap());
  (system, mat)
}

fn settings() -> ReadJournalSettings {
  ReadJournalSettings { page_size: NonZeroUsize::new(2).unwrap(), refresh_interval: Duration::from_millis(8) }
}

fn timeout() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

/// Stays silent for several refresh intervals. The probe itself only looks at what has arrived.
/// Waits until the cancelled stream has ended by itself. `StreamTestKit::assert_all_stages_stopped` would stop it.
fn await_end(mat: &StreamMaterializer) {
  let begun = Instant::now();
  while mat.retained_count() != 0 {
    assert!(begun.elapsed() < timeout(), "the cancelled stream still runs");
    sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
}

fn quiet<T: Send + 'static>(probe: &TestSubscriber<T>) {
  sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(40)));
  probe.expect_no_message();
}

#[test]
fn paging_and_bounds() {
  let (mut system, mat) = host();
  let port = Arc::new(Port::default());
  port.create_all(&["a", "b", "c"]);
  let extension = PersistenceQuery::new(port, settings()).get(&mut system).unwrap();
  assert!(extension.read_journal_for(&PersistencePluginId::new("missing").unwrap()).is_none());
  let j = extension.read_journal_for(&PersistencePluginId::new("journal").unwrap()).unwrap();
  let ids = j.current_persistence_ids().run_with(&TestSink::probe(), &mat).unwrap().to_strict(timeout());
  assert_eq!(ids.iter().map(PersistenceId::as_str).collect::<Vec<_>>(), ["a", "b", "c"]);
  let live = j.persistence_ids().run_with(&TestSink::probe(), &mat).unwrap();
  live.request(1).expect_next(ids[0].clone()).cancel();
  let empty = j.events_by_persistence_id(PersistenceId::new("a").unwrap(), 0, 0);
  empty.run_with(&TestSink::probe(), &mat).unwrap().request(1).expect_complete();
  let source = j.current_events_by_persistence_id(PersistenceId::new("a").unwrap(), 0, 4);
  for _ in 0..2 {
    let events = source.run_with(&TestSink::probe(), &mat).unwrap().to_strict(timeout());
    assert_eq!(events.iter().map(|e| e.sequence_nr).collect::<Vec<_>>(), [1, 2, 3]);
  }
  let rows = j
    .current_events_by_tag("red".into(), Offset::Sequence(1))
    .run_with(&TestSink::probe(), &mat)
    .unwrap()
    .to_strict(timeout());
  assert_eq!(rows.iter().map(|e| e.sequence_nr).collect::<Vec<_>>(), [2, 3]);
  for tag in ["oversize", "duplicate", "beyond"] {
    let probe = j.events_by_tag(tag.into(), Offset::NoOffset).run_with(&TestSink::probe(), &mat).unwrap();
    let error = probe.request(1).expect_error();
    assert!(error.to_string().contains(if tag == "oversize" { "page size" } else { "non-advancing" }));
  }
}

#[test]
fn live_ids_find_names_below_the_last_one() {
  let (_system, mat) = host();
  let port = Arc::new(Port::default());
  port.create_all(&["b", "c", "d", "z"]);
  let source = PortReadJournal::new(port.clone(), settings()).persistence_ids();
  let id = |name: &str| PersistenceId::new(name).unwrap();
  let probe = source.run_with(&TestSink::probe(), &mat).unwrap();
  probe.request(20);
  for name in ["b", "c", "d", "z"] {
    probe.expect_next(id(name));
  }
  for name in ["a", "m", "zz", "aa"] {
    port.create(name);
    probe.expect_next(id(name));
  }
  quiet(&probe);
  // Each materialization has its own history.
  let second = source.run_with(&TestSink::probe(), &mat).unwrap();
  second.request(20);
  for name in ["a", "aa", "b", "c", "d", "m", "z", "zz"] {
    second.expect_next(id(name));
  }
  quiet(&second);
  second.cancel();
  port.create("oversize");
  assert!(probe.expect_error().to_string().contains("page size"));
}

/// One element is stored and one is requested. Only the finite query ends.
fn ends_without_more_demand<T: Send + 'static>(query: impl Fn(&PortReadJournal<Port>) -> [Source<T>; 2]) {
  let (_system, mat) = host();
  let port = Arc::new(Port::default());
  port.create("one");
  let [finite, live] =
    query(&PortReadJournal::new(port, settings())).map(|s| s.run_with(&TestSink::probe(), &mat).unwrap());
  for probe in [&finite, &live] {
    probe.request(1).expect_next_pf(|_| Some(()));
  }
  finite.expect_complete();
  quiet(&live);
  live.cancel();
}

#[test]
fn finite_sequence_query_ends_after_the_last_row() {
  let id = || PersistenceId::new("one").unwrap();
  ends_without_more_demand(|j| {
    [j.current_events_by_persistence_id(id(), 1, 100), j.events_by_persistence_id(id(), 1, 100)]
  });
}

#[test]
fn finite_tag_query_ends_after_the_last_row() {
  ends_without_more_demand(|j| {
    [j.current_events_by_tag("Exact".into(), Offset::NoOffset), j.events_by_tag("Exact".into(), Offset::NoOffset)]
  });
}

#[test]
fn finite_identifier_query_ends_after_the_last_row() {
  ends_without_more_demand(|j| [j.current_persistence_ids(), j.persistence_ids()]);
}

/// Reading ahead holds one page at most, and its failure does not swallow the delivered row.
#[test]
fn finite_read_ahead_is_bounded() {
  let (_system, mat) = host();
  let port = Arc::new(Port::default());
  let j = PortReadJournal::new(port.clone(), settings());
  let probe = j.current_events_by_tag("red".into(), Offset::NoOffset).run_with(&TestSink::probe(), &mat).unwrap();
  for (row, reads) in [(1, 1), (2, 2)] {
    assert_eq!(probe.request(1).expect_next_pf(|e| Some(e.sequence_nr)), row);
    quiet(&probe);
    assert_eq!(port.calls.load(Ordering::SeqCst), reads);
  }
  assert_eq!(probe.request(1).expect_next_pf(|e| Some(e.sequence_nr)), 3);
  probe.expect_complete();
  let broken = j.current_events_by_tag("Broken".into(), Offset::NoOffset).run_with(&TestSink::probe(), &mat).unwrap();
  assert_eq!(broken.request(1).expect_next_pf(|e| Some(e.sequence_nr)), 1);
  assert!(broken.expect_error().to_string().contains("offline"));
}

/// The query starts with `rows` elements stored. One more is stored while the first page is buffered.
fn ignores_later_writes<T: Debug + Send + 'static>(
  rows: usize,
  query: impl Fn(&PortReadJournal<Port>) -> Source<T>,
  write: impl Fn(&Port),
) {
  let (_system, mat) = host();
  let port = Arc::new(Port::default());
  port.create_all(&["a", "b"]);
  if rows == 3 {
    port.create("c");
  }
  let source = query(&PortReadJournal::new(port.clone(), settings()));
  let probe = source.run_with(&TestSink::probe(), &mat).unwrap();
  probe.request(1).expect_next_pf(|_| Some(()));
  write(&port);
  probe.request(10);
  for _ in 1..rows {
    probe.expect_next_pf(|_| Some(()));
  }
  probe.expect_complete();
  // The mark belongs to one materialization, so the next one sees the later write.
  assert_eq!(source.run_with(&TestSink::probe(), &mat).unwrap().to_strict(timeout()).len(), rows + 1);
}

fn append(port: &Port) {
  port.appended.fetch_add(1, Ordering::SeqCst);
}

#[test]
fn finite_sequence_query_ignores_later_events() {
  for (rows, id) in [(2, "two"), (3, "three")] {
    let id = PersistenceId::new(id).unwrap();
    ignores_later_writes(rows, |j| j.current_events_by_persistence_id(id.clone(), 1, 100), append);
  }
}

#[test]
fn finite_tag_query_ignores_later_events() {
  for (rows, tag) in [(2, "two"), (3, "three")] {
    ignores_later_writes(rows, |j| j.current_events_by_tag(tag.into(), Offset::NoOffset), append);
  }
}

#[test]
fn finite_identifier_query_ignores_later_names() {
  for rows in [2, 3] {
    ignores_later_writes(rows, |j| j.current_persistence_ids(), |port| port.create("d"));
  }
}

fn query(
  j: &(impl EventsByTagQuery + CurrentEventsByTagQuery + EventsByPersistenceIdQuery),
  action: &str,
) -> Source<EventEnvelope> {
  match action {
    | "Upper" => j.events_by_persistence_id(PersistenceId::new("a").unwrap(), 1, 1),
    | "Finite" | "Exact" | "Snapshot" => j.current_events_by_tag(action.into(), Offset::NoOffset),
    | _ => j.events_by_tag(action.into(), Offset::NoOffset),
  }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Phase {
  tag: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Observed {
  phase: Phase,
  emitted: u64,
  cursor: u64,
  ids: Vec<String>,
  #[serde(skip)]
  record: Option<Record>,
}

type Record = Arc<Mutex<String>>;

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (actual, expected, record) = match (&self.record, &other.record) {
      | (Some(r), None) => (self, other, r),
      | (None, Some(r)) => (other, self, r),
      | _ => {
        return (&self.phase, self.cursor, self.emitted, &self.ids)
          == (&other.phase, other.cursor, other.emitted, &other.ids)
      },
    };
    let difference = if expected.cursor != actual.cursor {
      format!("cursor {} {}", expected.cursor, actual.cursor)
    } else if expected.emitted != actual.emitted {
      format!("emitted {} {}", expected.emitted, actual.emitted)
    } else if expected.ids != actual.ids {
      format!("ids {} {}", expected.ids.join(","), actual.ids.join(","))
    } else if expected.phase != actual.phase {
      format!("phase {} {}", expected.phase.tag, actual.phase.tag)
    } else {
      return true;
    };
    record.lock().unwrap().push_str(&format!(" {difference}"));
    false
  }
}

impl Observed {
  fn empty() -> Self {
    Self { phase: Phase { tag: "Idle".into() }, emitted: 0, cursor: 0, ids: vec![], record: None }
  }
}

struct World {
  _system: ActorSystem,
  mat: StreamMaterializer,
  port: Arc<Port>,
  registered: bool,
  probe: Option<Arc<TestSubscriber<EventEnvelope>>>,
  ids: Option<Arc<TestSubscriber<PersistenceId>>>,
  pending: Option<(Waker, Receiver<Option<Waker>>)>,
  state: Observed,
  mutant: &'static str,
  last: Arc<Mutex<String>>,
}

impl World {
  fn start(&mut self, action: &str) {
    let (tx, rx) = channel();
    self.port = Arc::new(Port::default());
    *self.port.gate.lock().unwrap() = Some(tx);
    let source = if self.registered {
      let ext = PersistenceQuery::new(self.port.clone(), settings());
      query(&ext.read_journal_for(&PersistencePluginId::new("journal").unwrap()).unwrap(), action)
    } else {
      query(&PortReadJournal::new(self.port.clone(), settings()), action)
    };
    let probe = source.run_with(&TestSink::probe(), &self.mat).unwrap();
    probe.expect_subscription();
    assert_eq!(self.port.calls.load(Ordering::SeqCst), 0, "no read before demand");
    probe.request(1);
    self.probe = Some(probe.clone());
    self.state.phase.tag = match action {
      | "Pending" | "Live" => {
        let wake = rx.recv_timeout(timeout()).expect("read polled").unwrap();
        self.pending = Some((wake, rx));
        quiet(&probe);
        if action == "Live" {
          assert_eq!(self.port.calls.load(Ordering::SeqCst), 2, "timer refreshed the empty result");
          "Polling"
        } else {
          "Reading"
        }
      },
      | "Finite" => {
        probe.expect_complete();
        "Completed"
      },
      | "Error" => {
        assert!(probe.expect_error().to_string().contains("offline"));
        "Failed"
      },
      | "Upper" => {
        self.state.cursor = probe.expect_next_pf(|e| Some(e.sequence_nr));
        self.state.emitted += 1;
        probe.expect_complete();
        "Completed"
      },
      | "Exact" => {
        self.state.cursor = probe.expect_next_pf(|e| Some(e.sequence_nr));
        self.state.emitted += 1;
        probe.expect_complete();

        "Completed"
      },
      | "First" | "Snapshot" => self.consume(),
      | _ => panic!("unexpected action {action}"),
    }
    .into();
  }

  fn follow_ids(&mut self) {
    self.port = Arc::new(Port::default());
    self.port.create("z");
    let source = if self.registered {
      let ext = PersistenceQuery::new(self.port.clone(), settings());
      ext.read_journal_for(&PersistencePluginId::new("journal").unwrap()).unwrap().persistence_ids()
    } else {
      PortReadJournal::new(self.port.clone(), settings()).persistence_ids()
    };
    let probe = source.run_with(&TestSink::probe(), &self.mat).unwrap();
    probe.request(10);
    self.ids = Some(probe);
    self.receive_id();
  }

  /// Demand stays open, so a name delivered twice breaks the silence that follows.
  fn receive_id(&mut self) {
    let probe = self.ids.as_ref().unwrap();
    self.state.ids.push(probe.expect_next_pf(|id| Some(id.as_str().to_owned())));
    quiet(probe);
    self.state.phase.tag = "Polling".into();
  }

  fn consume(&mut self) -> &'static str {
    let probe = self.probe.as_ref().unwrap();
    self.state.cursor = probe.expect_next_pf(|e| match e.offset {
      | Offset::Sequence(n) => Some(n),
      | _ => None,
    });
    self.state.emitted += 1;
    quiet(probe);
    assert_eq!(self.port.calls.load(Ordering::SeqCst), 1, "one bounded page");
    if self.state.emitted == 1 {
      "Buffered"
    } else {
      "Drained"
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "Init" => {
        self.state = Observed::empty();
        self.pending = None;
        self.probe = None;
        self.ids = None;
      },
      | "Write" => {
        self.port.appended.fetch_add(1, Ordering::SeqCst);
        quiet(self.probe.as_ref().unwrap());
      },
      | "Drain" => {
        let probe = self.probe.as_ref().unwrap();
        // The demand would admit the appended event.
        probe.request(5);
        self.state.cursor = probe.expect_next_pf(|e| Some(e.sequence_nr));
        self.state.emitted += 1;
        probe.expect_complete();
        self.state.phase.tag = "Completed".into();
      },
      | "Second" => {
        self.probe.as_ref().unwrap().request(1);
        self.state.phase.tag = self.consume().into();
      },
      | "FollowIds" => self.follow_ids(),
      | "CreateBelow" | "CreateBetween" => {
        self.port.create(if action == "CreateBelow" { "a" } else { "m" });
        self.receive_id();
      },
      | "Cancel" if self.ids.is_some() => {
        self.ids.as_ref().unwrap().cancel();
        await_end(&self.mat);
        self.state.phase.tag = "Cancelled".into();
      },
      | "Late" if self.ids.is_some() => quiet(self.ids.as_ref().unwrap()),
      | "Cancel" => {
        self.probe.as_ref().unwrap().cancel();
        await_end(&self.mat);
        if let Some((_, rx)) = &self.pending {
          assert!(rx.recv_timeout(timeout()).unwrap().is_none(), "future dropped");
        }
        self.state.phase.tag = "Cancelled".into();
      },
      | "Late" | "Resume" => {
        if let Some((wake, _)) = self.pending.take() {
          self.port.released.store(true, Ordering::Release);
          wake.wake();
        }
        if action == "Resume" {
          self.state.phase.tag = self.consume().into();
        } else {
          quiet(self.probe.as_ref().unwrap());
        }
      },
      | "End" => quiet(self.probe.as_ref().unwrap()),
      | _ => self.start(action),
    }
  }
}

impl ReplayDriver for World {
  type State = Observed;
  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["state", "actionName"] }
  }
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    self.apply(action);
    *self.last.lock().unwrap() = action.into();
    match self.mutant {
      | "mutantAdvanceBeyondDemand" if action == "First" => self.state.cursor = 2,
      | "mutantEmitLateAfterCancel" if action == "Late" && self.state.emitted == 0 => self.state.emitted += 1,
      | "mutantCompleteLiveOnEmpty" if action == "Live" => self.state.phase.tag = "Completed".into(),
      | "mutantPollFiniteOnEmpty" if action == "Finite" => self.state.phase.tag = "Polling".into(),
      | "mutantSkipIdsBelowLast" if action == "CreateBelow" => self.state.ids.retain(|id| id != "a"),
      | "mutantRepeatIdsOnRescan" if action == "CreateBelow" => self.state.ids.push("z".into()),
      | "mutantHoldFiniteUntilPull" if action == "Exact" => self.state.phase.tag = "Drained".into(),
      | "mutantFollowLaterAppend" if action == "Drain" => (self.state.cursor, self.state.emitted) = (3, 3),
      | ""
      | "mutantFollowLaterAppend"
      | "mutantHoldFiniteUntilPull"
      | "mutantSkipIdsBelowLast"
      | "mutantRepeatIdsOnRescan"
      | "mutantAdvanceBeyondDemand"
      | "mutantEmitLateAfterCancel"
      | "mutantCompleteLiveOnEmpty"
      | "mutantPollFiniteOnEmpty" => {},
      | other => panic!("unknown mutant {other}"),
    }
    Ok(())
  }
  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(Observed { record: Some(self.last.clone()), ..self.state.clone() })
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

const SPEC: &str = "specs/interface/persistence_query_cursor_contract.qnt";

fn replay(registered: bool, mutant: &'static str) -> (QuintResult, String) {
  let (system, mat) = host();
  let last = Arc::new(Mutex::new(String::new()));
  let world = World {
    _system: system,
    mat,
    port: Arc::default(),
    registered,
    probe: None,
    ids: None,
    pending: None,
    state: Observed::empty(),
    mutant,
    last: last.clone(),
  };
  let result = match ReplayMode::from_env().unwrap() {
    | ReplayMode::Cache => ItfRunner::replay_entry(
      Path::new(env!("CARGO_MANIFEST_DIR")),
      "persistence_query_cursor_contract/cursorTest",
      world,
    ),
    | ReplayMode::Live => run_test(
      world,
      TestRunner {
        test_name: "cursorTest".into(),
        gen_config: TestConfig {
          spec: SPEC.into(),
          main: None,
          test: "cursorTest".into(),
          max_samples: Some(1),
          seed: "0x951".into(),
        },
      },
    ),
  };
  let action = last.lock().unwrap().clone();
  (result, action)
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn cursor_matches_quint() {
  for registered in [false, true] {
    let (result, last) = replay(registered, "");
    result.unwrap();
    assert_eq!(last, "Late");
  }
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn cursor_rejects_mutants() {
  for (mutant, action, field, expected, actual) in [
    ("mutantAdvanceBeyondDemand", "First", "cursor", "1", "2"),
    ("mutantEmitLateAfterCancel", "Late", "emitted", "0", "1"),
    ("mutantCompleteLiveOnEmpty", "Live", "phase", "Polling", "Completed"),
    ("mutantPollFiniteOnEmpty", "Finite", "phase", "Completed", "Polling"),
    ("mutantHoldFiniteUntilPull", "Exact", "phase", "Completed", "Drained"),
    ("mutantFollowLaterAppend", "Drain", "cursor", "2", "3"),
    ("mutantSkipIdsBelowLast", "CreateBelow", "ids", "z,a", "z"),
    ("mutantRepeatIdsOnRescan", "CreateBelow", "ids", "z,a", "z,a,z"),
  ] {
    let (result, last) = replay(true, mutant);
    assert_eq!(last, format!("{action} {field} {expected} {actual}"), "{mutant}: {result:?}");
    assert!(format!("{:#}", result.expect_err(mutant)).to_lowercase().contains("state invariant failed"), "{last}");
  }
}

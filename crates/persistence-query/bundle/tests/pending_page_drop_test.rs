// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The end of a query whose page is still being read, when the drop of the read and that of the
//! plugin panic (#4157).
//!
//! The stream is the last owner of the plugin, and it drops both at once. A second panic while the
//! first one unwinds aborts the process. So every case runs in a child process of this binary.

use std::{
  env,
  future::Future,
  marker::PhantomData,
  num::NonZeroUsize,
  pin::Pin,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll},
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_persistence_port::read_journal::{
  QueryPage, ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort,
};
use fraktor_persistence_query::{
  CurrentPersistenceIdsQuery, DurableStateStoreQuery, EventsByPersistenceIdQuery, EventsByTagQuery, Offset,
  PersistenceId, PersistenceIdsQuery, PortReadJournal, ReadJournalSettings,
};
use fraktor_stream_kernel::kernel::{dsl::Source, materializer::StreamMaterializer, stage_actor::StreamSupervisor};
use fraktor_stream_testkit::testkit::TestSink;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const IN_CHILD: &str = "FRAKTOR_PENDING_PAGE_DROP_CHILD";

/// How often the stream has polled a read.
static POLLS: AtomicUsize = AtomicUsize::new(0);
static READS_DROPPED: AtomicUsize = AtomicUsize::new(0);
static PLUGINS_DROPPED: AtomicUsize = AtomicUsize::new(0);

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

type Page<T, M = ReadJournalOffset> = Result<QueryPage<T, M>, ReadJournalError>;

/// A read of a page that never ends. Its drop panics.
struct EndlessRead<T>(PhantomData<fn() -> T>);

impl<T> EndlessRead<T> {
  const fn new() -> Self {
    Self(PhantomData)
  }
}

impl<T> Future for EndlessRead<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<T> {
    POLLS.fetch_add(1, Ordering::SeqCst);
    Poll::Pending
  }
}

impl<T> Drop for EndlessRead<T> {
  fn drop(&mut self) {
    READS_DROPPED.fetch_add(1, Ordering::SeqCst);
    panic!("the drop of a read panics (expected)");
  }
}

/// A plugin whose drop panics.
struct Plugin;

impl Drop for Plugin {
  fn drop(&mut self) {
    PLUGINS_DROPPED.fetch_add(1, Ordering::SeqCst);
    panic!("the drop of the plugin panics (expected)");
  }
}

impl ReadJournalPort for Plugin {
  type ChangesFuture<'a> = EndlessRead<Page<ReadJournalChange>>;
  type EventsByIdFuture<'a> = EndlessRead<Page<ReadJournalEnvelope, u64>>;
  type EventsByTagFuture<'a> = EndlessRead<Page<ReadJournalEnvelope>>;
  type IdsFuture<'a> = EndlessRead<Page<String>>;

  fn events_by_persistence_id(&self, _: &str, _: u64, _: u64, _: usize) -> Self::EventsByIdFuture<'_> {
    EndlessRead::new()
  }

  fn events_by_tag(
    &self,
    _: &str,
    _: &ReadJournalOffset,
    _: Option<&ReadJournalOffset>,
    _: usize,
  ) -> Self::EventsByTagFuture<'_> {
    EndlessRead::new()
  }

  fn persistence_ids(&self, _: Option<&str>, _: Option<&ReadJournalOffset>, _: usize) -> Self::IdsFuture<'_> {
    EndlessRead::new()
  }

  fn durable_state_changes(
    &self,
    _: &str,
    _: &ReadJournalOffset,
    _: Option<&ReadJournalOffset>,
    _: usize,
  ) -> Self::ChangesFuture<'_> {
    EndlessRead::new()
  }
}

fn host() -> (ActorSystem, StreamMaterializer) {
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().expect("default dispatcher");
  let internal = boundary.internal_dispatcher_executor_factory().expect("internal dispatcher");
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system = ActorSystem::with_setup("PendingPageDrop", boundary, setup);
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  (system, StreamMaterializer::defaults().with_supervisor(&supervisor))
}

fn await_that(what: &str, mut holds: impl FnMut() -> bool) {
  let factor = TestTimeFactor::from_env();
  let begun = Instant::now();
  while !holds() {
    assert!(begun.elapsed() < factor.dilated(Duration::from_secs(5)), "{what}");
    sleep(factor.dilated(Duration::from_millis(1)));
  }
}

/// Cancels the query that `query` makes, while the plugin reads its first page.
fn cancelled_during_a_read<T: Send + 'static>(name: &str, query: fn(&PortReadJournal<Plugin>) -> Source<T>) {
  in_a_child_process(name, || {
    let (_system, materializer) = host();
    let settings = ReadJournalSettings {
      page_size: NonZeroUsize::new(2).expect("a positive size"),
      refresh_interval: Duration::from_millis(8),
    };
    // The stream alone keeps the plugin from here on.
    let probe = query(&PortReadJournal::new(Arc::new(Plugin), settings))
      .run_with(&TestSink::probe(), &materializer)
      .expect("materialized");
    probe.request(1);
    await_that("the stream starts a read", || POLLS.load(Ordering::SeqCst) > 0);
    assert_eq!(PLUGINS_DROPPED.load(Ordering::SeqCst), 0, "the stream keeps the plugin");
    probe.cancel();
    await_that("the stream ends", || materializer.retained_count() == 0);
    await_that("the plugin goes", || PLUGINS_DROPPED.load(Ordering::SeqCst) > 0);
    assert_eq!(READS_DROPPED.load(Ordering::SeqCst), 1, "the read goes once");
    assert_eq!(PLUGINS_DROPPED.load(Ordering::SeqCst), 1, "the plugin goes once");
  });
}

fn a_name() -> PersistenceId {
  PersistenceId::new("a").expect("a name")
}

#[test]
fn events_of_an_entity() {
  cancelled_during_a_read("events_of_an_entity", |journal| journal.events_by_persistence_id(a_name(), 0, 9));
}

#[test]
fn events_with_a_tag() {
  cancelled_during_a_read("events_with_a_tag", |journal| journal.events_by_tag("red".into(), Offset::NoOffset));
}

#[test]
fn changes_of_durable_states() {
  cancelled_during_a_read("changes_of_durable_states", |journal| journal.changes("red", Offset::NoOffset));
}

#[test]
fn names_that_are_stored() {
  cancelled_during_a_read("names_that_are_stored", CurrentPersistenceIdsQuery::current_persistence_ids);
}

#[test]
fn names_that_follow() {
  cancelled_during_a_read("names_that_follow", PersistenceIdsQuery::persistence_ids);
}

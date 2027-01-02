// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Real query streams over a plugin whose reads never end. Each read and each plugin panics as it is
//! dropped.

use std::{
  env,
  future::Future,
  marker::PhantomData,
  num::NonZeroUsize,
  pin::Pin,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, logging::Error, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  executor::ShardBoundary,
  UserValue,
};
use fraktor_persistence_port::read_journal::{
  QueryPage, ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort,
};
use fraktor_persistence_query::{PortReadJournal, ReadJournalSettings};
use fraktor_stream_kernel::kernel::{dsl::Source, materializer::StreamMaterializer, stage_actor::StreamSupervisor};
use fraktor_stream_testkit::testkit::TestSink;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

const IN_CHILD: &str = "FRAKTOR_PENDING_PAGE_DROP_CHILD";

/// Runs `body` of the test `name` in a child process of this binary, which must come to its end by
/// itself. A second panic in one unwinding aborts the child alone.
pub(crate) fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--include-ignored", "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Whether the test holds its journal.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Handle {
  Held,
  Released,
}

/// The stream of the last query. `Cut` is one that ended during a read.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Stream {
  Absent,
  Waiting,
  Reading,
  Cut,
}

/// What the plugins, their reads and the streams have shown so far. The fields have the names of the model.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Seen {
  pub(crate) handle: Handle,
  pub(crate) stream: Stream,
  pub(crate) reads: usize,
  pub(crate) reads_dropped: usize,
  pub(crate) plugins: usize,
  pub(crate) plugins_dropped: usize,
  pub(crate) errors: usize,
  pub(crate) others_run: bool,
}

/// What the plugins and their reads count.
#[derive(Default)]
struct Notes {
  reads: AtomicUsize,
  polls: AtomicUsize,
  reads_dropped: AtomicUsize,
  plugins: AtomicUsize,
  plugins_dropped: AtomicUsize,
  /// The `Error`s on the event stream, whatever they tell of.
  errors: AtomicUsize,
  /// What wakes the last read, also after its drop.
  waker: Mutex<Option<Waker>>,
}

fn count(counter: &AtomicUsize) {
  counter.fetch_add(1, Ordering::SeqCst);
}

fn read(counter: &AtomicUsize) -> usize {
  counter.load(Ordering::SeqCst)
}

type Page<T, M = ReadJournalOffset> = Result<QueryPage<T, M>, ReadJournalError>;

/// A read of a page that never ends. Its drop panics.
pub(crate) struct EndlessRead<T> {
  notes: Arc<Notes>,
  output: PhantomData<fn() -> T>,
}

impl<T> Future for EndlessRead<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<T> {
    *self.notes.waker.lock().expect("no panic holds the waker") = Some(context.waker().clone());
    count(&self.notes.polls);
    Poll::Pending
  }
}

impl<T> Drop for EndlessRead<T> {
  fn drop(&mut self) {
    count(&self.notes.reads_dropped);
    panic!("the drop of a read panics (expected)");
  }
}

/// A plugin whose drop panics.
pub(crate) struct Plugin(Arc<Notes>);

impl Plugin {
  fn read<T>(&self) -> EndlessRead<T> {
    count(&self.0.reads);
    EndlessRead { notes: self.0.clone(), output: PhantomData }
  }
}

impl Drop for Plugin {
  fn drop(&mut self) {
    count(&self.0.plugins_dropped);
    panic!("the drop of the plugin panics (expected)");
  }
}

impl ReadJournalPort for Plugin {
  type ChangesFuture<'a> = EndlessRead<Page<ReadJournalChange>>;
  type EventsByIdFuture<'a> = EndlessRead<Page<ReadJournalEnvelope, u64>>;
  type EventsByTagFuture<'a> = EndlessRead<Page<ReadJournalEnvelope>>;
  type IdsFuture<'a> = EndlessRead<Page<String>>;

  fn events_by_persistence_id(&self, _: &str, _: u64, _: u64, _: usize) -> Self::EventsByIdFuture<'_> {
    self.read()
  }

  fn events_by_tag(
    &self,
    _: &str,
    _: &ReadJournalOffset,
    _: Option<&ReadJournalOffset>,
    _: usize,
  ) -> Self::EventsByTagFuture<'_> {
    self.read()
  }

  fn persistence_ids(&self, _: Option<&str>, _: Option<&ReadJournalOffset>, _: usize) -> Self::IdsFuture<'_> {
    self.read()
  }

  fn durable_state_changes(
    &self,
    _: &str,
    _: &ReadJournalOffset,
    _: Option<&ReadJournalOffset>,
    _: usize,
  ) -> Self::ChangesFuture<'_> {
    self.read()
  }
}

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

fn await_that(what: &str, mut holds: impl FnMut() -> bool) {
  let begun = Instant::now();
  while !holds() {
    assert!(begun.elapsed() < dilated(5_000), "{what}");
    sleep(dilated(1));
  }
}

fn start_system() -> ActorSystem {
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().expect("default dispatcher");
  let internal = boundary.internal_dispatcher_executor_factory().expect("internal dispatcher");
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup("PendingPageDrop", boundary, setup)
}

/// Counts each `Error` on the thread that publishes it.
fn listen(system: &ActorSystem, notes: &Arc<Notes>) {
  let notes = notes.clone();
  let listener = system.downgrade().function_ref("listener", move |_, _| count(&notes.errors));
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()), "a new listener");
}

fn materializer(system: &ActorSystem) -> StreamMaterializer {
  StreamMaterializer::defaults().with_supervisor(&StreamSupervisor::start(system).expect("supervisor"))
}

/// The two things that a subscriber does to its stream.
struct Subscriber {
  request: Box<dyn Fn()>,
  cancel: Box<dyn Fn()>,
}

/// Runs the queries of the test, and streams of others beside them.
pub(crate) struct Stage {
  notes: Arc<Notes>,
  /// The test may be the last owner of the plugin, whose panic is its own then.
  journal: Option<UserValue<PortReadJournal<Plugin>>>,
  subscriber: Option<Subscriber>,
  queries: StreamMaterializer,
  others: StreamMaterializer,
  system: ActorSystem,
}

impl Stage {
  /// The test holds a journal, and no query runs.
  pub(crate) fn new() -> Self {
    let system = start_system();
    let (queries, others) = (materializer(&system), materializer(&system));
    let notes = Arc::default();
    listen(&system, &notes);
    let mut stage = Self { notes, journal: None, subscriber: None, queries, others, system };
    stage.renew();
    stage
  }

  /// Makes a journal with a new plugin.
  pub(crate) fn renew(&mut self) {
    count(&self.notes.plugins);
    let settings = ReadJournalSettings {
      page_size: NonZeroUsize::new(2).expect("a positive size"),
      refresh_interval: Duration::from_millis(8),
    };
    self.journal = Some(UserValue::new(PortReadJournal::new(Arc::new(Plugin(self.notes.clone())), settings)));
  }

  /// Materializes the query that `query` makes. Its stream shares the plugin with the test.
  pub(crate) fn open<T: Send + 'static>(&mut self, query: impl FnOnce(&PortReadJournal<Plugin>) -> Source<T>) {
    *self.notes.waker.lock().expect("no panic holds the waker") = None;
    let source = query(self.journal.as_ref().expect("the test holds a journal"));
    self.subscriber = Some(self.run(&source));
  }

  fn run<T: Send + 'static>(&self, source: &Source<T>) -> Subscriber {
    let probe = source.run_with(&TestSink::probe(), &self.queries).expect("materialized");
    probe.expect_subscription();
    let its_probe = probe.clone();
    Subscriber {
      request: Box::new(move || {
        probe.request(1);
      }),
      cancel: Box::new(move || {
        its_probe.cancel();
      }),
    }
  }

  /// Requests a row, and waits until the stream has polled its read.
  pub(crate) fn demand(&self) {
    let polls = read(&self.notes.polls);
    (self.subscriber.as_ref().expect("a subscriber").request)();
    await_that("the stream starts a read", || read(&self.notes.polls) > polls);
  }

  /// Drops the journal of the test.
  pub(crate) fn release(&mut self) {
    self.journal = None;
    self.settle();
  }

  /// Cancels the stream.
  pub(crate) fn cancel(&mut self) {
    (self.subscriber.take().expect("a subscriber").cancel)();
    await_that("the stream ends", || self.queries.retained_count() == 0);
    self.settle();
  }

  /// Shuts the materializer of the stream down. The next query gets a new one.
  pub(crate) fn shut_down(&mut self) {
    self.queries.shutdown();
    self.subscriber = None;
    await_that("the stream ends", || self.queries.retained_count() == 0);
    self.settle();
    self.queries = materializer(&self.system);
  }

  /// Wakes the last read. A running stream polls it once more.
  pub(crate) fn wake(&self) {
    let polls = read(&self.notes.polls);
    let waker = self.notes.waker.lock().expect("no panic holds the waker").clone();
    waker.expect("a read was polled").wake();
    if self.subscriber.is_some() {
      await_that("the stream polls again", || read(&self.notes.polls) > polls);
    } else {
      sleep(dilated(10));
      assert_eq!(read(&self.notes.polls), polls, "nobody polls a read that is gone");
    }
  }

  /// Waits for the drops on the threads of an ended stream.
  fn settle(&self) {
    if self.subscriber.is_some() {
      return;
    }
    await_that("the read goes", || read(&self.notes.reads_dropped) >= read(&self.notes.reads));
    if self.journal.is_none() {
      await_that("the plugin goes", || read(&self.notes.plugins_dropped) >= read(&self.notes.plugins));
    }
  }

  /// Whether the process still runs a stream of somebody else.
  fn others_run(&self) -> bool {
    let probe = Source::from_vec(vec![7]).run_with(&TestSink::probe(), &self.others).expect("materialized");
    probe.request(1).expect_next(7).expect_complete();
    true
  }

  pub(crate) fn seen(&self) -> Seen {
    let is_streaming = self.queries.retained_count() > 0;
    let was_polled = self.notes.waker.lock().expect("no panic holds the waker").is_some();
    Seen {
      handle: if self.journal.is_some() { Handle::Held } else { Handle::Released },
      stream: match (is_streaming, was_polled) {
        | (true, false) => Stream::Waiting,
        | (true, true) => Stream::Reading,
        | (false, true) => Stream::Cut,
        | (false, false) => Stream::Absent,
      },
      reads: read(&self.notes.reads),
      reads_dropped: read(&self.notes.reads_dropped),
      plugins: read(&self.notes.plugins),
      plugins_dropped: read(&self.notes.plugins_dropped),
      errors: read(&self.notes.errors),
      others_run: self.others_run(),
    }
  }
}

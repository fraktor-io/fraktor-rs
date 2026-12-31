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

//! Port of all 23 cases of Apache Pekko v2.0.0
//! `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala`.

extern crate fraktor_actor;

#[expect(dead_code, reason = "other integration tests use the remaining StreamSystem constructors")]
mod stream_system;

use std::{
  collections::{btree_map::Entry, BTreeMap, BTreeSet},
  env,
  error::Error,
  fmt,
  marker::PhantomData,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Condvar, Mutex,
  },
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, StreamAttributes},
  boundary::{Publisher, Subscription},
  dsl::{Flow, Sink, Source, SubFlow},
  error::StreamError,
  flow_control::queue::{BoundedQueueStage, BoundedSourceQueue},
  graph_ops::{GraphFlow, GraphFragment, GraphStage},
  io::IllegalArgumentError,
  materializer::StreamMaterializer,
  operators::{
    basic_sources_sinks::{HeadSink, SinkValue},
    windowing::GroupedWeightedStage,
    AccumulateStage, OverflowStrategy, SinkStage, SourceStage,
  },
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  substream::{source::SubSource, GroupByStage, TooManySubstreamsOpenError},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher, TestSink, TestSubscriber};

use stream_system::StreamSystem;

const QUIET: Duration = Duration::from_millis(100);
const WAIT: Duration = Duration::from_secs(3);

fn dilated(duration: Duration) -> Duration {
  let factor = match env::var("FRAKTOR_TEST_TIME_FACTOR") {
    | Ok(value) => {
      let parsed = value
        .trim()
        .parse::<f64>()
        .unwrap_or_else(|err| panic!("invalid FRAKTOR_TEST_TIME_FACTOR \x27{value}\x27: {err}"));
      assert!(
        parsed.is_finite() && parsed > 0.0,
        "FRAKTOR_TEST_TIME_FACTOR must be a finite positive number, got {parsed}"
      );
      parsed
    },
    | Err(env::VarError::NotPresent) => 1.0,
    | Err(err) => panic!("failed to read FRAKTOR_TEST_TIME_FACTOR: {err}"),
  };
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

/// Settings of `FlowGroupBySpec` (`FlowGroupBySpec.scala:50-54`).
fn start_system() -> StreamSystem {
  let attributes = StreamAttributes::defaults().with_input_buffer(2, 2).expect("valid input buffer");
  StreamSystem::with_stream_attributes(attributes)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

/// Simple `GraphStage` wrapper for `HeadSink` (`Sink.head`).
struct HeadSinkGraph<T>(HeadSink<T>);

impl<T: Send + 'static> GraphStage for HeadSinkGraph<T> {
  type Mat = SinkValue<T>;
  type Shape = Inlet<T>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Inlet<T> {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(in_connections[0], cx)
  }
}

fn head_sink<T: Send + 'static>() -> Sink<T, SinkValue<T>> {
  Sink::from_graph(GraphFragment::from_stage(HeadSinkGraph(HeadSink::<T>::new())))
}

struct SourceStageWrapper<S, T> {
  stage: S,
  _marker: PhantomData<fn() -> T>,
}

impl<S: SourceStage, T: 'static> GraphStage for SourceStageWrapper<S, T> {
  type Mat = S::Mat;
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Outlet<T> {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.stage.create_logic_and_materialized_value(out_connections[0], cx)
  }
}

fn source_of<T: Send + 'static, S: SourceStage>(stage: S) -> Source<T, S::Mat> {
  Source::from_graph(GraphFragment::from_stage(SourceStageWrapper { stage, _marker: PhantomData }))
}

fn source_queue<T: Send + 'static>(buffer_size: usize) -> Source<T, BoundedSourceQueue<T>> {
  source_of(BoundedQueueStage::new(buffer_size))
}

fn grouped<T: Send + 'static>(n: i64) -> Flow<T, Vec<T>, NotUsed> {
  let stage = GroupedWeightedStage::try_with_describe(n, |_| 1, |_| String::new()).expect("positive group size");
  Flow::from_graph(GraphFlow::from_flow_stage(stage))
}

fn await_result<T: Clone>(value: &SinkValue<T>) -> T {
  let deadline = Instant::now() + dilated(WAIT);
  loop {
    if let Some(result) = value.value() {
      return result.expect("the stream succeeds");
    }
    assert!(Instant::now() < deadline, "timed out waiting for materialized value");
    sleep(dilated(Duration::from_millis(1)));
  }
}

fn expect_quiet<T: Send + 'static>(probe: &TestSubscriber<T>, duration: Duration) {
  sleep(dilated(duration));
  probe.expect_no_message();
}

fn expect_cancellation<T: Send + 'static>(probe: &TestPublisher<T>) {
  while probe.expect_event() != PublisherEvent::CancelSubscription {}
}

fn expect_te<T: Send + 'static>(probe: &TestSubscriber<T>, expected: &Te) {
  let error = probe.expect_error();
  assert_eq!(error.downcast_ref::<Te>(), Some(expected), "unexpected error: {error}");
}

/// `FlowGroupBySpec.Lift.lift` (`FlowGroupBySpec.scala:42-46`).
fn lift<Mat: Send + 'static>(
  sub: SubFlow<Source<SubSource<i32>, Mat>, i32, i32>,
  key: impl Fn(i32) -> i32 + Send + Sync + 'static,
) -> Source<(i32, Source<i32>), Mat> {
  sub
    .prefix_and_tail(1)
    .map(move |(prefix, tail)| {
      let head = prefix[0];
      (key(head), tail.via(Flow::prepend(Source::single(head))))
    })
    .concat_substreams()
}

/// `StreamPuppet` (`FlowGroupBySpec.scala:57-68`).
struct StreamPuppet {
  probe: Arc<TestSubscriber<i32>>,
  subscription: Arc<dyn Subscription>,
}

impl StreamPuppet {
  fn new(source: &Source<i32>, materializer: &StreamMaterializer) -> Self {
    let publisher = source.run_with(&Sink::as_publisher(false), materializer).expect("substream runs");
    let probe = TestSubscriber::manual_probe();
    publisher.subscribe(probe.clone()).expect("subscribe");
    let subscription = probe.expect_subscription();
    Self { probe, subscription }
  }

  fn request(&self, demand: i64) {
    self.subscription.request(demand).expect("request");
  }

  fn expect_next(&self, elem: i32) {
    self.probe.expect_next(elem);
  }

  fn expect_no_message(&self, max: Duration) {
    expect_quiet(&self.probe, max);
  }

  fn expect_complete(&self) {
    self.probe.expect_complete();
  }

  fn expect_error_te(&self, expected: &Te) {
    expect_te(&self.probe, expected);
  }

  fn cancel(&self) {
    self.subscription.cancel().expect("cancel");
  }
}

/// `SubstreamsSupport` (`FlowGroupBySpec.scala:70-92`).
struct SubstreamsSupport {
  system: StreamSystem,
  master_subscriber: Arc<TestSubscriber<(i32, Source<i32>)>>,
  master_subscription: Arc<dyn Subscription>,
}

impl SubstreamsSupport {
  fn new(group_count: i32, element_count: i32, max_substreams: Option<usize>) -> Self {
    let system = start_system();
    let source =
      Source::from_vec((1..=element_count).collect()).run_with(&Sink::as_publisher(false), &system).expect("runs");
    let max = max_substreams.unwrap_or_else(|| usize::try_from(group_count).expect("positive group count"));
    let group_stream =
      lift(Source::from_publisher(source).group_by(max, move |e| *e % group_count, false), move |e| e % group_count)
        .run_with(&Sink::as_publisher(false), &system)
        .expect("group stream runs");
    let master_subscriber = TestSubscriber::manual_probe();
    group_stream.subscribe(master_subscriber.clone()).expect("subscribe");
    let master_subscription = master_subscriber.expect_subscription();
    Self { system, master_subscriber, master_subscription }
  }

  fn get_sub_flow(&self, expected_key: i32) -> Source<i32> {
    self.master_subscription.request(1).expect("request");
    self.expect_sub_flow(expected_key)
  }

  fn expect_sub_flow(&self, expected_key: i32) -> Source<i32> {
    let (key, substream) = self.master_subscriber.expect_next_pf(|(k, s)| Some((*k, s.clone())));
    assert_eq!(key, expected_key);
    substream
  }
}

struct XorShift64(u64);

impl XorShift64 {
  const fn new(seed: u64) -> Self {
    Self(seed)
  }

  fn next_u64(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }

  fn random_bytes(&mut self, size: usize) -> Vec<u8> {
    (0..size).map(|_| (self.next_u64() & 0xff) as u8).collect()
  }

  fn next_usize(&mut self, bound: usize) -> usize {
    (self.next_u64() as usize) % bound
  }
}

struct TestLatch {
  open: Mutex<bool>,
  condvar: Condvar,
}

impl TestLatch {
  fn new() -> Arc<Self> {
    Arc::new(Self { open: Mutex::new(false), condvar: Condvar::new() })
  }

  fn open(&self) {
    let mut guard = self.open.lock().expect("latch mutex");
    *guard = true;
    self.condvar.notify_all();
  }

  fn wait(&self, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let mut guard = self.open.lock().expect("latch mutex");
    while !*guard {
      let remaining = deadline.saturating_duration_since(Instant::now());
      assert!(!remaining.is_zero(), "timed out waiting on latch");
      let (next, _) = self.condvar.wait_timeout(guard, remaining).expect("condvar wait");
      guard = next;
    }
  }
}

/// 1. `FlowGroupBySpec.scala:102-136`.
#[test]
fn work_in_the_happy_case() {
  let support = SubstreamsSupport::new(2, 6, None);
  let s1 = StreamPuppet::new(&support.get_sub_flow(1), &support.system);
  expect_quiet(&support.master_subscriber, QUIET);

  s1.expect_no_message(QUIET);
  s1.request(1);
  s1.expect_next(1);
  s1.expect_no_message(QUIET);

  let s2 = StreamPuppet::new(&support.get_sub_flow(0), &support.system);

  s2.expect_no_message(QUIET);
  s2.request(2);
  s2.expect_next(2);

  // Important to request here on the OTHER stream because the buffer space is exactly one without the fanout box.
  s1.request(1);
  s2.expect_next(4);

  s2.expect_no_message(QUIET);

  s1.expect_next(3);

  s2.request(1);
  // Important to request here on the OTHER stream because the buffer space is exactly one without the fanout box.
  s1.request(1);
  s2.expect_next(6);
  s2.expect_complete();

  s1.expect_next(5);
  s1.expect_complete();

  support.master_subscription.request(1).expect("request");
  support.master_subscriber.expect_complete();
}

/// 2. `FlowGroupBySpec.scala:138-146`.
#[test]
fn work_in_normal_user_scenario() {
  let system = start_system();
  let items: Vec<String> = ["Aaa", "Abb", "Bcc", "Cdd", "Cee"].into_iter().map(str::to_owned).collect();
  let future = Source::from_vec(items)
    .group_by(3, |s| s[0..1].to_owned(), false)
    .grouped(10)
    .expect("positive group size")
    .merge_substreams()
    .via(grouped(10))
    .run_with(&head_sink(), &system)
    .expect("the stream runs");
  let mut result = await_result(&future);
  result.sort_by(|a, b| a[0].cmp(&b[0]));
  assert_eq!(result, vec![vec!["Aaa", "Abb"], vec!["Bcc"], vec!["Cdd", "Cee"]]);
}

/// 3. `FlowGroupBySpec.scala:148-157`.
#[test]
fn fail_when_key_function_return_null() {
  let system = start_system();
  let items: Vec<String> = ["Aaa", "Abb", "Bcc", "Cdd", "Cee"].into_iter().map(str::to_owned).collect();
  let down = Source::from_vec(items)
    .group_by_optional(3, |e| if e.starts_with('A') { None } else { Some(e[0..1].to_owned()) }, false)
    .grouped(10)
    .expect("positive group size")
    .merge_substreams()
    .run_with(&TestSink::probe(), &system)
    .expect("the stream runs");
  down.request(1);
  let ex = down.expect_error();
  assert!(ex.to_string().contains("Key cannot be null"), "unexpected error: {ex}");
  assert!(ex.downcast_ref::<IllegalArgumentError>().is_some(), "expected IllegalArgumentError, got: {ex}");
}

/// 4. `FlowGroupBySpec.scala:159-175`.
#[test]
fn accept_cancellation_of_substreams() {
  let support = SubstreamsSupport::new(2, 6, Some(3));
  StreamPuppet::new(&support.get_sub_flow(1), &support.system).cancel();

  let substream = StreamPuppet::new(&support.get_sub_flow(0), &support.system);
  substream.request(2);
  substream.expect_next(2);
  substream.expect_next(4);
  substream.expect_no_message(QUIET);

  substream.request(2);
  substream.expect_next(6);
  substream.expect_complete();

  support.master_subscription.request(1).expect("request");
  support.master_subscriber.expect_complete();
}

/// 5. `FlowGroupBySpec.scala:177-187`.
#[test]
fn accept_cancellation_of_master_stream_when_not_consumed_anything() {
  let system = start_system();
  let publisher_probe = TestPublisher::manual_probe();
  let publisher = lift(Source::from_publisher(publisher_probe.clone()).group_by(2, |e| *e % 2, false), |e| e % 2)
    .run_with(&Sink::as_publisher(false), &system)
    .expect("runs");
  let subscriber = TestSubscriber::manual_probe();
  publisher.subscribe(subscriber.clone()).expect("subscribe");

  publisher_probe.expect_subscription();
  let downstream_subscription = subscriber.expect_subscription();
  downstream_subscription.cancel().expect("cancel");
  expect_cancellation(&publisher_probe);
}

/// 6. `FlowGroupBySpec.scala:189-195`.
#[test]
fn work_with_empty_input_stream() {
  let system = start_system();
  let publisher = lift(Source::from_vec(Vec::<i32>::new()).group_by(2, |e| *e % 2, false), |e| e % 2)
    .run_with(&Sink::as_publisher(false), &system)
    .expect("runs");
  let subscriber = TestSubscriber::manual_probe();
  publisher.subscribe(subscriber.clone()).expect("subscribe");

  let _sub = subscriber.expect_subscription();
  subscriber.expect_complete();
}

/// 7. `FlowGroupBySpec.scala:197-212`.
#[test]
fn abort_on_on_error_from_upstream() {
  let system = start_system();
  let publisher_probe = TestPublisher::manual_probe();
  let publisher = lift(Source::from_publisher(publisher_probe.clone()).group_by(2, |e| *e % 2, false), |e| e % 2)
    .run_with(&Sink::as_publisher(false), &system)
    .expect("runs");
  let subscriber = TestSubscriber::manual_probe();
  publisher.subscribe(subscriber.clone()).expect("subscribe");

  publisher_probe.expect_subscription();
  let downstream_subscription = subscriber.expect_subscription();
  downstream_subscription.request(100).expect("request");

  publisher_probe.send_error(StreamError::from_error(Te("test")));
  expect_te(&subscriber, &Te("test"));
}

/// 8. `FlowGroupBySpec.scala:214-240`.
#[test]
fn abort_on_on_error_from_upstream_when_substreams_are_running() {
  let system = start_system();
  let publisher_probe = TestPublisher::manual_probe();
  let publisher = lift(Source::from_publisher(publisher_probe.clone()).group_by(2, |e| *e % 2, false), |e| e % 2)
    .run_with(&Sink::as_publisher(false), &system)
    .expect("runs");
  let subscriber = TestSubscriber::manual_probe();
  publisher.subscribe(subscriber.clone()).expect("subscribe");

  publisher_probe.expect_subscription();
  let downstream_subscription = subscriber.expect_subscription();
  downstream_subscription.request(100).expect("request");

  publisher_probe.send_next(1);
  let (_, substream) = subscriber.expect_next_pf(|(k, s)| Some((*k, s.clone())));
  let substream_puppet = StreamPuppet::new(&substream, &system);

  substream_puppet.request(1);
  substream_puppet.expect_next(1);

  publisher_probe.send_error(StreamError::from_error(Te("test")));
  substream_puppet.expect_error_te(&Te("test"));
  expect_te(&subscriber, &Te("test"));
}

/// 9. `FlowGroupBySpec.scala:242-271`.
#[test]
fn fail_stream_when_group_by_function_throws() {
  let system = start_system();
  let publisher_probe = TestPublisher::manual_probe();
  let publisher = lift(
    Source::from_publisher(publisher_probe.clone()).try_group_by(
      2,
      |elem| if *elem == 2 { Err(Te("test")) } else { Ok(*elem % 2) },
      false,
    ),
    |e| e % 2,
  )
  .run_with(&Sink::as_publisher(false), &system)
  .expect("runs");
  let subscriber = TestSubscriber::manual_probe();
  publisher.subscribe(subscriber.clone()).expect("subscribe");

  publisher_probe.expect_subscription();
  let downstream_subscription = subscriber.expect_subscription();
  downstream_subscription.request(100).expect("request");

  publisher_probe.send_next(1);
  let (_, substream) = subscriber.expect_next_pf(|(k, s)| Some((*k, s.clone())));
  let substream_puppet = StreamPuppet::new(&substream, &system);

  substream_puppet.request(1);
  substream_puppet.expect_next(1);

  publisher_probe.send_next(2);
  expect_te(&subscriber, &Te("test"));
  substream_puppet.expect_error_te(&Te("test"));
  expect_cancellation(&publisher_probe);
}

/// 10. `FlowGroupBySpec.scala:273-317`.
#[test]
fn resume_stream_when_group_by_function_throws() {
  let system = start_system();
  let publisher_probe = TestPublisher::manual_probe();
  let publisher = lift(
    Source::from_publisher(publisher_probe.clone()).try_group_by(
      2,
      |elem| if *elem == 2 { Err(Te("test")) } else { Ok(*elem % 2) },
      false,
    ),
    |e| e % 2,
  )
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()))
  .run_with(&Sink::as_publisher(false), &system)
  .expect("runs");
  let subscriber = TestSubscriber::manual_probe();
  publisher.subscribe(subscriber.clone()).expect("subscribe");

  publisher_probe.expect_subscription();
  let downstream_subscription = subscriber.expect_subscription();
  downstream_subscription.request(100).expect("request");

  publisher_probe.send_next(1);
  let (_, substream1) = subscriber.expect_next_pf(|(k, s)| Some((*k, s.clone())));
  let substream_puppet1 = StreamPuppet::new(&substream1, &system);
  substream_puppet1.request(10);
  substream_puppet1.expect_next(1);

  publisher_probe.send_next(2);
  publisher_probe.send_next(4);

  let (_, substream2) = subscriber.expect_next_pf(|(k, s)| Some((*k, s.clone())));
  let substream_puppet2 = StreamPuppet::new(&substream2, &system);
  substream_puppet2.request(10);
  substream_puppet2.expect_next(4); // 2 was dropped

  publisher_probe.send_next(3);
  substream_puppet1.expect_next(3);

  publisher_probe.send_next(6);
  substream_puppet2.expect_next(6);

  publisher_probe.send_complete();
  subscriber.expect_complete();
  substream_puppet1.expect_complete();
  substream_puppet2.expect_complete();
}

/// 11. `FlowGroupBySpec.scala:319-330`.
#[test]
fn pass_along_early_cancellation() {
  let system = start_system();
  let up = TestPublisher::manual_probe();
  let down = TestSubscriber::manual_probe();

  let flow_subscriber = lift(Source::as_subscriber().group_by(2, |e| *e % 2, false), |e| e % 2)
    .to(Sink::from_subscriber(down.clone()))
    .run(&system)
    .expect("runs");

  let downstream = down.expect_subscription();
  downstream.cancel().expect("cancel");
  up.subscribe(flow_subscriber).expect("subscribe");
  up.expect_subscription();
  expect_cancellation(&up);
}

/// 12. `FlowGroupBySpec.scala:338-356`.
#[test]
fn fail_when_exceeding_max_substreams() {
  let system = start_system();
  let up = TestPublisher::probe();
  let flow =
    Flow::from_graph(GraphFlow::identity()).group_by(1, |e: &i32| *e % 2, false).prefix_and_tail(0).merge_substreams();
  let down = Source::from_publisher(up.clone()).via(flow).run_with(&TestSink::probe(), &system).expect("runs");

  down.request(2);

  up.send_next(1);
  let (_, first_source) = down.expect_next_pf(|(p, s)| Some((p.clone(), s.clone())));
  let s1 = StreamPuppet::new(&first_source, &system);

  s1.request(1);
  s1.expect_next(1);

  up.send_next(2);
  let ex = down.expect_error();
  assert!(ex.to_string().contains("too many substreams"), "unexpected error: {ex}");
  assert!(ex.downcast_ref::<TooManySubstreamsOpenError>().is_some(), "expected TooManySubstreamsOpenError: {ex}");
  let s1_err = s1.probe.expect_error();
  assert!(s1_err.downcast_ref::<TooManySubstreamsOpenError>().is_some(), "unexpected substream error: {s1_err}");
  assert!(s1_err.same_instance(&ex), "the substream fails with the error of the stream: {s1_err}, {ex}");
  expect_cancellation(&up);
}

/// 13. `FlowGroupBySpec.scala:352-364`.
#[test]
fn resume_when_exceeding_max_substreams() {
  let system = start_system();
  let up = TestPublisher::probe();
  let flow = Flow::from_graph(GraphFlow::identity())
    .group_by(0, |e: &i32| *e, false)
    .merge_substreams()
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let down = Source::from_publisher(up.clone()).via(flow).run_with(&TestSink::probe(), &system).expect("runs");

  down.request(1);

  up.send_next(1);
  expect_quiet(&down, Duration::from_secs(1));
  up.send_complete();
  down.expect_complete();
}

/// 14. `FlowGroupBySpec.scala:366-376`.
#[test]
fn emit_subscribe_before_completed() {
  let system = start_system();
  let future_group_source = Source::single(0)
    .group_by(1, |_| "all", false)
    .prefix_and_tail(0)
    .map(|(_, tail)| tail)
    .concat_substreams()
    .run_with(&head_sink(), &system)
    .expect("runs");
  let group_source = await_result(&future_group_source);
  let pub_sub = group_source.run_with(&Sink::as_publisher(false), &system).expect("runs");
  let probe = TestSubscriber::manual_probe();
  pub_sub.subscribe(probe.clone()).expect("subscribe");
  let sub = probe.expect_subscription();
  sub.request(1).expect("request");
  probe.expect_next(0);
  probe.expect_complete();
}

/// 15. `FlowGroupBySpec.scala:378-404`.
#[test]
fn work_under_fuzzing_stress_test() {
  let system = start_system();
  let publisher_probe = TestPublisher::<Vec<u8>>::manual_probe();
  let subscriber = TestSubscriber::<Vec<u8>>::manual_probe();

  let publisher = Source::from_publisher(publisher_probe.clone())
    .group_by(256, |elem| elem[0], false)
    .map(|mut bs| {
      bs.reverse();
      bs
    })
    .merge_substreams()
    .group_by(256, |elem| elem[0], false)
    .map(|mut bs| {
      bs.reverse();
      bs
    })
    .merge_substreams()
    .run_with(&Sink::as_publisher(false), &system)
    .expect("runs");
  publisher.subscribe(subscriber.clone()).expect("subscribe");

  publisher_probe.expect_subscription();
  let downstream_subscription = subscriber.expect_subscription();

  downstream_subscription.request(300).expect("request");
  let mut rng = XorShift64::new(0x5eed_cafe_1234_5678);
  for _ in 0..300 {
    let bytes = rng.random_bytes(10);
    let _req = publisher_probe.expect_request();
    publisher_probe.send_next(bytes.clone());
    subscriber.expect_next(bytes);
  }
  publisher_probe.send_complete();
}

/// 16. `FlowGroupBySpec.scala:406-435` (#20829).
#[test]
fn work_if_pull_is_exercised_from_both_substream_and_main_stream() {
  let system = start_system();
  let upstream = TestPublisher::<i32>::probe();
  let downstream_master = TestSubscriber::<SubSource<i32>>::probe();

  Source::from_publisher(upstream.clone())
    .via_stage(GroupByStage::new(2, |elem: &i32| Ok(*elem == 0)))
    .run_with(&Sink::from_subscriber(downstream_master.clone()), &system)
    .expect("runs");

  let substream = TestSubscriber::<i32>::probe();

  downstream_master.request(1);
  upstream.send_next(1);
  let sub = downstream_master.expect_next_pf(|s| Some(s.clone()));
  source_of(sub).run_with(&Sink::from_subscriber(substream.clone()), &system).expect("substream runs");

  // Read off first buffered element from subsource.
  substream.request(1);
  substream.expect_next(1);

  // Both will attempt to pull upstream.
  substream.request(1);
  expect_quiet(&substream, QUIET);
  downstream_master.request(1);
  expect_quiet(&downstream_master, QUIET);

  // Cleanup.
  substream.cancel();
  downstream_master.cancel();
  upstream.send_complete();
}

/// 17. `FlowGroupBySpec.scala:437-487` (#24353).
#[test]
fn work_if_pull_is_exercised_from_multiple_substreams_while_downstream_is_backpressuring() {
  let system = start_system();
  let upstream = TestPublisher::<i32>::probe();
  let downstream_master = TestSubscriber::<SubSource<i32>>::probe();

  Source::from_publisher(upstream.clone())
    .via_stage(GroupByStage::new(10, |elem: &i32| Ok(*elem)))
    .run_with(&Sink::from_subscriber(downstream_master.clone()), &system)
    .expect("runs");

  let substream1 = TestSubscriber::<i32>::probe();
  downstream_master.request(1);
  upstream.send_next(1);
  let sub1 = downstream_master.expect_next_pf(|s| Some(s.clone()));
  source_of(sub1).run_with(&Sink::from_subscriber(substream1.clone()), &system).expect("substream1 runs");

  let substream2 = TestSubscriber::<i32>::probe();
  downstream_master.request(1);
  upstream.send_next(2);
  let sub2 = downstream_master.expect_next_pf(|s| Some(s.clone()));
  source_of(sub2).run_with(&Sink::from_subscriber(substream2.clone()), &system).expect("substream2 runs");

  substream1.request(1);
  substream1.expect_next(1);
  substream2.request(1);
  substream2.expect_next(2);

  // Both substreams pull.
  substream1.request(1);
  substream2.request(1);

  // Upstream sends new groups.
  upstream.send_next(3);
  upstream.send_next(4);

  let substream3 = TestSubscriber::<i32>::probe();
  let substream4 = TestSubscriber::<i32>::probe();
  downstream_master.request(1);
  let sub3 = downstream_master.expect_next_pf(|s| Some(s.clone()));
  source_of(sub3).run_with(&Sink::from_subscriber(substream3.clone()), &system).expect("substream3 runs");
  downstream_master.request(1);
  let sub4 = downstream_master.expect_next_pf(|s| Some(s.clone()));
  source_of(sub4).run_with(&Sink::from_subscriber(substream4.clone()), &system).expect("substream4 runs");

  substream3.request(1);
  substream3.expect_next(3);
  substream4.request(1);
  substream4.expect_next(4);

  // Cleanup.
  substream1.cancel();
  substream2.cancel();
  substream3.cancel();
  substream4.cancel();
  downstream_master.cancel();
  upstream.send_complete();
}

/// 18. `FlowGroupBySpec.scala:489-515` (#24758).
#[test]
fn allow_to_recreate_an_already_closed_substream() {
  let system = start_system();
  let up = TestPublisher::probe();
  let flow = Flow::from_graph(GraphFlow::identity()).group_by(2, |e: &i32| *e, true).take(1).merge_substreams();
  let down = Source::from_publisher(up.clone()).via(flow).run_with(&TestSink::probe(), &system).expect("runs");

  down.request(4);

  // Creates and closes substream "1".
  up.send_next(1);
  down.expect_next(1);

  // Creates and closes substream "2".
  up.send_next(2);
  down.expect_next(2);

  // Recreates and closes substream "1" twice.
  up.send_next(1);
  down.expect_next(1);
  up.send_next(1);
  down.expect_next(1);

  // Cleanup.
  up.send_complete();
  down.expect_complete();
}

/// 19. `FlowGroupBySpec.scala:517-552`.
#[test]
fn cancel_if_downstream_has_cancelled_and_all_substreams_cancel() {
  let system = start_system();
  let upstream = TestPublisher::<i32>::probe();
  let downstream_master = TestSubscriber::<SubSource<i32>>::probe();

  Source::from_publisher(upstream.clone())
    .via_stage(GroupByStage::new(10, |elem: &i32| Ok(*elem)))
    .run_with(&Sink::from_subscriber(downstream_master.clone()), &system)
    .expect("runs");

  let substream1 = TestSubscriber::<i32>::probe();
  downstream_master.request(1);
  upstream.send_next(1);
  let sub1 = downstream_master.expect_next_pf(|s| Some(s.clone()));
  source_of(sub1).run_with(&Sink::from_subscriber(substream1.clone()), &system).expect("substream1 runs");

  let substream2 = TestSubscriber::<i32>::probe();
  downstream_master.request(1);
  upstream.send_next(2);
  let sub2 = downstream_master.expect_next_pf(|s| Some(s.clone()));
  source_of(sub2).run_with(&Sink::from_subscriber(substream2.clone()), &system).expect("substream2 runs");

  // Cancel downstream.
  downstream_master.cancel();

  // Both substreams still work.
  substream1.request(1);
  substream1.expect_next(1);
  substream2.request(1);
  substream2.expect_next(2);

  // New keys are ignored.
  upstream.send_next(3);
  upstream.send_next(4);

  // Cancel all substreams.
  substream1.cancel();
  substream2.cancel();

  // Upstream gets cancelled.
  expect_cancellation(&upstream);
}

struct SubFlowState {
  probe: Arc<TestSubscriber<Vec<u8>>>,
  has_demand: bool,
  first_element: Option<Vec<u8>>,
}

fn random_demand(
  rng: &mut XorShift64,
  map: &mut BTreeMap<usize, SubFlowState>,
  blocking_next_element: &mut Option<Vec<u8>>,
) {
  loop {
    let keys: Vec<usize> = map.keys().copied().collect();
    let key = keys[rng.next_usize(keys.len())];
    if !map[&key].has_demand {
      let state = map.get_mut(&key).expect("key exists");
      state.has_demand = true;
      state.probe.request(1);

      if let Some(first) = state.first_element.take() {
        state.probe.expect_next(first);
        state.has_demand = false;
        continue;
      }
      if blocking_next_element.as_ref().is_some_and(|bs| usize::from(bs[0]) % 100 == key) {
        let expected = blocking_next_element.take().expect("blocking element");
        state.probe.expect_next(expected);
        state.has_demand = false;
        continue;
      }
      if blocking_next_element.is_some() {
        continue;
      }
      break;
    }
  }
}

type ProbeSenderSlot = Mutex<Option<Sender<Arc<TestSubscriber<Vec<u8>>>>>>;

/// 20. `FlowGroupBySpec.scala:566-664`.
#[test]
fn work_with_random_demand() {
  let system = start_system();
  let mut senders: Vec<ProbeSenderSlot> = Vec::with_capacity(100);
  let mut receivers: Vec<Receiver<Arc<TestSubscriber<Vec<u8>>>>> = Vec::with_capacity(100);
  for _ in 0..100 {
    let (tx, rx) = mpsc::channel();
    senders.push(Mutex::new(Some(tx)));
    receivers.push(rx);
  }
  let senders = Arc::new(senders);
  let counter = Arc::new(AtomicUsize::new(0));

  let probe_sink = Sink::from_subscriber_factory(move || {
    let index = counter.fetch_add(1, Ordering::SeqCst);
    let probe = TestSubscriber::<Vec<u8>>::probe();
    let tx = senders[index].lock().expect("sender mutex").take().expect("one probe per index");
    tx.send(probe.clone()).expect("send probe");
    (probe, NotUsed)
  });

  let publisher_probe = TestPublisher::<Vec<u8>>::manual_probe();
  let runnable = Source::from_publisher(publisher_probe.clone())
    .group_by(100, |elem: &Vec<u8>| usize::from(elem[0]) % 100, false)
    .to(probe_sink);
  runnable
    .with_attributes(Attributes::input_buffer(1, 1).expect("valid input buffer"))
    .run(&system)
    .expect("runnable runs");

  publisher_probe.expect_subscription();

  let mut rng = XorShift64::new(0xdead_beef_cafe_babe);
  let mut map: BTreeMap<usize, SubFlowState> = BTreeMap::new();
  let mut blocking_next_element: Option<Vec<u8>> = None;
  let mut probe_index = 0usize;

  for _ in 0..400 {
    let byte_string = rng.random_bytes(10);
    let index = usize::from(byte_string[0]) % 100;

    let _req = publisher_probe.expect_request();
    publisher_probe.send_next(byte_string.clone());

    if let Entry::Vacant(slot) = map.entry(index) {
      let probe =
        receivers[probe_index].recv_timeout(dilated(Duration::from_millis(300))).expect("substream probe created");
      probe_index += 1;
      slot.insert(SubFlowState { probe, has_demand: false, first_element: Some(byte_string) });
    } else {
      let has_first = map[&index].first_element.is_some();
      let has_demand = map[&index].has_demand;
      if has_first {
        if !has_demand {
          blocking_next_element = Some(byte_string);
        }
        random_demand(&mut rng, &mut map, &mut blocking_next_element);
      } else if has_demand {
        assert!(blocking_next_element.is_none(), "INVALID CASE");
        let state = map.get_mut(&index).expect("key exists");
        state.probe.expect_next(byte_string);
        state.has_demand = false;
        random_demand(&mut rng, &mut map, &mut blocking_next_element);
      } else {
        blocking_next_element = Some(byte_string);
        random_demand(&mut rng, &mut map, &mut blocking_next_element);
      }
    }
  }

  publisher_probe.send_error(StreamError::from_error(Te("killing this stream")));
  for state in map.values() {
    let _err = state.probe.expect_error();
  }
}

struct BlockingElem {
  substream: i32,
  work: Box<dyn FnOnce() -> i32 + Send>,
}

/// 21. `FlowGroupBySpec.scala:656-685`.
#[test]
fn not_block_all_substreams_when_one_is_blocked_but_has_a_buffer_in_front() {
  let system = start_system();
  let queue = source_queue::<BlockingElem>(3)
    .group_by(2, |e| e.substream, false)
    .buffer(2, OverflowStrategy::Backpressure)
    .map(|e| (e.work)())
    .async_boundary()
    .to(Sink::ignore())
    .run(&system)
    .expect("runs");

  let (tx, rx) = mpsc::channel::<()>();
  let block_substream_1 = TestLatch::new();
  let latch_for_elem_1 = block_substream_1.clone();

  let items = vec![
    BlockingElem {
      substream: 1,
      work: Box::new(move || {
        latch_for_elem_1.wait(dilated(Duration::from_secs(10)));
        1
      }),
    },
    BlockingElem { substream: 1, work: Box::new(|| 2) },
    BlockingElem {
      substream: 2,
      work: Box::new(move || {
        tx.send(()).expect("signal element 3 processed");
        3
      }),
    },
  ];
  for item in items {
    drop(queue.offer(item));
  }

  rx.recv_timeout(dilated(WAIT)).expect("element 3 should be processed without waiting for substream 1");
  block_substream_1.open();
  drop(queue.complete());
}

/// 22. `FlowGroupBySpec.scala:687-698`.
#[test]
fn should_not_fail_when_one_sub_stream_completed() {
  let system = start_system();
  let probe = Source::from_vec((1..=10).collect())
    .group_by(2, |e| *e % 2, false)
    .take(2)
    .merge_substreams()
    .via_stage(AccumulateStage::fold(BTreeSet::new(), |set: &mut BTreeSet<i32>, elem: i32| {
      set.insert(elem);
    }))
    .run_with(&TestSink::probe(), &system)
    .expect("runs");
  let _sub = probe.expect_subscription();
  probe.request(10);
  probe.expect_next([1, 2, 3, 4].into_iter().collect());
  probe.expect_complete();
}

/// 23. `FlowGroupBySpec.scala:700-715`.
#[test]
fn not_throw_too_many_substreams_open_exception_for_element_on_closed_substream() {
  let system = start_system();
  let publisher = TestPublisher::<(i32, bool)>::probe();
  let out_probe = Source::from_publisher(publisher.clone())
    .group_by(2, |e| e.0, false)
    .take_while(|e| e.1, false)
    .merge_substreams()
    .run_with(&TestSink::probe(), &system)
    .expect("runs");

  out_probe.request(4);
  publisher.send_next((1, true));
  out_probe.expect_next((1, true));
  publisher.send_next((2, true));
  out_probe.expect_next((2, true));
  publisher.send_next((2, false)); // substream 2 completed
  publisher.send_next((2, false)); // dropped, does not crash the stream
  publisher.send_next((1, true));
  out_probe.expect_next((1, true));

  out_probe.cancel();
}

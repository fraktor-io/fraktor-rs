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

//! Regression tests for #3621 on dispatchers with threads: `switchMap` lets a source that waits for its
//! element go at once, and it runs its sources itself. The cases follow `FlowSwitchSpec.scala`.
//!
//! Regression tests for #3641: `switchMap` does not run `Source.empty` (`Switch.scala:89-94`).

extern crate fraktor_actor;

use std::{
  env,
  error::Error,
  fmt, panic,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Weak,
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
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, NameAttribute},
  dsl::{Flow, Source},
  error::StreamError,
  flow_control::monitor::WatchTerminationFlow,
  graph_ops::{GraphFlow, GraphFragment, GraphStage},
  materializer::StreamMaterializer,
  operators::{switch_map::SwitchStage, MapStage},
  shape::{Outlet, OutletId},
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{
  LinearStreamProbe, PublisherEvent, TestPublisher, TestSink, TestSubscriber, UpstreamSignal,
};

const OUT: OutletId = OutletId::new(0);

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR` (`Duration.dilated`), which is 1.0 when it is unset.
///
/// Panics when the variable is not a finite positive number, like the setting that it stands in for
/// (`TestKitExtension.scala:35-37`).
fn dilated(duration: Duration) -> Duration {
  let factor = env::var_os("FRAKTOR_TEST_TIME_FACTOR").map_or(1.0, |value| {
    let factor = value.to_str().and_then(|text| text.trim().parse::<f64>().ok());
    factor
      .filter(|factor| factor.is_finite() && *factor > 0.0)
      .unwrap_or_else(|| panic!("FRAKTOR_TEST_TIME_FACTOR must be a finite positive number, was {value:?}"))
  });
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(Debug)]
struct TestError(&'static str);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for TestError {}

/// The streams run on the thread pools of the default and the internal dispatcher.
struct Streams {
  materializer: StreamMaterializer,
  _system: ActorSystem,
}

impl Streams {
  fn start() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let default = boundary.default_dispatcher_executor_factory().expect("default executor");
    let internal = boundary.internal_dispatcher_executor_factory().expect("internal executor");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let system = ActorSystem::with_setup("SwitchStage", boundary, setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    Self { materializer: StreamMaterializer::defaults().with_supervisor(&supervisor), _system: system }
  }
}

/// `TestSource[Source[T, NotUsed]]().switchMap(identity).toMat(TestSink())(Keep.both).run()`, with one
/// request of the receiver.
struct Switching<T: Send + 'static> {
  streams: Streams,
  main: Arc<TestPublisher<Source<T>>>,
  receiver: Arc<TestSubscriber<T>>,
}

impl<T: Send + 'static> Switching<T> {
  fn start() -> Self {
    let (streams, main) = (Streams::start(), TestPublisher::probe());
    let source = Source::from_publisher(main.clone()).via_stage(SwitchStage::new());
    let receiver = source.run_with(&TestSink::probe(), &streams.materializer).expect("a running stream");
    receiver.request(1);
    Self { streams, main, receiver }
  }

  /// Sends a source that then waits for its element.
  fn send_waiting_source(&self) -> Arc<TestPublisher<T>> {
    let publisher = TestPublisher::probe();
    self.main.send_next(Source::from_publisher(publisher.clone()));
    publisher.expect_request();
    publisher
  }
}

fn expect_cancellation<T: Send + 'static>(publisher: &TestPublisher<T>) {
  loop {
    match publisher.expect_event() {
      | PublisherEvent::CancelSubscription => return,
      | PublisherEvent::RequestMore(_) => {},
      | PublisherEvent::Subscribe => panic!("a second subscription"),
    }
  }
}

/// `FlowSwitchSpec.scala:181-198`
#[test]
fn a_waiting_source_is_cancelled_once_the_next_one_arrives() {
  let switching = Switching::<u32>::start();
  let first = switching.send_waiting_source();
  let second = switching.send_waiting_source();
  expect_cancellation(&first);
  second.send_next(2);
  switching.receiver.expect_next(2);
}

/// `FlowSwitchSpec.scala:140-152`
#[test]
fn a_waiting_source_is_cancelled_when_the_main_stream_fails() {
  let switching = Switching::<u32>::start();
  let source = switching.send_waiting_source();
  switching.main.send_error(StreamError::from_error(TestError("buh")));
  expect_cancellation(&source);
  assert_eq!(switching.receiver.expect_error().to_string(), "buh");
}

/// `FlowSwitchSpec.scala:170-179`
#[test]
fn a_waiting_source_is_cancelled_when_the_receiver_leaves() {
  let switching = Switching::<u32>::start();
  let source = switching.send_waiting_source();
  switching.receiver.cancel();
  expect_cancellation(&source);
  expect_cancellation(&switching.main);
}

/// `FlowSwitchSpec.scala:154-167`
#[test]
fn a_waiting_source_is_cancelled_when_the_function_fails() {
  let (streams, main, inner) = (Streams::start(), TestPublisher::probe(), TestPublisher::<u32>::probe());
  let created = inner.clone();
  let function = MapStage::try_new(move |element: u32| match element {
    | 1 => Ok(Source::from_publisher(created.clone())),
    | _ => Err(TestError("buh")),
  });
  let source = Source::from_publisher(main.clone()).via_stage(function).via_stage(SwitchStage::new());
  let receiver = source.run_with(&TestSink::probe(), &streams.materializer).expect("a running stream");
  receiver.request(1);
  main.send_next(1);
  inner.expect_request();
  main.send_next(2);
  expect_cancellation(&inner);
  assert_eq!(receiver.expect_error().to_string(), "buh");
}

/// The last source goes on after the main stream, and its failure is the one of the stream
/// (`FlowSwitchSpec.scala:112-117`).
#[test]
fn a_failure_of_the_last_source_fails_the_stream() {
  let switching = Switching::<u32>::start();
  let source = switching.send_waiting_source();
  switching.main.send_complete();
  source.send_next(1);
  switching.receiver.expect_next(1);
  source.send_error(StreamError::from_error(TestError("buh")));
  assert_eq!(switching.receiver.expect_error().to_string(), "buh");
}

/// A source stage that is built from what `create` makes of the attributes that it gets.
struct Built<T>(fn(&Attributes) -> Result<T, StreamError>);

/// Gives one element and completes.
struct GiveOnce<T>(Option<T>);

impl<T: Send + 'static> OutHandler for GiveOnce<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(element) = self.0.take() {
      cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    }
    cx.complete_stage();
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for Built<T> {
  type Mat = NotUsed;
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_out_handler(0, Box::new(GiveOnce(Some((self.0)(cx.inherited())?))));
    Ok((logic, NotUsed))
  }
}

fn built<T: Send + 'static>(create: fn(&Attributes) -> Result<T, StreamError>) -> Source<T> {
  Source::from_graph(GraphFragment::from_stage(Built(create)))
}

/// `FlowSwitchSpec.scala:120-137`, with a source that waits when the broken one arrives.
#[test]
fn a_source_that_cannot_be_materialized_fails_the_stream() {
  let switching = Switching::<u32>::start();
  let source = switching.send_waiting_source();
  switching.main.send_next(built(|_| Err(StreamError::from_error(TestError("fail!")))));
  assert_eq!(switching.receiver.expect_error().to_string(), "fail!");
  expect_cancellation(&source);
  expect_cancellation(&switching.main);
}

/// The same with a panic, which is the exception that Pekko's `createLogic` throws there.
#[test]
fn a_source_that_panics_while_it_is_materialized_fails_the_stream() {
  let switching = Switching::<u32>::start();
  let source = switching.send_waiting_source();
  switching.main.send_next(built(|_| panic::resume_unwind(Box::new("fail!"))));
  let error = switching.receiver.expect_error().to_string();
  assert!(error.contains("fail!"), "{error}");
  expect_cancellation(&source);
  expect_cancellation(&switching.main);
}

fn names(attributes: &Attributes) -> Vec<String> {
  attributes.filtered::<NameAttribute>().into_iter().map(|name| name.name().into()).collect()
}

/// `FlowSwitchSpec.scala:201-212`: the attributes of the source come before those of the stage.
#[test]
fn a_source_inherits_the_attributes_of_the_stage_after_its_own() {
  let streams = Streams::start();
  let switch =
    Flow::from_graph(GraphFlow::from_flow_stage(SwitchStage::new())).add_attributes(Attributes::name("outer"));
  let inner = built(|attributes| Ok((names(attributes), attributes.get::<NameAttribute>().cloned())));
  let source = Source::single(inner.add_attributes(Attributes::name("inner"))).via(switch);
  let receiver = source.run_with(&TestSink::probe(), &streams.materializer).expect("a running stream");
  receiver.request(1);
  let (names, nearest) = receiver.expect_next_pf(|seen| Some(seen.clone()));
  let place = |wanted: &str| names.iter().position(|name| name == wanted).expect("an inherited name");
  assert!(place("inner") < place("outer"), "{names:?}");
  assert_eq!(nearest.expect("a name").name(), "inner");
}

/// The shutdown runs `postStop` of the stages and closes the inputs of the island
/// (`ActorGraphInterpreter.scala:887-929`), so the publisher of the waiting source is told.
#[test]
fn a_waiting_source_is_cancelled_when_the_materializer_shuts_down() {
  let switching = Switching::<u32>::start();
  let source = switching.send_waiting_source();
  switching.streams.materializer.shutdown();
  expect_cancellation(&source);
}

/// Waits until nothing holds the element of `held` any more.
fn expect_release(held: &Weak<()>) {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  while held.upgrade().is_some() {
    assert!(Instant::now() < deadline, "the stream still holds the element");
    sleep(dilated(Duration::from_millis(5)));
  }
}

/// The element of a source waits for the receiver, and the stream goes away, also without a word
/// (`postStop`, `Switch.scala:131`). The stage and the inlet of its source do not keep each other alive.
#[test]
fn a_stream_that_is_gone_releases_the_waiting_element() {
  let ends: [fn(&Switching<Arc<()>>); 4] = [
    |switching| switching.streams.materializer.shutdown(),
    |switching| {
      switching.receiver.cancel();
    },
    |switching| switching.main.send_error(StreamError::from_error(TestError("buh"))),
    |switching| drop(switching.send_waiting_source()),
  ];
  for end in ends {
    let switching = Switching::<Arc<()>>::start();
    let source = switching.send_waiting_source();
    source.send_next(Arc::new(()));
    switching.receiver.expect_next_pf(|_| Some(()));
    let element = Arc::new(());
    let held = Arc::downgrade(&element);
    source.send_next(element);
    end(&switching);
    expect_release(&held);
  }
}

/// The stage in an interpreter that has no materializer. It fails when it runs a source.
fn without_materializer() -> LinearStreamProbe<Source<u32>, u32> {
  LinearStreamProbe::manual(vec![Arc::new(SwitchStage::<u32>::new())], &Attributes::none())
}

fn expect_request(probe: &mut LinearStreamProbe<Source<u32>, u32>) {
  let signal = probe.poll_upstream_signal();
  assert!(matches!(signal, Some(UpstreamSignal::Request)), "expected a request, got {signal:?}");
}

/// `Switch.scala:59-63,89-94`: each empty source is left out, and the next source is asked for.
#[test]
fn an_empty_source_is_not_run() {
  let empty = Source::empty();
  let mut probe = without_materializer();
  probe.request(1);
  expect_request(&mut probe);
  for source in [empty.clone(), Source::from_graph(empty.graph().clone()), Source::from_vec(Vec::new()), empty] {
    probe.send_next(source).expect_no_message();
    expect_request(&mut probe);
  }
  probe.send_complete().expect_complete();
}

/// `Source.empty.via(Flow[T])` is `Source.empty` itself (`Source.scala:72-75`).
#[test]
fn an_empty_source_via_the_identity_is_not_run() {
  let mut probe = without_materializer();
  probe.request(1);
  expect_request(&mut probe);
  probe.send_next(Source::empty().via(Flow::from_graph(GraphFlow::identity()))).expect_no_message();
  expect_request(&mut probe);
  probe.send_complete().expect_complete();
}

/// `Switch.scala:65`: nothing is left to wait for when the main stream ends right behind the source.
#[test]
fn a_stream_of_one_empty_source_completes() {
  let flow = SwitchStage::<u32>::new();
  let (mut probe, _) =
    LinearStreamProbe::<_, u32>::scripted_flow(vec![Ok(Source::<u32>::empty())], &flow, &Attributes::none());
  probe.expect_complete();
}

#[test]
fn the_receiver_can_leave_behind_an_empty_source() {
  let mut probe = without_materializer();
  expect_request(&mut probe);
  probe.send_next(Source::empty()).cancel(None);
  expect_request(&mut probe);
  let signal = probe.poll_upstream_signal();
  assert!(matches!(signal, Some(UpstreamSignal::Cancel(_))), "expected a cancellation, got {signal:?}");
}

/// Pekko looks for the one value `Source.empty` (`TraversalBuilder.scala:438-443`), and runs what is made
/// from it.
#[test]
fn a_source_made_from_the_empty_one_is_run() {
  let identity = Flow::from_graph(GraphFlow::identity());
  let made: [(&str, Source<u32>); 7] = [
    ("attributes", Source::empty().with_attributes(Attributes::none())),
    ("a name", Source::empty().named("empty")),
    ("an island", Source::empty().async_boundary()),
    ("a materialized value", Source::empty().map_materialized_value(|_| NotUsed)),
    ("the value of the identity", Source::empty().via_mat(identity.clone(), Keep::right)),
    ("a named identity", Source::empty().via(identity.named("identity"))),
    (
      "watchTermination",
      Source::empty().via(Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()))),
    ),
  ];
  for (name, source) in made {
    let error = without_materializer().send_next(source).expect_error().to_string();
    assert!(error.contains("needs a materializer"), "{name}: {error}");
  }
}

/// The empty source lets the one before it go, and the next one runs (`Switch.scala:86-95`).
#[test]
fn an_empty_source_replaces_a_waiting_one() {
  let switching = Switching::<u32>::start();
  let first = switching.send_waiting_source();
  switching.main.send_next(Source::empty());
  expect_cancellation(&first);
  let second = switching.send_waiting_source();
  second.send_next(2);
  switching.receiver.expect_next(2);
  switching.main.send_next(Source::empty());
  expect_cancellation(&second);
  switching.main.send_complete();
  switching.receiver.expect_complete();
}

/// The materialized value of a source made from the empty one is created, so the source has run.
#[test]
fn a_source_made_from_the_empty_one_creates_its_materialized_value() {
  let switching = Switching::<u32>::start();
  let runs = Arc::new(AtomicUsize::new(0));
  let counted = runs.clone();
  let count = move |_| {
    counted.fetch_add(1, Ordering::SeqCst);
    NotUsed
  };
  switching.main.send_next(Source::empty().map_materialized_value(count));
  switching.main.send_complete();
  switching.receiver.expect_complete();
  assert_eq!(runs.load(Ordering::SeqCst), 1);
}

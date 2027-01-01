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

//! A stream whose materializer shuts down before the actor of its island has started
//! (`HeadSinkSpec.scala:103-112`, `TakeLastSinkSpec.scala:86-93`, `FlowWatchTerminationSpec.scala:78-85`,
//! `FlowMonitorSpec.scala:81-88`).
//!
//! In Pekko the island subscribes to its publisher in `preStart` whether or not the materializer has shut
//! down (`ActorGraphInterpreter.scala:182`), and only its `postStop` fails the stream (`:1063-1081`).

extern crate fraktor_actor;

use std::{
  env,
  fmt::Debug,
  sync::Arc,
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefSink,
  dsl::{Flow, Sink, Source},
  error::{AbruptTerminationError, MaterializerError, StreamError},
  flow_control::monitor::{FlowMonitorState, MonitorFlow, WatchTerminationFlow},
  graph_ops::{GraphFlow, GraphFragment, GraphStage},
  materializer::StreamMaterializer,
  operators::{
    basic_sources_sinks::{HeadOptionSink, SinkValue, TakeLastSink},
    SinkStage,
  },
  shape::Inlet,
  stage::{CreateContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher};

/// How often a case races with the threads of the system.
const RACES: usize = 30;

type Failure = Box<dyn Fn() -> Option<StreamError>>;
type Probe = Arc<TestPublisher<i32>>;

/// Runs a source of the probe and returns how the materialized value has failed.
type Stream = fn(Source<i32>, &StreamMaterializer) -> Result<Failure, StreamError>;

const STREAMS: &[(&str, Stream)] = &[
  ("Sink.headOption", head_option),
  ("Sink.takeLast", take_last),
  ("watchTermination", watch_termination),
  ("monitor", monitor),
  ("monitor in front of a stage actor", monitor_before_stage_actor),
  ("Sink.headOption behind an asynchronous boundary", head_option_of_second_island),
];

/// A sink of integers as a stage of a graph.
struct IntSink<S>(S);

impl<S: SinkStage> GraphStage for IntSink<S> {
  type Shape = Inlet<i32>;
  type Mat = S::Mat;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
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

fn run_with<T, S>(source: Source<i32>, sink: S, mat: &StreamMaterializer) -> Result<Failure, StreamError>
where
  T: Clone + Debug + Send + 'static,
  S: SinkStage<Mat = SinkValue<T>>,
{
  let value = source.run_with(&Sink::from_graph(GraphFragment::from_stage(IntSink(sink))), mat)?;
  Ok(Box::new(move || value.value().map(|end| end.expect_err("the stream fails"))))
}

fn head_option(source: Source<i32>, mat: &StreamMaterializer) -> Result<Failure, StreamError> {
  run_with(source, HeadOptionSink::<i32>::new(), mat)
}

fn head_option_of_second_island(source: Source<i32>, mat: &StreamMaterializer) -> Result<Failure, StreamError> {
  head_option(source.via(Flow::from_function(|element| element)).async_boundary(), mat)
}

fn take_last(source: Source<i32>, mat: &StreamMaterializer) -> Result<Failure, StreamError> {
  run_with(source, TakeLastSink::<i32>::new(2), mat)
}

fn watch_termination(source: Source<i32>, mat: &StreamMaterializer) -> Result<Failure, StreamError> {
  let watched = Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()));
  let value = source.via_mat(watched, Keep::right).to(Sink::ignore()).run(mat)?;
  Ok(Box::new(move || value.value().map(|end| end.expect_err("the stream fails"))))
}

fn monitor(source: Source<i32>, mat: &StreamMaterializer) -> Result<Failure, StreamError> {
  monitor_before(source, Sink::ignore(), mat)
}

/// The sink registers its stage actor on the supervisor when the island starts (`ActorRefSinkStage.scala:46-54`).
fn monitor_before_stage_actor(source: Source<i32>, mat: &StreamMaterializer) -> Result<Failure, StreamError> {
  let target = mat.supervisor().expect("a supervisor").system().dead_letters();
  let sink = ActorRefSink::<i32>::new(target, Message::new(()), |_| Message::new(()));
  monitor_before(source, Sink::from_graph(GraphFragment::from_stage(IntSink(sink))), mat)
}

fn monitor_before<M: Send + 'static>(
  source: Source<i32>,
  sink: Sink<i32, M>,
  mat: &StreamMaterializer,
) -> Result<Failure, StreamError> {
  let monitored = Flow::from_graph(GraphFlow::from_flow_stage(MonitorFlow::new()));
  let value = source.via_mat(monitored, Keep::right).to(sink).run(mat)?;
  Ok(Box::new(move || match value.state() {
    | FlowMonitorState::Failed(error) => Some(error),
    | FlowMonitorState::Initialized => None,
    | other => panic!("the stream fails: {other:?}"),
  }))
}

fn start(setup: ActorSystemSetup) -> (ActorSystem, StreamMaterializer) {
  let system = ActorSystem::with_setup("ShutdownRace", Arc::new(ChannelBoundary::new()), setup);
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  (system, StreamMaterializer::defaults().with_supervisor(&supervisor))
}

/// A system whose actors run only while the test drives them.
fn driven_by_hand() -> (ActorSystem, StreamMaterializer) {
  let (mut system, materializer) = start(ActorSystemSetup::empty());
  system.run_until_idle();
  (system, materializer)
}

/// A system whose actors run on the threads of its dispatchers.
fn on_threads() -> (ActorSystem, StreamMaterializer) {
  let boundary = ChannelBoundary::new();
  let default = boundary.default_dispatcher_executor_factory().expect("default executor");
  let internal = boundary.internal_dispatcher_executor_factory().expect("internal executor");
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  start(ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers))
}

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

fn assert_abrupt(name: &str, error: &StreamError) {
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "{name} failed with {error:?}");
}

fn events(publisher: &Probe) -> Vec<PublisherEvent> {
  publisher.receive_within(Duration::ZERO)
}

/// The island starts behind the shutdown. It subscribes all the same, and leaves when it stops. In Pekko the
/// cancellation depends on whether the island has received its subscription before (`:267-272`).
#[test]
fn shutdown_before_the_island_starts_terminates_the_stream_abruptly() {
  for (name, stream) in STREAMS {
    let (mut system, mat) = driven_by_hand();
    let publisher = TestPublisher::<i32>::probe();
    let failure = stream(Source::from_publisher(publisher.clone()), &mat).expect("the stream runs");
    mat.shutdown();
    assert_eq!(events(&publisher), [], "{name}: the island has not started");
    system.run_until_idle();
    assert_abrupt(name, &failure().expect("the stream ended"));
    let seen = events(&publisher);
    assert_eq!(seen.first(), Some(&PublisherEvent::Subscribe), "{name}: the island subscribes in its start");
    assert_eq!(seen.last(), Some(&PublisherEvent::CancelSubscription), "{name}: the island cancels: {seen:?}");
  }
}

#[test]
fn shutdown_after_the_island_subscribed_terminates_the_stream_abruptly() {
  for (name, stream) in STREAMS {
    let (mut system, mat) = driven_by_hand();
    let publisher = TestPublisher::<i32>::probe();
    let failure = stream(Source::from_publisher(publisher.clone()), &mat).expect("the stream runs");
    system.run_until_idle();
    assert_eq!(events(&publisher).first(), Some(&PublisherEvent::Subscribe), "{name}: the island has started");
    mat.shutdown();
    system.run_until_idle();
    assert_abrupt(name, &failure().expect("the stream ended"));
    assert_eq!(events(&publisher), [PublisherEvent::CancelSubscription], "{name}");
  }
}

/// The supervisor stops with its system, and nobody calls `shutdown` (`ActorMaterializerImpl.scala:250`).
#[test]
fn end_of_the_system_before_the_island_starts_terminates_the_stream_abruptly() {
  for (name, stream) in STREAMS {
    let (mut system, mat) = driven_by_hand();
    let publisher = TestPublisher::<i32>::probe();
    let failure = stream(Source::from_publisher(publisher), &mat).expect("the stream runs");
    drop(system.terminate());
    system.run_until_idle();
    assert_abrupt(name, &failure().expect("the stream ended"));
  }
}

/// The body of the upstream cases, which race with the threads of the system.
#[test]
fn shutdown_racing_with_the_start_of_the_island_terminates_the_stream_abruptly() {
  for (name, stream) in STREAMS {
    for _ in 0..RACES {
      let (_system, mat) = on_threads();
      let failure = stream(Source::from_publisher(TestPublisher::<i32>::probe()), &mat).expect("the stream runs");
      mat.shutdown();
      let deadline = Instant::now() + dilated(Duration::from_secs(10));
      let error = loop {
        if let Some(error) = failure() {
          break error;
        }
        assert!(Instant::now() < deadline, "{name} has not ended");
        sleep(dilated(Duration::from_millis(1)));
      };
      assert_abrupt(name, &error);
    }
  }
}

/// `PhasedFusingActorMaterializer.scala:482-485`: a new stream is still refused.
#[test]
fn stream_after_the_shutdown_is_refused_and_never_subscribes() {
  for (name, stream) in STREAMS {
    let (mut system, mat) = driven_by_hand();
    mat.shutdown();
    let publisher = TestPublisher::<i32>::probe();
    let refused = stream(Source::from_publisher(publisher.clone()), &mat).err().expect("the stream is refused");
    assert_eq!(refused.downcast_ref(), Some(&MaterializerError::ShutDown), "{name}");
    system.run_until_idle();
    assert_eq!(events(&publisher), [], "{name}");
  }
}

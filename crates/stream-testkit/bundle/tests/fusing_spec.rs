// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../FusingSpec.scala` (#1888, #114).
//!
//! The DSL has no `flatMapMerge` and no `groupBy`. The cases that need them join the stages as
//! `Flow.scala:2726-2731,2861-2862` does: the substreams go through [`FlattenStage::merge`], and
//! `GraphInterpreter.currentInterpreter.context` is the host of the sub-fusing materializer.

extern crate fraktor_actor;

use core::cell::Cell;
use std::{
  collections::VecDeque,
  marker::PhantomData,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
  },
  thread::sleep,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SyncProcessingLimitAttribute},
  boundary::SendBox,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  flow_control::{
    monitor::{WatchTerminationFlow, WatchTerminationFuture},
    queue::{BoundedQueueStage, QueueOfferResult},
  },
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  graph_ops::{
    junction::{Broadcast, Merge},
    zip_unzip::Zip,
    ClosedGraph, GraphDsl, GraphFlow, GraphFragment, GraphStage, IslandGraph,
  },
  operators::{
    basic_sources_sinks::TakeLastSink,
    flatten::{FlattenStage, FlattenSubSource},
    windowing::GroupedWeightedStage,
    AccumulateStage, FlowStage, MapStage, SourceStage, TypedFlowStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StageActorReceive,
  substream::{prefix_and_tail::FlatMapPrefixStage, source::SubSource, GroupByStage},
  supervision::SupervisionDecider,
  traversal::{IslandTracking, Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{
  graph::{GraphSeqSink, GraphVecSource},
  PublisherEvent, SubscriberEvent, TestPublisher, TestSink, TestSubscriber,
};

use super::{
  from_materialization_spec::{await_some, await_value, head, sink_of},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// `asyncBoundaryInputBuffer` (`FusingSpec.scala:34`).
fn boundary_buffer() -> Attributes {
  Attributes::input_buffer(16, 16).expect("a valid buffer")
}

/// `.async.addAttributes(asyncBoundaryInputBuffer)`.
fn batched<Out: Send + 'static, M: Send + 'static>(source: Source<Out, M>) -> Source<Out, M> {
  source.async_boundary().add_attributes(boundary_buffer())
}

/// `ActorAttributes.syncProcessingLimit(1) and asyncBoundaryInputBuffer`.
fn single_event_turns() -> Attributes {
  Attributes::from_attribute(SyncProcessingLimitAttribute::new(1)).and(&boundary_buffer())
}

fn range(from: i32, to: i32) -> Source<i32> {
  Source::from_vec((from..=to).collect())
}

/// `map(identity)`.
fn identity() -> Flow<i32, i32, NotUsed> {
  Flow::from_function(|element| element)
}

/// `runWith(Sink.seq).futureValue`.
fn collected<Out: Clone + Send + 'static>(source: &Source<Out>) -> Vec<Out> {
  let mat = StreamSystem::start();
  let seq = sink_of(TakeLastSink::new(usize::MAX));
  await_value(&source.run_with(&seq, &mat).expect("the stream runs")).expect("a completed stream")
}

/// `runWith(TestSink())`.
fn probed<Out: Send + 'static>(source: &Source<Out>, mat: &StreamSystem) -> Arc<TestSubscriber<Out>> {
  source.run_with(&TestSink::probe(), mat).expect("the stream runs")
}

fn assert_same(actual: &StreamError, expected: &StreamError) {
  assert!(actual.same_instance(expected), "expected {expected}, got {actual}");
}

/// Gives the port of a [`SourceStage`] the element type `T`.
struct SourceOf<S, T> {
  stage: S,
  _element: PhantomData<fn() -> T>,
}

impl<S: SourceStage, T: 'static> GraphStage for SourceOf<S, T> {
  type Shape = Outlet<T>;
  type Mat = S::Mat;

  fn initial_attributes(&self) -> Attributes {
    self.stage.initial_attributes()
  }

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
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.stage.create_logic_and_materialized_value(out_connections[0], cx)
  }
}

pub(crate) fn source_of<T: Send + 'static, S: SourceStage>(stage: S) -> Source<T, S::Mat> {
  Source::from_graph(GraphFragment::from_stage(SourceOf { stage, _element: PhantomData }))
}

type MapWith<I, O> = dyn Fn(&mut StageContext<'_>, I) -> O + Send + Sync;

/// `map` whose function sees the running stage, as `GraphInterpreter.currentInterpreter` does.
struct ContextMap<I, O>(Arc<MapWith<I, O>>);

struct ContextMapHandler<I, O>(Arc<MapWith<I, O>>);

impl<I: Send + 'static, O: Send + 'static> InHandler for ContextMapHandler<I, O> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<I>(IN)?;
    let mapped = (self.0)(cx, element);
    cx.push(OUT, mapped).map_err(StreamError::from_protocol)
  }
}

struct PullUpstream;

impl OutHandler for PullUpstream {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<I: Send + 'static, O: Send + 'static> TypedFlowStage for ContextMap<I, O> {
  type In = I;
  type Out = O;
}

impl<I: Send + 'static, O: Send + 'static> FlowStage for ContextMap<I, O> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_in_handler(0, Box::new(ContextMapHandler(self.0.clone())));
    logic.set_out_handler(0, Box::new(PullUpstream));
    Ok((logic, NotUsed))
  }
}

fn map_with<I: Send + 'static, O: Send + 'static>(
  f: impl Fn(&mut StageContext<'_>, I) -> O + Send + Sync + 'static,
) -> Flow<I, O, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(ContextMap(Arc::new(f))))
}

fn closed<T: Send + 'static>(source: &Source<T>, sink: &Sink<T, NotUsed>) -> Result<ClosedGraph<NotUsed>, StreamError> {
  let mut builder = GraphDsl::new();
  let wired = source.graph().add_to(&mut builder).and_then(|(outlet, _)| {
    let (inlet, value) = sink.graph().add_to(&mut builder)?;
    builder.connect(outlet, inlet)?;
    Ok(value)
  });
  wired.and_then(|value| builder.build(value)).map_err(|error| StreamError::from_message(format!("{error:?}")))
}

/// `map(f).via(flatten)`: each source runs in the sub-fusing materializer of the actor that flattens it
/// (`StreamOfStreams.scala:215-230`, `FlattenConcat.scala:244-247`).
pub(crate) fn flat_map<I: Send + 'static, O: Send + 'static>(
  flatten: FlattenStage<O>,
  f: impl Fn(I) -> Source<O> + Send + Sync + 'static,
) -> Flow<I, O, NotUsed> {
  let bind = move |cx: &mut StageContext<'_>, element: I| -> FlattenSubSource<O> {
    let (source, host) = (f(element), cx.sub_fusing_materializer().cloned());
    Box::new(move |sub_sink| {
      let host = host.ok_or_else(|| StreamError::from_message("no actor runs this island"))?;
      host.materialize_graph(&closed(&source, &sink_of(sub_sink))?).map(drop)
    })
  };
  map_with(bind).via_stage(flatten)
}

/// `map(f).via(new FlattenMerge(breadth))`.
pub(crate) fn flat_map_merge<I: Send + 'static, O: Send + 'static>(
  breadth: usize,
  f: impl Fn(I) -> Source<O> + Send + Sync + 'static,
) -> Flow<I, O, NotUsed> {
  flat_map(FlattenStage::merge(NonZeroUsize::new(breadth).expect("a breadth")), f)
}

/// `groupBy(maxSubstreams, identity).via(flow).mergeSubstreams`.
fn group_by_identity(max_substreams: usize, flow: Flow<i32, i32, NotUsed>) -> Flow<i32, i32, NotUsed> {
  let group_by = GroupByStage::new(NonZeroUsize::new(max_substreams).expect("substreams"), |key: &i32| Ok(*key));
  let groups: Flow<i32, SubSource<i32>, NotUsed> = Flow::from_graph(GraphFlow::from_flow_stage(group_by));
  groups.via(flat_map_merge(usize::MAX, move |group| source_of(group).via(flow.clone())))
}

/// The messages that `testActor` gets from the `snitchFlow`s.
#[derive(Clone, Default)]
struct Snitches(Arc<Mutex<Vec<ActorRef>>>);

impl Snitches {
  /// `Flow[Int].map(x => { testActor ! actorRunningStage; x }).async` (`FusingSpec.scala:36-40`).
  fn flow(&self) -> Flow<i32, i32, NotUsed> {
    let seen = self.0.clone();
    let snitch = move |cx: &mut StageContext<'_>, element: i32| {
      let running = cx.sub_fusing_materializer().and_then(|host| host.host_actor()).expect("an actor runs the stage");
      seen.lock().expect("snitches").push(running);
      element
    };
    map_with(snitch).async_boundary()
  }

  /// `receiveN(messages).toSet should have size actors`.
  fn assert_actors(&self, messages: usize, actors: usize) {
    let seen = self.0.lock().expect("snitches");
    assert_eq!(seen.len(), messages);
    let mut distinct: Vec<&ActorRef> = Vec::new();
    for actor in seen.iter() {
      if !distinct.contains(&actor) {
        distinct.push(actor);
      }
    }
    assert_eq!(distinct.len(), actors);
  }
}

/// Gives the ports of [`GroupedWeightedStage`] their element types.
struct Grouped(GroupedWeightedStage<i32>);

impl TypedFlowStage for Grouped {
  type In = i32;
  type Out = Vec<i32>;
}

impl FlowStage for Grouped {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(in_conn, out_conn, cx)
  }
}

/// `grouped(n)`.
pub(crate) fn grouped(n: u64) -> Flow<i32, Vec<i32>, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(Grouped(GroupedWeightedStage::new(n, |_| 1))))
}

/// `grouped(1000).runWith(Sink.head).futureValue.sorted`.
fn sorted_group(source: Source<i32>) -> Vec<i32> {
  let mat = StreamSystem::start();
  let grouped = source.via(grouped(1000));
  let mut group = await_value(&grouped.run_with(&head(), &mat).expect("the stream runs")).expect("one group");
  group.sort_unstable();
  group
}

fn sorted(mut elements: Vec<i32>) -> Vec<i32> {
  elements.sort_unstable();
  elements
}

/// `FusingSpec.scala:44-53`.
#[test]
fn work_with_asynchronous_boundaries_in_the_subflows() {
  let doubled = Flow::from_function(|element: i32| element * 2).async_boundary();
  let merged = range(0, 9)
    .via(Flow::from_function(|element| element * 10))
    .via(flat_map_merge(5, move |i: i32| range(i, i + 9).via(doubled.clone())));
  assert_eq!(sorted_group(merged), (0..=198).step_by(2).collect::<Vec<_>>());
}

/// `FusingSpec.scala:55-64`.
#[test]
fn preserve_elements_across_repeated_asynchronous_boundary_batches() {
  assert_eq!(collected(&batched(range(1, 5000).via(identity()))), (1..=5000).collect::<Vec<_>>());
}

/// `FusingSpec.scala:66-78`.
#[test]
fn preserve_elements_across_chained_asynchronous_boundary_batches() {
  let chained = batched(batched(range(1, 5000).via(identity())).via(identity()));
  assert_eq!(collected(&chained), (1..=5000).collect::<Vec<_>>());
}

/// `FusingSpec.scala:80-97`.
#[test]
fn flush_asynchronous_boundary_batches_when_async_input_suspends_the_interpreter() {
  let mat = StreamSystem::start();
  let source = source_of::<i32, _>(BoundedQueueStage::new(64)).async_boundary().add_attributes(single_event_turns());
  let (queue, downstream) = source.to_mat(TestSink::probe(), Keep::both).run(&mat).expect("the stream runs");
  downstream.request(64);
  for element in 1..=64 {
    assert!(matches!(queue.offer(element), QueueOfferResult::Enqueued), "{element} was not enqueued");
  }
  downstream.expect_next_n_elements(1..=64);
  queue.complete().expect("a running queue");
  downstream.expect_complete();
}

/// `FusingSpec.scala:99-109`.
#[test]
fn drain_asynchronous_boundary_batches_before_completing() {
  let mat = StreamSystem::start();
  probed(&batched(range(1, 64)), &mat).request(64).expect_next_n_elements(1..=64).expect_complete();
}

/// `FusingSpec.scala:111-134`.
#[test]
fn drain_asynchronous_boundary_batches_before_failing() {
  let mat = StreamSystem::start();
  let error = StreamError::from_message("boom");
  let upstream = TestPublisher::<i32>::probe();
  let downstream = probed(&batched(Source::from_publisher(upstream.clone())), &mat);
  downstream.request(65);
  let mut elements = 1..=64;
  while !elements.is_empty() {
    let requested = usize::try_from(upstream.expect_request()).expect("a positive request");
    elements.by_ref().take(requested).for_each(|element| upstream.send_next(element));
  }
  upstream.send_error(error.clone());
  downstream.expect_next_n_elements(1..=64);
  assert_same(&downstream.expect_error(), &error);
}

/// `FusingSpec.scala:136-150`.
#[test]
fn deliver_transformed_elements_already_produced_before_an_asynchronous_boundary_failure() {
  let mat = StreamSystem::start();
  let error = StreamError::from_message("mapping failed after partial output");
  let thrown = error.clone();
  let reverse = MapStage::try_new(move |element: &'static str| match element {
    | "fault-line" => Err(thrown.clone()),
    | element => Ok(element.chars().rev().collect::<String>()),
  });
  let words = Source::from_vec(vec!["amber", "birch", "cobalt", "dune", "fault-line"]);
  let probe = probed(&batched(words.via_stage(reverse)), &mat);
  probe.request(8).expect_next_n_elements(["rebma", "hcrib", "tlaboc", "enud"].map(String::from));
  assert_same(&probe.expect_error(), &error);
}

/// `FusingSpec.scala:152-173`. `Flow::prepend` joins the sources as `concat` does.
#[test]
fn not_emit_elements_after_an_asynchronous_boundary_failure() {
  let mat = StreamSystem::start();
  let error = StreamError::from_message("boom");
  let concatenated = Source::failed(error.clone()).via(Flow::prepend(range(1, 64)));
  let probe = probed(&batched(concatenated), &mat);
  probe.request(65);
  for expected in 1..=65 {
    match probe.expect_event() {
      | SubscriberEvent::OnNext(element) => assert!(element == expected && expected <= 64, "got {element}"),
      | SubscriberEvent::OnError(actual) => {
        assert_same(&actual, &error);
        break;
      },
      | SubscriberEvent::OnSubscribe(_) | SubscriberEvent::OnComplete => panic!("expected {expected} or the error"),
    }
  }
}

/// `FusingSpec.scala:175-191`.
#[test]
fn propagate_cancellation_with_asynchronous_boundary_elements_in_flight() {
  let mat = StreamSystem::start();
  let upstream = TestPublisher::<i32>::probe();
  let downstream = probed(&batched(Source::from_publisher(upstream.clone())), &mat);
  downstream.request(16);
  assert!(upstream.expect_request() >= 16);
  (1..=16).for_each(|element| upstream.send_next(element));
  downstream.expect_next(1);
  downstream.cancel();
  while upstream.expect_event() != PublisherEvent::CancelSubscription {}
}

/// `FusingSpec.scala:193-208`.
#[test]
fn not_exceed_downstream_demand_across_asynchronous_boundary_batches() {
  let mat = StreamSystem::start();
  let downstream = probed(&batched(range(1, 1000)), &mat);
  downstream.request(1).expect_next(1);
  sleep(dilated(Duration::from_millis(100)));
  downstream.expect_no_message();
  downstream.request(2).expect_next_n_elements([2, 3]);
  sleep(dilated(Duration::from_millis(100)));
  downstream.expect_no_message();
  downstream.cancel();
}

/// `require(element > 0)`.
fn require_positive(element: i32) -> Result<i32, StreamError> {
  if element > 0 {
    Ok(element)
  } else {
    Err(StreamError::from_message("requirement failed"))
  }
}

/// `FusingSpec.scala:210-221`.
#[test]
fn preserve_resuming_supervision_across_asynchronous_boundary_batches() {
  let source = batched(Source::from_vec(vec![1, 2, -1, 3, 4]))
    .via_stage(MapStage::try_new(require_positive))
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  assert_eq!(collected(&source), [1, 2, 3, 4]);
}

/// `FusingSpec.scala:223-234`.
#[test]
fn preserve_restarting_supervision_across_asynchronous_boundary_batches() {
  let sum = AccumulateStage::try_scan(0, |sum: &mut i32, element| require_positive(element).map(|n| *sum += n));
  let source = batched(Source::from_vec(vec![1, 3, -1, 5, 7]))
    .via_stage(sum)
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  assert_eq!(collected(&source), [0, 1, 4, 0, 5, 12]);
}

/// `FusingSpec.scala:236-250`.
#[test]
fn preserve_stopping_supervision_across_asynchronous_boundary_batches() {
  let mat = StreamSystem::start();
  let error = StreamError::from_message("boom");
  let thrown = error.clone();
  let picky = MapStage::try_new(move |element: i32| if element == -1 { Err(thrown.clone()) } else { Ok(element) });
  let source = batched(Source::from_vec(vec![1, 2, -1, 3, 4]))
    .via_stage(picky)
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::stopping()));
  let probe = probed(&source, &mat);
  probe.request(5).expect_next_n_elements([1, 2]);
  assert_same(&probe.expect_error(), &error);
}

type Receive = dyn Fn(&mut StageContext<'_>, i32) -> Result<(), StreamError> + Send + Sync;

/// A source that a stage actor feeds. It records that demand reached its outlet
/// (`externalActorSource`, `FusingSpec.scala:255-283`).
#[derive(Clone)]
struct ExternalSource {
  receive: Arc<Receive>,
  ready: Arc<AtomicBool>,
}

struct Ready(Arc<AtomicBool>);

impl OutHandler for Ready {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.store(true, Ordering::SeqCst);
    Ok(())
  }
}

impl SourceStage for ExternalSource {
  type Mat = Arc<OnceLock<ActorRef>>;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_out_handler(0, Box::new(Ready(self.ready.clone())));
    let stage_actor = Arc::new(OnceLock::new());
    let (receive, started) = (self.receive.clone(), stage_actor.clone());
    logic.set_pre_start(move |cx| {
      let behaviour = move |cx: &mut StageContext<'_>, _: ActorRef, message: Message| match message.downcast_ref() {
        | Some(element) => receive(cx, *element),
        | None => Ok(()),
      };
      started.set(cx.get_stage_actor(StageActorReceive::new(behaviour))?).expect("one start");
      Ok(())
    });
    Ok((logic, stage_actor))
  }
}

impl ExternalSource {
  fn new(receive: impl Fn(&mut StageContext<'_>, i32) -> Result<(), StreamError> + Send + Sync + 'static) -> Self {
    Self { receive: Arc::new(receive), ready: Arc::default() }
  }

  /// Pushes an element only when there is demand, and counts the others in `dropped`. `before_push`
  /// runs first and can fail.
  fn pushing(
    dropped: &Arc<AtomicUsize>,
    before_push: impl Fn() -> Result<(), StreamError> + Send + Sync + 'static,
  ) -> Self {
    let dropped = dropped.clone();
    Self::new(move |cx, element| {
      before_push()?;
      if cx.is_available_out(OUT) {
        return cx.push(OUT, element).map_err(StreamError::from_protocol);
      }
      dropped.fetch_add(1, Ordering::SeqCst);
      Ok(())
    })
  }

  /// Waits until the demand of downstream has reached the source, and returns its stage actor.
  fn await_ready(&self, stage_actor: &OnceLock<ActorRef>) -> ActorRef {
    await_some(|| self.ready.load(Ordering::SeqCst).then_some(()));
    await_some(|| stage_actor.get().cloned())
  }
}

/// Sends `count` elements at once through `maps` stages and an async boundary with `boundary`, and
/// expects that none is dropped (`sendBurst`, `FusingSpec.scala:285-298`).
fn assert_burst_arrives(count: i32, maps: usize, boundary: Attributes) {
  let mat = StreamSystem::start();
  let dropped = Arc::new(AtomicUsize::new(0));
  let external = ExternalSource::pushing(&dropped, || Ok(()));
  let source = (0..maps).fold(source_of(external.clone()), |source, _| source.via(identity()));
  let graph = source.async_boundary().add_attributes(boundary).to_mat(TestSink::probe(), Keep::both);
  let (stage_actor, downstream) = graph.run(&mat).expect("the stream runs");
  downstream.request(i64::from(count));
  let stage_actor = external.await_ready(&stage_actor);
  (1..=count).for_each(|element| stage_actor.tell(element, stage_actor.no_sender()));
  downstream.expect_next_n_elements(1..=count);
  downstream.cancel();
  assert_eq!(dropped.load(Ordering::SeqCst), 0);
}

/// `FusingSpec.scala:300-313`.
#[test]
fn replenish_demand_per_element_for_external_async_sources_across_an_async_boundary() {
  assert_burst_arrives(100, 0, boundary_buffer());
}

/// `FusingSpec.scala:315-331`.
#[test]
fn replenish_demand_independently_of_fused_topology_depth() {
  assert_burst_arrives(8, 256, boundary_buffer());
}

/// `FusingSpec.scala:333-349`.
#[test]
fn replenish_demand_when_the_shell_sync_processing_limit_is_one() {
  assert_burst_arrives(8, 32, single_event_turns());
}

/// `FusingSpec.scala:351-385`. A stage cannot hand out its interpreter, so the test holds the
/// `GraphInterpreter` itself and runs its async inputs.
#[test]
fn leave_active_stage_cleared_when_a_stage_actor_callback_completes_its_stage() {
  let mat = StreamSystem::start();
  let supervisor = mat.supervisor().expect("a supervisor").clone();
  let completing = ExternalSource::new(|cx, _| {
    cx.complete_stage();
    Ok(())
  });
  let mut builder = GraphDsl::new();
  let (outlet, stage_actor) = source_of::<i32, _>(completing.clone()).graph().add_to(&mut builder).expect("a source");
  let (inlet, done) = Sink::<i32, _>::ignore().graph().add_to(&mut builder).expect("a sink");
  builder.connect(outlet, inlet).expect("connected");
  let values = builder.combine(stage_actor, done, Keep::both).expect("both values");
  let graph = builder.build(values).expect("a closed graph");
  let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
  let (interpreter, (stage_actor, done)) = graph.materialize(&env).expect("materialized");
  let mut interpreter = interpreter.with_supervisor(supervisor);
  interpreter.init();
  interpreter.execute(usize::MAX);
  let stage_actor = completing.await_ready(&stage_actor);
  assert!(done.value().is_none());
  stage_actor.tell(1_i32, stage_actor.no_sender());
  assert_eq!(interpreter.run_async_inputs(usize::MAX, usize::MAX), 1);
  done.value().expect("a finished sink").expect("a completed stream");
  assert_eq!(interpreter.active_stage(), None);
}

/// `FusingSpec.scala:387-416`.
#[test]
fn stop_a_lazy_stage_actor_dispatch_after_its_handler_fails() {
  let mat = StreamSystem::start();
  let failure = StreamError::from_message("stage actor handler failed");
  let (invocations, release) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
  let (counted, released, thrown) = (invocations.clone(), release.clone(), failure.clone());
  let dropped = Arc::new(AtomicUsize::new(0));
  let external = ExternalSource::pushing(&dropped, move || {
    counted.fetch_add(1, Ordering::SeqCst);
    await_some(|| released.load(Ordering::SeqCst).then_some(()));
    Err(thrown.clone())
  });
  let graph = source_of::<i32, _>(external.clone()).to_mat(Sink::ignore(), Keep::both);
  let (stage_actor, done) = graph.run(&mat).expect("the stream runs");
  let stage_actor = external.await_ready(&stage_actor);
  stage_actor.tell(1_i32, stage_actor.no_sender());
  await_some(|| (invocations.load(Ordering::SeqCst) > 0).then_some(()));
  (2..=100).for_each(|element: i32| stage_actor.tell(element, stage_actor.no_sender()));
  release.store(true, Ordering::SeqCst);
  assert_same(&await_some(|| done.value()).expect_err("a failed stream"), &failure);
  assert_eq!(invocations.load(Ordering::SeqCst), 1);
  assert_eq!(dropped.load(Ordering::SeqCst), 0);
}

/// `FusingSpec.scala:418-429`.
#[test]
fn use_multiple_actors_when_there_are_asynchronous_boundaries_in_the_subflows_manual() {
  let snitches = Snitches::default();
  let inner = snitches.flow();
  let merged = range(0, 9)
    .via(snitches.flow().async_boundary())
    .via(flat_map_merge(5, move |i: i32| Source::single(i).via(inner.clone())));
  assert_eq!(sorted_group(merged), (0..=9).collect::<Vec<_>>());
  // The main flow and 10 subflows.
  snitches.assert_actors(20, 11);
}

/// `FusingSpec.scala:431-441`.
#[test]
fn use_multiple_actors_when_there_are_asynchronous_boundaries_in_the_subflows_operator() {
  let snitches = Snitches::default();
  let inner = snitches.flow().async_boundary();
  let merged =
    range(0, 9).via(snitches.flow()).via(flat_map_merge(5, move |i: i32| Source::single(i).via(inner.clone())));
  assert_eq!(sorted_group(merged), (0..=9).collect::<Vec<_>>());
  snitches.assert_actors(20, 11);
}

/// `FusingSpec.scala:443-456`: `.via(snitchFlow.async)` on the substreams.
#[test]
fn use_one_actor_per_grouped_substream_when_there_is_an_async_boundary_around_the_flow_manual() {
  let snitches = Snitches::default();
  let grouped = group_by_identity(10, snitches.flow().async_boundary());
  assert_eq!(sorted(collected(&range(0, 9).via(snitches.flow()).via(grouped))), (0..=9).collect::<Vec<_>>());
  // The outer actor and one for each subflow.
  snitches.assert_actors(20, 11);
}

/// `FusingSpec.scala:458-471`: `.via(snitchFlow).async` on the substreams, which wraps the whole
/// flow of a substream (`SubFlowImpl.scala:40-41,52`).
#[test]
fn use_one_actor_per_grouped_substream_when_there_is_an_async_boundary_around_the_flow_operator() {
  let snitches = Snitches::default();
  let grouped = group_by_identity(10, identity().via(snitches.flow()).async_boundary());
  assert_eq!(sorted(collected(&range(0, 9).via(snitches.flow()).via(grouped))), (0..=9).collect::<Vec<_>>());
  snitches.assert_actors(20, 11);
}

/// `UnfoldResourceSource` whose `create` waits for `released` and whose `readData` always gives 1,
/// without an async boundary (`FusingSpec.scala:473-489`).
struct SlowInitSource {
  released: Arc<AtomicBool>,
}

struct Ones;

impl OutHandler for Ones {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OUT, 1_i32).map_err(StreamError::from_protocol)
  }
}

impl SourceStage for SlowInitSource {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    let released = self.released.clone();
    logic.set_pre_start(move |_| {
      await_some(|| released.load(Ordering::SeqCst).then_some(()));
      Ok(())
    });
    logic.set_out_handler(0, Box::new(Ones));
    Ok((logic, NotUsed))
  }
}

/// `watchTermination(Keep.right)`.
fn watched<M: Send + 'static>(source: Source<i32, M>) -> Source<i32, WatchTerminationFuture> {
  source.via_mat(Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new())), Keep::right)
}

/// Runs a graph of a slow source and a failing part, and expects `error` in the terminations of both.
/// The failing part ends first, while `preStart` still blocks the actor of the slow source.
fn assert_error_reaches_the_slow_source(
  error: &StreamError,
  run: impl FnOnce(Source<i32, WatchTerminationFuture>, &StreamSystem) -> (WatchTerminationFuture, WatchTerminationFuture),
) {
  let mat = StreamSystem::start();
  let released = Arc::new(AtomicBool::new(false));
  let slow = watched(source_of(SlowInitSource { released: released.clone() })).async_boundary();
  let (slow, failing) = run(slow, &mat);
  assert_same(&await_some(|| failing.value()).expect_err("a failed part"), error);
  assert!(slow.value().is_none());
  released.store(true, Ordering::SeqCst);
  assert_same(&await_some(|| slow.value()).expect_err("a failed source"), error);
}

/// `FusingSpec.scala:483-512`.
#[test]
fn propagate_downstream_errors_through_the_async_boundary_of_a_starting_actor() {
  let error = StreamError::from_message("I hate mondays");
  let thrown = error.clone();
  let failing = FlatMapPrefixStage::<i32, i32, NotUsed>::new(0, move |prefix| {
    assert!(prefix.is_empty(), "Unexpected: {prefix:?}");
    Err(thrown.clone())
  });
  assert_error_reaches_the_slow_source(&error, |slow, mat| {
    let watch = Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()));
    let flow = Flow::prepend(Source::single(1))
      .via(Flow::from_graph(GraphFlow::from_flow_stage(failing)))
      .via_mat(watch, Keep::right);
    slow.to_mat(flow.to_mat(Sink::ignore(), Keep::left), Keep::both).run(mat).expect("the stream runs")
  });
}

/// `FusingSpec.scala:514-537`.
#[test]
fn propagate_parallel_errors_through_async_boundary_via_a_common_downstream() {
  let error = StreamError::from_message("I hate mondays");
  let failing = watched(Source::failed(error.clone()));
  assert_error_reaches_the_slow_source(&error, |slow, mat| {
    let zipped = GraphFragment::new(move |builder| {
      let (left, slow) = slow.graph().add_to(builder)?;
      let (right, failing) = failing.graph().add_to(builder)?;
      let zip = builder.add(Zip::<i32, i32>::new());
      builder.connect(left, zip.in0())?;
      builder.connect(right, zip.in1())?;
      Ok((zip.out(), builder.combine(slow, failing, Keep::both)?))
    });
    Source::from_graph(zipped).to(Sink::ignore()).run(mat).expect("the stream runs")
  });
}

// Auxiliary: slot and wire locality of `IslandTracking`.
#[test]
fn same_island_stages_fuse_while_async_boundaries_create_cross_island_wires() {
  let mut tracking = IslandTracking::new();
  let s0 = tracking.wire_in().unwrap();
  assert_eq!(s0, 0);
  assert!(tracking.wire_out_is_fused(0).unwrap());

  tracking.enter_island(1);
  let child_slot = tracking.wire_in().unwrap();
  assert_eq!(child_slot, 0);
  assert!(!tracking.wire_out_is_fused(0).unwrap());
  assert!(tracking.wire_out_is_fused(1).unwrap());
  let _ = tracking.exit_island().unwrap();

  let s1 = tracking.wire_in().unwrap();
  assert_eq!(s1, 1);
}

// Auxiliary: two-tier `shellEventLimit` (`ActorGraphInterpreter.scala:725`).
#[test]
fn two_tier_shell_event_limit_scales_with_input_buffer_max() {
  let default_shell = GraphInterpreterShell::new(1, "island-default");
  assert_eq!(default_shell.shell_event_limit(), 256);

  let small_shell = GraphInterpreterShell::new(2, "island-small").with_input_buffer_max(4);
  assert_eq!(small_shell.shell_event_limit(), 64);

  let clamped_shell = GraphInterpreterShell::new(3, "island-zero").with_input_buffer_max(0);
  assert_eq!(clamped_shell.shell_event_limit(), 16);
}

// Auxiliary: the registration of a sub-fused shell queues a short-circuit `Resume`.
#[test]
fn register_shell_enqueues_short_circuit_resume_and_completes_cleanly() {
  let mut actor = ActorGraphInterpreter::new("disp-b", 1, GraphInterpreterShell::new(1, "island-b"));
  actor.register_shell(GraphInterpreterShell::new(2, "subfused"));
  assert_eq!(actor.new_shell_count(), 1);
  assert_eq!(actor.short_circuit_len(), 1);
  assert!(actor.finish_shell_registration());
  assert_eq!(actor.active_shell_count(), 2);
  assert!(actor.complete_shell(1));
  assert!(!actor.is_stopped());
  assert!(actor.complete_shell(2));
  assert!(actor.is_stopped());
}

// Auxiliary: an element that is not `Sync` crosses an async boundary.
#[test]
fn non_sync_element_crosses_async_boundary_via_send_box() {
  fn require_send_sync<T: Send + Sync>(_: &T) {}
  let payload = SendBox::new(Cell::new(123u32));
  require_send_sync(&payload);
  assert!(payload.is_present());
  let taken = payload.take().unwrap();
  assert_eq!(taken.get(), 123);
  assert!(!payload.is_present());
}

#[derive(Default)]
struct Obs {
  got: Vec<i32>,
  cancel: Option<Option<String>>,
  err: Option<String>,
}

#[derive(Clone)]
struct TestSource {
  items: VecDeque<i32>,
  fail: Option<&'static str>,
  obs: Arc<Mutex<Obs>>,
}

impl OutHandler for TestSource {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(e) = self.items.pop_front() {
      let _ = cx.push(OutletId::new(0), e);
    } else {
      if let Some(m) = self.fail.take() {
        cx.fail(OutletId::new(0), StreamError::from_message(m));
      }
      cx.complete_stage();
    }
    Ok(())
  }
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.obs.lock().unwrap().cancel = Some(cause.map(|e| e.to_string()));
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for TestSource {
  type Shape = Outlet<i32>;
  type Mat = NotUsed;
  fn inlet_count(&self) -> usize {
    0
  }
  fn outlet_count(&self) -> usize {
    1
  }
  fn shape(&self, s: usize) -> Self::Shape {
    Outlet::new(s, 0)
  }
  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut l = StageLogic::new(Vec::new(), outs);
    l.set_out_handler(0, Box::new(self.clone()));
    Ok((l, NotUsed))
  }
}

#[derive(Clone)]
struct ControlledSink {
  fail: Option<&'static str>,
  obs: Arc<Mutex<Obs>>,
  cancel_on_push: bool,
}

impl InHandler for ControlledSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.obs.lock().unwrap().got.push(cx.grab(InletId::new(0))?);
    if self.cancel_on_push {
      cx.cancel(InletId::new(0), None);
      cx.complete_stage();
    }
    Ok(())
  }
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.obs.lock().unwrap().err = Some(err.to_string());
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for ControlledSink {
  type Shape = Inlet<i32>;
  type Mat = NotUsed;
  fn inlet_count(&self) -> usize {
    1
  }
  fn outlet_count(&self) -> usize {
    0
  }
  fn shape(&self, s: usize) -> Self::Shape {
    Inlet::new(s, 0)
  }
  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut l = StageLogic::new(ins, Vec::new());
    let fail = self.fail;
    l.set_pre_start(move |cx| {
      if let Some(msg) = fail {
        cx.fail_stage(StreamError::from_message(msg));
      } else {
        let _ = cx.pull(InletId::new(0));
      }
      Ok(())
    });
    l.set_in_handler(0, Box::new(self.clone()));
    Ok((l, NotUsed))
  }
}

// Auxiliary: elements cross the boundaries of an `IslandGraph` that the test steps by hand.
#[test]
fn preserve_elements_across_repeated_and_chained_asynchronous_boundary_batches() {
  let (elems, buf) = ((1..=5000).collect::<Vec<i32>>(), Attributes::input_buffer(16, 16).unwrap());
  for chained in [false, true] {
    let mut b = GraphDsl::new();
    let (s, m1) =
      GraphFragment::from_stage(GraphVecSource::new(elems.clone())).async_boundary().add_to(&mut b).unwrap();
    let (sink, mat) = b.add_mat_with_attributes(GraphSeqSink::new(), buf.clone());
    b.discard(m1).unwrap();
    if chained {
      let (mid, m2) =
        GraphFlow::<i32, i32, NotUsed>::identity().add_attributes(buf.clone()).async_boundary().add_to(&mut b).unwrap();
      b.discard(m2).unwrap();
      b.connect(s, mid.inlet()).unwrap();
      b.connect(mid.outlet(), sink).unwrap();
    } else {
      b.connect(s, sink).unwrap();
    }
    let closed = b.build(mat).unwrap();
    assert_eq!((closed.island_count(), closed.cross_island_edge_count()), if chained { (3, 2) } else { (2, 1) });
    assert!(closed.materialize(&MaterializationEnv::empty()).is_err());
    let (mut g, res) = closed.materialize_islands(&MaterializationEnv::empty()).unwrap();
    g.init();
    g.execute(if chained { 20_000 } else { 10_000 }, 1_024);
    assert!(g.is_completed() && res.terminal() == Some(Ok(())) && res.elements() == elems);
  }
}

fn make_controlled(
  count: i32,
  src_fail: Option<&'static str>,
  sink_fail: Option<&'static str>,
  cancel_on_push: bool,
) -> (IslandGraph, usize, usize, Arc<Mutex<Obs>>) {
  let (obs, mut b) = (Arc::new(Mutex::new(Obs::default())), GraphDsl::new());
  let src = TestSource { items: (1..=count).collect(), fail: src_fail, obs: obs.clone() };
  let (s, m) = GraphFragment::from_stage(src).async_boundary().add_to(&mut b).unwrap();
  b.discard(m).unwrap();
  let sink = ControlledSink { fail: sink_fail, obs: obs.clone(), cancel_on_push };
  let k = b.add_with_attributes(sink, Attributes::input_buffer(16, 16).unwrap());
  b.connect(s, k).unwrap();
  let closed = b.build_closed().unwrap();
  let (src_i, sink_i) = (closed.stage_island(0).unwrap(), closed.stage_island(1).unwrap());
  (closed.materialize_islands(&MaterializationEnv::empty()).unwrap().0, src_i, sink_i, obs)
}

// Auxiliary: an upstream failure crosses the boundary of an `IslandGraph`.
#[test]
fn propagate_upstream_failure_across_asynchronous_boundary_immediately() {
  let (mut g, _, _, obs) = make_controlled(8, Some("boom"), None, false);
  g.init();
  g.execute(1_000, 256);
  let o = obs.lock().unwrap();
  assert!(g.is_completed() && o.got == [1] && matches!(o.err.as_deref(), Some(m) if m.contains("boom")));
  let (mut idle, _, _, _) = make_controlled(4, None, None, false);
  idle.init();
  idle.try_abort(StreamError::from_message("abort"));
  idle.finish();
  assert!(idle.is_completed());
}

// Auxiliary: a cancellation crosses the boundary of an `IslandGraph`.
#[test]
fn island_graph_propagates_cancellation_with_boundary_elements_in_flight() {
  let (mut g, _, _, obs) = make_controlled(64, None, None, true);
  g.init();
  g.execute(1_000, 256);
  assert!(g.is_completed() && obs.lock().unwrap().got == [1] && obs.lock().unwrap().cancel.is_some());
}

// Auxiliary: a downstream failure crosses the boundary of an `IslandGraph` before its upstream starts.
#[test]
fn propagate_downstream_errors_through_async_boundary() {
  let (mut g, src_i, sink_i, obs) = make_controlled(100, None, Some("I hate mondays"), true);
  assert!(g.init_island(sink_i));
  g.step_island(sink_i, 64, 64);
  assert!(obs.lock().unwrap().cancel.is_none() && g.init_island(src_i));
  g.execute(100, 64);
  assert!(
    g.is_completed() && matches!(obs.lock().unwrap().cancel.clone(), Some(Some(m)) if m.contains("I hate mondays"))
  );
}

#[test]
fn graph_dsl_diamond_splits_async_branch_and_nested_fragments_keep_distinct_islands() {
  let inner = GraphFlow::from_fn(|x: i32| x * 10).async_boundary();
  let mut b = GraphDsl::new();
  let src = b.add(GraphVecSource::new(vec![1, 2, 3]));
  let (bcast, merge) = (b.add(Broadcast::new(2, false).unwrap()), b.add(Merge::new(2, false).unwrap()));
  let (branch, m) = GraphFlow::from_fn(|x: i32| x * 2).via(inner).async_boundary().add_to(&mut b).unwrap();
  b.discard(m).unwrap();
  let (sink, mat) = b.add_mat(GraphSeqSink::new());
  b.connect(src, bcast.inlet()).unwrap();
  b.connect(bcast.out(0), branch.inlet()).unwrap();
  b.connect(branch.outlet(), merge.in_port(0)).unwrap();
  b.connect(bcast.out(1), merge.in_port(1)).unwrap();
  b.connect(merge.outlet(), sink).unwrap();
  let closed = b.build(mat).unwrap();
  assert_eq!((closed.island_count(), closed.cross_island_edge_count()), (3, 3));
  let (mut g, res) = closed.materialize_islands(&MaterializationEnv::empty()).unwrap();
  g.init();
  g.execute(1_000, 256);
  let mut got = res.elements();
  got.sort_unstable();
  assert!(g.is_completed() && got == vec![1, 2, 3, 20, 40, 60]);
}

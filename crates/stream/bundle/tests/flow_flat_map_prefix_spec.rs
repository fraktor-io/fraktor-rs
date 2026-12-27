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

//! Port of `stream-tests/.../scaladsl/FlowFlatMapPrefixSpec.scala`. Like upstream, each case that does
//! not concern the attributes of the nested flow runs with both cancellation policies.

use std::{
  any::Any,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::{Attribute, Attributes, NestedMaterializationCancellationPolicy},
  dsl::{Flow, Sink, Source},
  error::{AbruptStageTerminationError, NeverMaterializedError, StreamError},
  graph_ops::{GraphFlow, GraphFragment},
  materializer::StreamMaterializer,
  operators::{
    basic_sources_sinks::{SinkValue, TakeLastSink},
    FlowStage, MapStage, SinkStage, SourceStage, TypedFlowStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::prefix_and_tail::FlatMapPrefixStage,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSink};

use crate::support::{started_system, SinkOf, SourceOf};

type Prefixed<Out = i32, M = Vec<i32>> = Flow<i32, Out, SinkValue<M>>;

/// Runs `case` once for each policy, in an actor system of its own.
fn with_each_policy(mut case: impl FnMut(&mut Run)) {
  for policy in [
    NestedMaterializationCancellationPolicy::EAGER_CANCELLATION,
    NestedMaterializationCancellationPolicy::PROPAGATE_TO_NESTED,
  ] {
    let (system, materializer) = started_system("FlowFlatMapPrefixSpec");
    case(&mut Run { system, materializer, policy });
  }
}

struct Run {
  system: ActorSystem,
  materializer: StreamMaterializer,
  policy: NestedMaterializationCancellationPolicy,
}

impl Run {
  /// `source.flatMapPrefixMat(..)(Keep.right).toMat(Sink.seq)(Keep.both).withAttributes(..).run()`.
  fn collect<M: Clone + Send + 'static>(
    &mut self,
    elements: Vec<i32>,
    prefixed: Prefixed<i32, M>,
  ) -> (Result<M, StreamError>, Result<Vec<i32>, StreamError>) {
    let seq = Sink::from_graph(GraphFragment::from_stage(SinkOf::new(TakeLastSink::<i32>::new(usize::MAX))));
    let graph = Source::from_vec(elements).via_mat(prefixed, Keep::right).to_mat(seq, Keep::both);
    let (nested, seq) =
      graph.with_attributes(Attributes::from_attribute(self.policy)).run(&self.materializer).expect("materialized");
    self.system.run_until_idle();
    (nested.value().expect("the nested value"), seq.value().expect("a finished sink"))
  }

  /// Runs into `Sink.cancelled`.
  fn run_cancelled(&mut self, source: Source<i32, NotUsed>, n: usize) -> Result<Vec<i32>, StreamError> {
    let graph = source
      .via_mat(prefix_as_value(n), Keep::right)
      .to(Sink::<i32, NotUsed>::from_graph(GraphFragment::from_stage(SinkOf::new(CancelledSink))))
      .with_attributes(Attributes::from_attribute(self.policy));
    let value = graph.run(&self.materializer).expect("materialized");
    self.system.run_until_idle();
    value.value().expect("the nested value")
  }
}

/// `Sink.cancelled`: cancels before the operator above gets any demand.
struct CancelledSink;

impl InHandler for CancelledSink {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Err(StreamError::from_message("a cancelled sink gets nothing"))
  }
}

impl SinkStage for CancelledSink {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_in_handler(0, Box::new(Self));
    logic.set_pre_start(|cx| {
      cx.cancel(InletId::new(0), None);
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}

/// `Source.lazySource(() => Source(List.empty))`: ends when it is asked for an element.
struct LazyEmptySource;

impl OutHandler for LazyEmptySource {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete(OutletId::new(0));
    Ok(())
  }
}

impl SourceStage for LazyEmptySource {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_out_handler(0, Box::new(Self));
    Ok((logic, NotUsed))
  }
}

fn lazy_empty() -> Source<i32, NotUsed> {
  Source::from_graph(GraphFragment::from_stage(SourceOf::new(LazyEmptySource)))
}

fn identity() -> Flow<i32, i32, NotUsed> {
  Flow::from_function(|element| element)
}

fn flat_map_prefix<Out: Send + 'static, M: Send + 'static>(
  n: usize,
  factory: impl Fn(Vec<i32>) -> Result<Flow<i32, Out, M>, StreamError> + Send + Sync + 'static,
) -> Prefixed<Out, M> {
  Flow::from_graph(GraphFlow::from_flow_stage(FlatMapPrefixStage::new(n, factory)))
}

/// `Flow[Int].mapMaterializedValue(_ => prefix)`.
fn prefix_as_value(n: usize) -> Prefixed {
  flat_map_prefix(n, |prefix| Ok(identity().map_materialized_value(move |_| prefix.clone())))
}

fn range(from: i32, until: i32) -> Vec<i32> {
  (from..until).collect()
}

fn never_materialized_cause(error: &StreamError) -> Option<StreamError> {
  error.downcast_ref::<NeverMaterializedError>().expect("a NeverMaterializedError").cause().cloned()
}

fn assert_fails_with(result: Result<Vec<i32>, StreamError>, message: &str) {
  assert_eq!(result.expect_err("a failed value").to_string(), message);
}

#[test]
fn work_in_the_simple_identity_case() {
  with_each_policy(|run| {
    let (_, suffix) = run.collect(range(0, 10), flat_map_prefix(2, |_| Ok(identity())));
    assert_eq!(suffix.unwrap(), range(2, 10));
  });
}

#[test]
fn expose_mat_value_in_the_simple_identity_case() {
  with_each_policy(|run| {
    let (prefix, suffix) = run.collect(range(0, 10), prefix_as_value(2));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (range(0, 2), range(2, 10)));
  });
}

#[test]
fn work_when_source_is_exactly_the_required_prefix() {
  with_each_policy(|run| {
    let (prefix, suffix) = run.collect(range(0, 10), prefix_as_value(10));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (range(0, 10), vec![]));
  });
}

#[test]
fn work_when_source_has_less_than_the_required_prefix() {
  with_each_policy(|run| {
    let (prefix, suffix) = run.collect(range(0, 10), prefix_as_value(20));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (range(0, 10), vec![]));
  });
}

#[test]
fn propagate_failure_to_create_the_downstream_flow() {
  with_each_policy(|run| {
    let failing = flat_map_prefix::<i32, NotUsed>(10, |prefix| {
      Err(StreamError::from_message(format!("I hate mondays! ({})", prefix.len())))
    });
    let (nested, _) = run.collect(range(0, 100), failing);
    let cause = never_materialized_cause(&nested.expect_err("no nested flow")).expect("a cause");
    assert_eq!(cause.to_string(), "I hate mondays! (10)");
  });
}

#[test]
fn propagate_flow_failures() {
  with_each_policy(|run| {
    let failing = flat_map_prefix(10, |prefix| {
      let picky = MapStage::try_new(|element: i32| {
        if element == 15 {
          Err(StreamError::from_message("don't like 15 either!"))
        } else {
          Ok(element)
        }
      });
      Ok(identity().map_materialized_value(move |_| prefix.clone()).via_stage(picky))
    });
    let (prefix, suffix) = run.collect(range(0, 100), failing);
    assert_eq!(prefix.unwrap(), range(0, 10));
    assert_fails_with(suffix, "don't like 15 either!");
  });
}

#[test]
fn apply_materialized_flows_semantics_when_upstream_produces_no_elements() {
  with_each_policy(|run| {
    let prepending = flat_map_prefix(7, |prefix| {
      Ok(Flow::prepend(Source::from_vec(vec![100, 101])).map_materialized_value(move |_| prefix.clone()))
    });
    let (prefix, suffix) = run.collect(vec![], prepending);
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (vec![], vec![100, 101]));
  });
}

#[test]
fn handles_upstream_completion() {
  with_each_policy(|run| {
    let publisher = TestPublisher::manual_probe();
    let prepending = flat_map_prefix(2, |prefix| {
      Ok(Flow::prepend(Source::from_vec(vec![100, 101])).map_materialized_value(move |_| prefix.clone()))
    });
    let graph = Source::from_publisher(publisher.clone())
      .via_mat(prepending, Keep::right)
      .to_mat(TestSink::probe::<i32>(), Keep::both)
      .with_attributes(Attributes::from_attribute(run.policy));
    let (value, subscriber) = graph.run(&run.materializer).expect("materialized");
    run.system.run_until_idle();
    assert!(!value.is_completed());

    publisher.expect_subscription();
    subscriber.request(1000);
    run.system.run_until_idle();
    publisher.expect_request();
    publisher.send_complete();
    run.system.run_until_idle();

    assert_eq!(value.value().expect("a nested flow").unwrap(), Vec::<i32>::new());
    subscriber.expect_next(100).expect_next(101).expect_complete();
  });
}

#[test]
fn complete_mat_value_with_failures_on_abrupt_termination_before_materializing_the_flow() {
  with_each_policy(|run| {
    let publisher: Arc<TestPublisher<i32>> = TestPublisher::manual_probe();
    let unused = flat_map_prefix::<i32, NotUsed>(2, |prefix| panic!("unexpected prefix (length = {})", prefix.len()));
    let graph = Source::from_publisher(publisher.clone())
      .via_mat(unused, Keep::right)
      .to_mat(Sink::ignore(), Keep::both)
      .with_attributes(Attributes::from_attribute(run.policy));
    let (value, done) = graph.run(&run.materializer).expect("materialized");
    run.system.run_until_idle();
    publisher.expect_subscription();
    assert!(!value.is_completed() && !done.is_completed());

    run.materializer.shutdown();
    run.system.run_until_idle();

    let error = value.value().expect("a value").expect_err("no nested flow");
    if error.downcast_ref::<AbruptStageTerminationError>().is_none() {
      assert!(never_materialized_cause(&error).is_some());
    }
    assert!(done.is_completed());
  });
}

#[test]
fn behave_like_via_when_n_is_0() {
  with_each_policy(|run| {
    let (prefix, suffix) = run.collect(range(0, 10), prefix_as_value(0));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (vec![], range(0, 10)));
  });
}

#[test]
fn behave_like_via_when_n_is_0_and_upstream_produces_no_elements() {
  with_each_policy(|run| {
    let (prefix, suffix) = run.collect(vec![], prefix_as_value(0));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (vec![], vec![]));
  });
}

#[test]
fn propagate_errors_during_the_creation_of_the_flow_when_n_is_0() {
  with_each_policy(|run| {
    let failing = flat_map_prefix::<i32, NotUsed>(0, |_| Err(StreamError::from_message("not this time my friend!")));
    let (nested, suffix) = run.collect(range(0, 10), failing);
    let cause = never_materialized_cause(&nested.expect_err("no nested flow")).expect("a cause");
    assert_eq!(cause.to_string(), "not this time my friend!");
    assert_fails_with(suffix, "not this time my friend!");
  });
}

/// What `Sink.cancelled` leaves of the nested value: the prefix, or no flow at all.
fn assert_cancelled(run: &mut Run, source: Source<i32, NotUsed>, n: usize, prefix: &[i32]) {
  let value = run.run_cancelled(source, n);
  if run.policy == NestedMaterializationCancellationPolicy::PROPAGATE_TO_NESTED {
    assert_eq!(value.expect("a nested flow"), prefix);
  } else {
    never_materialized_cause(&value.expect_err("no nested flow"));
  }
}

#[test]
fn complete_when_downstream_cancels_before_pulling() {
  with_each_policy(|run| assert_cancelled(run, Source::single(1), 1, &[1]));
}

#[test]
fn complete_when_downstream_cancels_before_pulling_and_the_prefix_is_0() {
  with_each_policy(|run| assert_cancelled(run, Source::single(1), 0, &[]));
}

#[test]
fn complete_when_downstream_cancels_before_pulling_and_upstream_does_not_produce() {
  with_each_policy(|run| assert_cancelled(run, lazy_empty(), 1, &[]));
}

#[test]
fn complete_when_downstream_cancels_before_pulling_and_upstream_does_not_produce_and_the_prefix_is_0() {
  with_each_policy(|run| assert_cancelled(run, lazy_empty(), 0, &[]));
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct CustomAttribute(i32);

impl Attribute for CustomAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }
}

/// Emits the [`CustomAttribute`] that its stage inherits for each element.
struct WithAttribute;

impl FlowStage for WithAttribute {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let attribute = cx.inherited().get::<CustomAttribute>().copied();
    MapStage::new(move |_: i32| attribute).create_logic_and_materialized_value(in_conn, out_conn, cx)
  }
}

impl TypedFlowStage for WithAttribute {
  type In = i32;
  type Out = Option<CustomAttribute>;
}

fn with_attribute() -> Flow<i32, Option<CustomAttribute>, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(WithAttribute))
}

/// The attribute that `flow` sees beneath the stream attribute `CustomAttribute(42)`.
fn seen_by<M: Send + 'static>(flow: Flow<i32, Option<CustomAttribute>, M>) -> Option<CustomAttribute> {
  let (mut system, materializer) = started_system("FlowFlatMapPrefixSpec");
  let graph = Source::single(1)
    .via(flow)
    .to_mat(TestSink::probe(), Keep::right)
    .with_attributes(Attributes::from_attribute(CustomAttribute(42)));
  let probe = graph.run(&materializer).expect("materialized");
  system.run_until_idle();
  probe.request(1);
  system.run_until_idle();
  probe.expect_next_pf(|seen| Some(*seen))
}

#[test]
fn baseline_behavior() {
  assert_eq!(seen_by(with_attribute()), Some(CustomAttribute(42)));
}

#[test]
fn propagate_attribute_applied_to_flat_map_prefix() {
  assert_eq!(seen_by(flat_map_prefix(0, |_| Ok(with_attribute()))), Some(CustomAttribute(42)));
}

#[test]
fn respect_attributes_override() {
  let overriding = |_| Ok(with_attribute().with_attributes(Attributes::from_attribute(CustomAttribute(24))));
  assert_eq!(seen_by(flat_map_prefix(0, overriding)), Some(CustomAttribute(24)));
}

/// A nested flow that acts on its input as soon as it starts: it drains the input, or cancels it.
#[derive(Clone)]
struct ActsOnStart {
  cancels: bool,
  drained: Arc<Mutex<Vec<i32>>>,
}

impl InHandler for ActsOnStart {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(InletId::new(0))?;
    self.drained.lock().expect("drained").push(element);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

impl OutHandler for ActsOnStart {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  /// Leaves the input alone, so that a cancellation from downstream cannot stand in for its own.
  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl FlowStage for ActsOnStart {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_in_handler(0, Box::new(self.clone()));
    logic.set_out_handler(0, Box::new(self.clone()));
    let cancels = self.cancels;
    logic.set_pre_start(move |cx| {
      if cancels {
        cx.cancel(InletId::new(0), Some(StreamError::from_message("nested cancel")));
        return Ok(());
      }
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
    });
    Ok((logic, NotUsed))
  }
}

impl TypedFlowStage for ActsOnStart {
  type In = i32;
  type Out = i32;
}

/// Emits 0, 1, 2 and so on, and records why it was cancelled.
#[derive(Clone, Default)]
struct Counting {
  next: i32,
  cause: Arc<Mutex<Option<String>>>,
}

impl OutHandler for Counting {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.next += 1;
    cx.push(OutletId::new(0), self.next - 1).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    *self.cause.lock().expect("cause") = cause.as_ref().map(ToString::to_string);
    cx.cancel_stage(cause);
    Ok(())
  }
}

impl SourceStage for Counting {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_out_handler(0, Box::new(self.clone()));
    Ok((logic, NotUsed))
  }
}

/// The prefix of each call of a factory.
type Prefixes = Arc<Mutex<Vec<Vec<i32>>>>;

/// `flatMapPrefix(n)` into `nested`, and the prefixes with which the factory was called.
fn recording(n: usize, nested: &ActsOnStart) -> (Prefixed<i32, NotUsed>, Prefixes) {
  let prefixes = Prefixes::default();
  let (calls, nested) = (prefixes.clone(), nested.clone());
  let flow = flat_map_prefix(n, move |prefix| {
    calls.lock().expect("prefixes").push(prefix);
    Ok(Flow::from_graph(GraphFlow::from_flow_stage(nested.clone())))
  });
  (flow, prefixes)
}

#[test]
fn a_nested_flow_that_pulls_as_it_starts_gets_the_elements_behind_the_prefix() {
  with_each_policy(|run| {
    for n in [0, 1, 3] {
      let nested = ActsOnStart { cancels: false, drained: Arc::default() };
      let (flow, prefixes) = recording(n, &nested);
      let (value, suffix) = run.collect(range(0, 10), flow);
      assert!(value.is_ok());
      assert!(suffix.unwrap().is_empty());
      let taken = i32::try_from(n).expect("a small prefix");
      assert_eq!(*prefixes.lock().unwrap(), vec![range(0, taken)], "the factory runs once");
      assert_eq!(*nested.drained.lock().unwrap(), range(taken, 10));
    }
  });
}

#[test]
fn a_nested_flow_that_cancels_as_it_starts_keeps_its_own_cause() {
  for n in [0, 2] {
    let (mut system, materializer) = started_system("FlowFlatMapPrefixSpec");
    let nested = ActsOnStart { cancels: true, drained: Arc::default() };
    let (flow, prefixes) = recording(n, &nested);
    let source = Counting::default();
    let value = Source::from_graph(GraphFragment::from_stage(SourceOf::new(source.clone())))
      .via_mat(flow, Keep::right)
      .to(Sink::<i32, NotUsed>::from_graph(GraphFragment::from_stage(SinkOf::new(CancelledSink))))
      .with_attributes(Attributes::from_attribute(NestedMaterializationCancellationPolicy::PROPAGATE_TO_NESTED))
      .run(&materializer)
      .expect("materialized");
    system.run_until_idle();
    assert!(value.value().expect("the nested value").is_ok());
    assert_eq!(prefixes.lock().unwrap().len(), 1, "the factory runs once");
    assert_eq!(source.cause.lock().unwrap().as_deref(), Some("nested cancel"));
  }
}

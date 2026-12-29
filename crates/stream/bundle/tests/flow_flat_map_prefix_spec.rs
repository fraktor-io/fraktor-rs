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
//!
//! `Flow` has no `take`, `filter`, `mapConcat`, `concat` or `alsoToMat` of its own yet, so [`on_elements`]
//! borrows the stages of `FlowWithContext`, and [`concat`] and [`also_to_head`] wire the junctions that
//! Pekko uses. A `Subscription` cancels without a cause: where the original looks at one, a kill switch
//! gives it to the stage above, and `watchTermination` shows it.

use std::{
  any::Any,
  fmt::Debug,
  iter::{repeat, repeat_n},
  sync::{Arc, Mutex, OnceLock},
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    attributes::{Attribute, Attributes, NestedMaterializationCancellationPolicy},
    dsl::{Flow, Sink, Source},
    error::{AbruptStageTerminationError, NeverMaterializedError, StreamError},
    flow_control::{
      monitor::{WatchTerminationFlow, WatchTerminationFuture},
      queue::{QueueSinkStage, SinkQueueWithCancel},
      KillSwitch, KillSwitches,
    },
    graph_ops::{
      junction::{Broadcast, Concat},
      GraphFlow, GraphFragment,
    },
    materializer::StreamMaterializer,
    operators::{
      basic_sources_sinks::{HeadOptionSink, HeadSink, SinkValue, TakeLastSink},
      recover::RecoverSource,
      AccumulateStage, FlowStage, MapStage, SinkStage, SourceStage, TypedFlowStage,
    },
    shape::{FlowShape, InletId, OutletId},
    stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
    substream::prefix_and_tail::FlatMapPrefixStage,
    traversal::{Keep, NotUsed},
  },
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher, TestSink, TestSubscriber};

use crate::support::{started_system, SinkOf, SourceOf, TestTime};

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
    let graph = Source::from_vec(elements).via_mat(prefixed, Keep::right).to_mat(seq(), Keep::both);
    let (nested, seq) =
      graph.with_attributes(Attributes::from_attribute(self.policy)).run(&self.materializer).expect("materialized");
    self.system.run_until_idle();
    (nested.value().expect("the nested value"), seq.value().expect("a finished sink"))
  }

  /// Runs into `Sink.cancelled`.
  fn run_cancelled(&mut self, source: Source<i32, NotUsed>, n: usize) -> Result<Vec<i32>, StreamError> {
    let graph = source
      .via_mat(prefix_as_value(n), Keep::right)
      .to(cancelled())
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

fn cancelled() -> Sink<i32, NotUsed> {
  Sink::from_graph(GraphFragment::from_stage(SinkOf::new(CancelledSink)))
}

/// `Sink.seq`.
fn seq() -> Sink<i32, SinkValue<Vec<i32>>> {
  Sink::from_graph(GraphFragment::from_stage(SinkOf::new(TakeLastSink::new(usize::MAX))))
}

type Paired = FlowWithContext<(i32, ()), i32, ()>;

/// An operator of `FlowWithContext` on elements without a context.
fn on_elements(operator: impl FnOnce(Paired) -> Paired) -> Flow<i32, i32, NotUsed> {
  Flow::from_function(|element| (element, ()))
    .via(operator(FlowWithContext::identity()).as_flow())
    .via(Flow::from_function(|(element, ())| element))
}

fn take(n: usize) -> Flow<i32, i32, NotUsed> {
  on_elements(|flow| flow.take(n))
}

/// `mapConcat(n => List.fill(n - 6)(n))`.
fn fill() -> Flow<i32, i32, NotUsed> {
  on_elements(|flow| flow.map_concat(|n| repeat_n(n, usize::try_from(n - 6).expect("an element above 6"))))
}

/// `Flow[Int].concat(source)`.
fn concat(source: Source<i32, NotUsed>) -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFlow::new(move |builder| {
    let (second, value) = source.graph().add_to(builder)?;
    let concat = builder.add_with_detached_inputs::<i32, Concat<i32>>(Concat::new(2).expect("two inlets"))?;
    builder.connect(second, concat.inlets()[1])?;
    Ok((FlowShape::new(concat.inlets()[0], concat.outlet()), value))
  }))
}

/// `alsoToMat(Sink.head)(Keep.right)`.
fn also_to_head() -> Flow<i64, i64, SinkValue<i64>> {
  Flow::from_graph(GraphFlow::new(|builder| {
    let broadcast = builder.add(Broadcast::<i64>::new(2, true).expect("two outlets"));
    let head = GraphFragment::from_stage(SinkOf::<_, i64>::new(HeadSink::new()));
    let (inlet, value) = head.add_to(builder)?;
    builder.connect(broadcast.outlets()[1], inlet)?;
    Ok((FlowShape::new(broadcast.inlet(), broadcast.outlets()[0]), value))
  }))
}

/// `Flow[Int].watchTermination(Keep.right)`.
fn watch_termination() -> Flow<i32, i32, WatchTerminationFuture> {
  Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()))
}

/// `future.flatten`.
fn flattened(value: &SinkValue<WatchTerminationFuture>) -> Option<Result<(), StreamError>> {
  value.value()?.map_or_else(|error| Some(Err(error)), |nested| nested.value())
}

fn assert_failed<T: Debug>(outcome: Option<Result<T, StreamError>>, message: &str) {
  assert_eq!(outcome.expect("an outcome").expect_err("a failure").to_string(), message);
}

/// `expectCancellation()`, which skips the requests that came before.
fn expect_cancellation<T: Send + 'static>(publisher: &TestPublisher<T>) {
  while publisher.expect_event() != PublisherEvent::CancelSubscription {}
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

#[test]
fn simple_identity_case_when_downstream_completes_before_consuming_the_entire_stream() {
  with_each_policy(|run| {
    let (prefix, suffix) = run.collect(range(0, 100), prefix_as_value(10).via(take(10)));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (range(0, 10), range(10, 20)));
  });
}

/// `flatMapPrefixMat(n)(prefix => Flow[Int].mapMaterializedValue(_ => prefix).via(next))`.
fn prefix_then(n: usize, next: impl Fn() -> Flow<i32, i32, NotUsed> + Send + Sync + 'static) -> Prefixed {
  flat_map_prefix(n, move |prefix| Ok(identity().map_materialized_value(move |_| prefix.clone()).via(next())))
}

#[test]
fn produce_multiple_elements_per_input() {
  with_each_policy(|run| {
    let (prefix, suffix) = run.collect(range(0, 10), prefix_then(7, fill));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (range(0, 7), vec![7, 8, 8, 9, 9, 9]));
  });
}

#[test]
fn succeed_when_upstream_produces_no_elements() {
  with_each_policy(|run| {
    let (prefix, suffix) = run.collect(vec![], prefix_then(7, fill));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (vec![], vec![]));
  });
}

#[test]
fn work_when_materialized_flow_produces_no_downstream_elements() {
  with_each_policy(|run| {
    let nothing = || on_elements(|flow| flow.filter(|_| false));
    let (prefix, suffix) = run.collect(range(0, 100), prefix_then(4, nothing));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (range(0, 4), vec![]));
  });
}

#[test]
fn work_when_materialized_flow_does_not_consume_upstream() {
  with_each_policy(|run| {
    let guard = MapStage::try_new(|element: i32| {
      if element <= 4 {
        Ok(element)
      } else {
        Err(StreamError::from_message(format!("{element} was not <= 4")))
      }
    });
    let guarded = Flow::from_graph(GraphFlow::from_flow_stage(guard));
    let prefixed = guarded.via_mat(prefix_then(4, || take(0)), Keep::right);
    let (prefix, suffix) = run.collect(range(0, 100), prefixed);
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (range(0, 4), vec![]));
  });
}

#[test]
fn work_when_materialized_flow_cancels_upstream_but_keep_producing() {
  with_each_policy(|run| {
    let other_elements = || take(0).via(concat(Source::from_vec(vec![11, 12])));
    let (prefix, suffix) = run.collect(range(0, 10), prefix_then(4, other_elements));
    assert_eq!((prefix.unwrap(), suffix.unwrap()), (range(0, 4), vec![11, 12]));
  });
}

fn assert_never_materialized(nested: Result<Vec<i32>, StreamError>, message: &str) {
  let cause = never_materialized_cause(&nested.expect_err("no nested flow")).expect("a cause");
  assert_eq!(cause.to_string(), message);
}

#[test]
fn propagate_materialization_failure_when_application_of_f_succeeds() {
  with_each_policy(|run| {
    let failing = flat_map_prefix(4, |prefix| {
      let size = prefix.len();
      Ok(identity().map_materialized_value(move |_| -> Vec<i32> { panic!("boom-bada-bang ({size})") }))
    });
    let (nested, suffix) = run.collect(range(0, 10), failing);
    assert_never_materialized(nested, "boom-bada-bang (4)");
    assert_fails_with(suffix, "boom-bada-bang (4)");
  });
}

#[test]
fn succeed_when_materialized_flow_completes_downstream_but_keep_consuming_elements() {
  with_each_policy(|run| {
    let consuming = flat_map_prefix(4, |prefix| {
      let detached = Flow::from_sink_and_source_mat(seq(), Source::<i32, _>::from_vec(vec![]), Keep::left);
      Ok(identity().map_materialized_value(move |_| prefix.clone()).via_mat(detached, Keep::both))
    });
    let (nested, suffix) = run.collect(range(0, 10), consuming);
    assert_eq!(suffix.unwrap(), Vec::<i32>::new());
    let (prefix, consumed) = nested.unwrap();
    assert_eq!(prefix, range(0, 4));
    assert_eq!(consumed.value().expect("a finished sink").unwrap(), range(4, 10));
  });
}

#[test]
fn propagate_downstream_cancellation_via_the_materialized_flow() {
  with_each_policy(|run| {
    let (publisher, subscriber) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
    let (source, sink) = (publisher.clone(), subscriber.clone());
    let detached = flat_map_prefix(2, move |prefix| {
      assert_eq!(prefix, range(0, 2));
      let (sink, source) = (Sink::from_subscriber(sink.clone()), Source::from_publisher(source.clone()));
      Ok(Flow::from_sink_and_source_mat(sink, source, |_, _| NotUsed))
    });
    let graph = Source::from_vec(range(0, 10))
      .via_mat(watch_termination(), Keep::right)
      .via_mat(detached, Keep::both)
      .via(take(1))
      .to_mat(seq(), Keep::both)
      .with_attributes(Attributes::from_attribute(run.policy));
    let ((source_end, nested), suffix) = graph.run(&run.materializer).expect("materialized");
    run.system.run_until_idle();
    publisher.expect_subscription();
    let downstream = subscriber.expect_subscription();
    assert!(nested.value().expect("a nested flow").is_ok());

    assert!(publisher.expect_request() >= 1);
    downstream.request(1).unwrap();
    run.system.run_until_idle();
    subscriber.expect_next(2);
    publisher.send_next(22);
    run.system.run_until_idle();
    expect_cancellation(&publisher);
    run.system.run_until_idle();
    assert!(source_end.value().is_none(), "the nested flow has not cancelled yet");
    assert_eq!(suffix.value().expect("a finished sink").unwrap(), [22]);

    downstream.cancel().unwrap();
    run.system.run_until_idle();
    assert!(matches!(source_end.value(), Some(Ok(()))));
  });
}

/// `flatMapPrefixMat(3)(_ => Flow[Int].watchTermination(Keep.right))`.
fn watched_after_three() -> Prefixed<i32, WatchTerminationFuture> {
  flat_map_prefix(3, |prefix| {
    assert_eq!(prefix, range(0, 3));
    Ok(watch_termination())
  })
}

#[test]
fn early_downstream_cancellation_is_later_handed_out_to_materialized_flow() {
  with_each_policy(|run| {
    let (publisher, subscriber) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
    let graph = Source::from_publisher(publisher.clone())
      .via_mat(watch_termination(), Keep::right)
      .via_mat(watched_after_three(), Keep::both)
      .to(Sink::from_subscriber(subscriber.clone()))
      .with_attributes(Attributes::from_attribute(run.policy));
    let (source_end, nested) = graph.run(&run.materializer).expect("materialized");
    run.system.run_until_idle();
    assert!(flattened(&nested).is_none() && source_end.value().is_none());

    let downstream = subscriber.expect_subscription();
    publisher.expect_subscription();
    downstream.request(1).unwrap();
    assert!(publisher.expect_request() >= 1);
    publisher.send_next(0);
    publisher.send_next(1);
    run.system.run_until_idle();
    assert!(flattened(&nested).is_none(), "the nested flow is not materialized yet");

    if run.policy == NestedMaterializationCancellationPolicy::PROPAGATE_TO_NESTED {
      assert!(source_end.value().is_none());
      publisher.send_next(2);
      downstream.cancel().unwrap();
      run.system.run_until_idle();
      expect_cancellation(&publisher);
      assert!(matches!(flattened(&nested), Some(Ok(()))));
      assert!(matches!(source_end.value(), Some(Ok(()))));
    } else {
      downstream.cancel().unwrap();
      run.system.run_until_idle();
      assert!(matches!(source_end.value(), Some(Ok(()))));
      never_materialized_cause(&flattened(&nested).expect("a value").expect_err("no nested flow"));
    }
  });
}

#[test]
fn early_downstream_failure_is_deferred_until_prefix_completion() {
  const AGAIN: &str = "that again?!";
  with_each_policy(|run| {
    let (publisher, subscriber) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
    let downstream_failure = KillSwitches::shared("downstream failure");
    let graph = Source::from_publisher(publisher.clone())
      .via_mat(watch_termination(), Keep::right)
      .via_mat(watched_after_three(), Keep::both)
      .via_stage(downstream_failure.flow::<i32>())
      .to(Sink::from_subscriber(subscriber.clone()))
      .with_attributes(Attributes::from_attribute(run.policy));
    let (source_end, nested) = graph.run(&run.materializer).expect("materialized");
    run.system.run_until_idle();
    assert!(flattened(&nested).is_none() && source_end.value().is_none());

    let downstream = subscriber.expect_subscription();
    publisher.expect_subscription();
    downstream.request(1).unwrap();
    assert!(publisher.expect_request() >= 1);
    publisher.send_next(0);
    publisher.send_next(1);
    run.system.run_until_idle();
    downstream_failure.abort(StreamError::from_message(AGAIN));
    run.system.run_until_idle();

    if run.policy == NestedMaterializationCancellationPolicy::PROPAGATE_TO_NESTED {
      assert!(flattened(&nested).is_none() && source_end.value().is_none(), "the failure waits for the prefix");
      publisher.send_next(2);
      run.system.run_until_idle();
      assert_failed(flattened(&nested), AGAIN);
      assert_failed(source_end.value(), AGAIN);
      expect_cancellation(&publisher);
    } else {
      expect_cancellation(&publisher);
      assert_failed(source_end.value(), AGAIN);
      let error = flattened(&nested).expect("a value").expect_err("no nested flow");
      assert_eq!(never_materialized_cause(&error).expect("a cause").to_string(), AGAIN);
    }
  });
}

#[test]
fn downstream_failure_is_propagated_via_the_materialized_flow() {
  const THREE: &str = "3!?!?!?";
  with_each_policy(|run| {
    let (publisher, subscriber) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
    let (source, sink) = (publisher.clone(), subscriber.clone());
    // The nested value tells how the stream behind `publisher` ended, as `publisher` gets no cause.
    let coupled = flat_map_prefix(2, move |prefix| {
      assert_eq!(prefix, range(0, 2));
      let sink = Sink::<i32, NotUsed>::from_subscriber(sink.clone());
      let source = Source::from_publisher(source.clone()).via_mat(watch_termination(), Keep::right);
      let (sink, source) = (sink.graph().clone(), source.graph().clone());
      Ok(Flow::from_graph(GraphFlow::from_sink_and_source_coupled_mat(sink, source, Keep::right)))
    });
    let picky = MapStage::try_new(|element: i32| match element {
      | 2 => Ok(2),
      | 3 => Err(StreamError::from_message(THREE)),
      | other => Err(StreamError::from_message(format!("unexpected value {other}"))),
    });
    let graph = Source::from_vec(range(0, 10))
      .via_mat(watch_termination(), Keep::right)
      .via_mat(coupled, Keep::both)
      .via_stage(picky)
      .to_mat(seq(), Keep::both)
      .with_attributes(Attributes::from_attribute(run.policy));
    let ((source_end, nested), suffix) = graph.run(&run.materializer).expect("materialized");
    run.system.run_until_idle();
    assert!(!suffix.is_completed() && source_end.value().is_none());

    publisher.expect_subscription();
    let downstream = subscriber.expect_subscription();
    let publisher_end = nested.value().expect("a nested flow").unwrap();
    assert!(publisher.expect_request() >= 1);
    downstream.request(1).unwrap();
    run.system.run_until_idle();
    subscriber.expect_next(2);
    publisher.send_next(2);
    downstream.request(1).unwrap();
    run.system.run_until_idle();
    subscriber.expect_next(3);
    publisher.send_next(3);
    run.system.run_until_idle();
    expect_cancellation(&publisher);
    assert_eq!(subscriber.expect_error().to_string(), THREE);
    run.system.run_until_idle();
    assert_failed(publisher_end.value(), THREE);
    assert_failed(suffix.value(), THREE);
    assert_failed(source_end.value(), THREE);
  });
}

/// Drives the system, which never becomes idle, until `value` answers.
fn await_value<T>(system: &mut ActorSystem, value: impl Fn() -> Option<T>) -> T {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  loop {
    if let Some(value) = value() {
      return value;
    }
    assert!(Instant::now() < deadline, "no value in time");
    system.run_one();
  }
}

#[test]
fn respond_to_abrupt_termination_after_flow_materialization() {
  with_each_policy(|run| {
    let counting = flat_map_prefix(2, |prefix| {
      assert_eq!(prefix, range(0, 2));
      let threes = RecoverSource::from_iterator(|| repeat(3));
      Ok(
        concat(Source::from_graph(GraphFragment::from_stage(SourceOf::new(threes))))
          .via_stage(AccumulateStage::fold(0_i64, |count, _: i32| *count += 1))
          .via_mat(also_to_head(), Keep::right),
      )
    });
    let graph = Source::from_vec(range(0, 10))
      .via_mat(counting, Keep::right)
      .to(Sink::ignore())
      .with_attributes(Attributes::from_attribute(run.policy));
    let nested = graph.run(&run.materializer).expect("materialized");
    let count = await_value(&mut run.system, || nested.value()).expect("a nested flow");
    run.materializer.shutdown();
    let error = await_value(&mut run.system, || count.value()).expect_err("the nested flow never ends by itself");
    assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error}");
  });
}

#[test]
fn propagate_materialization_failures_when_n_is_0() {
  const BANG: &str = "Bang! no materialization this time";
  with_each_policy(|run| {
    let failing = flat_map_prefix(0, |prefix| {
      assert!(prefix.is_empty());
      Ok(identity().map_materialized_value(|_| -> Vec<i32> { panic!("{BANG}") }))
    });
    let (nested, suffix) = run.collect(range(0, 10), failing);
    assert_never_materialized(nested, BANG);
    assert_fails_with(suffix, BANG);
  });
}

#[test]
fn run_a_detached_flow() {
  with_each_policy(|run| {
    let (publisher, subscriber) = (TestPublisher::manual_probe(), TestSubscriber::manual_probe());
    let letters = subscriber.clone();
    let detached = flat_map_prefix(2, move |prefix| {
      assert_eq!(prefix, range(0, 2));
      let source = Source::from_vec(vec!["a", "b", "c"]);
      let sink = Sink::<&str, NotUsed>::from_subscriber(letters.clone());
      Ok(Flow::from_sink_and_source_mat(cancelled(), source, |_, _| NotUsed).via(Flow::from_sink_and_source_mat(
        sink,
        Source::<i32, _>::from_vec(vec![]),
        |_, _| NotUsed,
      )))
    });
    let head = Sink::from_graph(GraphFragment::from_stage(SinkOf::<_, i32>::new(HeadOptionSink::<i32>::new())));
    let graph = Source::from_publisher(publisher.clone())
      .via(detached)
      .to_mat(head, Keep::right)
      .with_attributes(Attributes::from_attribute(run.policy));
    let head = graph.run(&run.materializer).expect("materialized");
    run.system.run_until_idle();

    subscriber.expect_no_message();
    publisher.expect_subscription();
    assert!(publisher.expect_request() >= 2);
    publisher.send_next(0);
    run.system.run_until_idle();
    subscriber.expect_no_message();
    publisher.send_next(1);
    run.system.run_until_idle();
    let subscription = subscriber.expect_subscription();
    assert_eq!(head.value().expect("a finished sink").unwrap(), None);
    expect_cancellation(&publisher);

    subscription.request(10).unwrap();
    run.system.run_until_idle();
    subscriber.expect_next("a").expect_next("b").expect_next("c").expect_complete();
  });
}

#[test]
fn complete_new_shells_registration_when_all_active_interpreters_are_done() {
  with_each_policy(|run| {
    let queue: Arc<OnceLock<SinkQueueWithCancel<i32>>> = Arc::default();
    let closer = queue.clone();
    // The sink is closed before the factory returns, so that the end of the running interpreter meets the
    // registration of the nested one.
    let closing = flat_map_prefix(1, move |prefix| {
      let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
      while closer.get().is_none() {
        assert!(Instant::now() < deadline, "nobody set the closer");
        sleep(TestTime::dilated(Duration::from_millis(50)));
      }
      closer.get().expect("the closer").cancel();
      Ok(Flow::prepend(Source::from_vec(prefix)))
    });
    let out = Sink::from_graph(GraphFragment::from_stage(SinkOf::<_, i32>::new(QueueSinkStage::new(10))));
    let graph = Source::from_vec(vec![]).via_mat(closing, Keep::right).to_mat(out, Keep::both);
    let (nested, out) = graph.run(&run.materializer).expect("materialized");
    assert!(queue.set(out).is_ok());
    run.system.run_until_idle();
    assert!(nested.value().expect("a nested flow").is_ok());
  });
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

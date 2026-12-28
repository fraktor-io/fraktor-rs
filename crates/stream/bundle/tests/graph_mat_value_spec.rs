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

//! Port of `stream-tests/.../scaladsl/GraphMatValueSpec.scala` (#1888, #112).
//!
//! `ZipWith(_ + _)` is a `Zip` followed by a map, `Sink.fold` is an aggregation without a boundary
//! before `Sink.head`, and `Sink.seq` is a `Sink.takeLast` without a limit.

use std::{
  future::Future,
  pin::pin,
  sync::{
    atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
  thread::{self, Thread},
  time::{Duration, Instant},
};

use fraktor_stream_kernel::{
  async_map::map_async::MapAsyncStage,
  kernel::{
    dsl::{Flow, RunnableGraph, Sink, Source},
    error::StreamError,
    graph_ops::{
      junction::{Broadcast, Merge},
      zip_unzip::Zip,
      GraphDsl, GraphFlow, GraphFragment,
    },
    operators::{
      basic_sources_sinks::{HeadSink, SinkValue, TakeLastSink},
      lazy_future_unfold::AggregateWithBoundaryStage,
      MapStage,
    },
    shape::{FlowShape, Inlet, Outlet},
    stage::StageLogic,
    traversal::{Keep, MatValue, NotUsed, TraversalBuilder},
  },
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use crate::support::{idle_stage, started_system, started_system_with_dispatchers, SinkOf, TestTime};

struct Unpark(Thread);

impl Wake for Unpark {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// `Await.result(future, 3.seconds)`.
fn await_result<T>(future: impl Future<Output = Result<T, StreamError>>) -> T {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  let waker = Waker::from(Arc::new(Unpark(thread::current())));
  let mut future = pin!(future);
  loop {
    if let Poll::Ready(result) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
      return result.expect("the future succeeds");
    }
    let left = deadline.saturating_duration_since(Instant::now());
    assert!(!left.is_zero(), "timed out waiting for a future");
    thread::park_timeout(left);
  }
}

fn head_sink<T: Send + 'static>() -> Sink<T, SinkValue<T>> {
  Sink::from_graph(GraphFragment::from_stage(SinkOf::new(HeadSink::new())))
}

fn seq_sink<T: Send + 'static>() -> Sink<T, SinkValue<Vec<T>>> {
  Sink::from_graph(GraphFragment::from_stage(SinkOf::new(TakeLastSink::new(usize::MAX))))
}

/// `GraphMatValueSpec.scala:33`.
fn fold_sink() -> Sink<i32, SinkValue<i32>> {
  let fold = AggregateWithBoundaryStage::new(|| Ok(0), |sum, element: i32| Ok((sum + element, false)), Ok);
  Flow::from_graph(GraphFlow::from_flow_stage(fold)).to_mat(head_sink(), Keep::right)
}

fn one_to_ten() -> Source<i32> {
  Source::from_vec((1..=10).collect())
}

fn empty() -> Source<i32> {
  Source::from_vec(Vec::new())
}

fn identity() -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFlow::identity())
}

/// `mapAsync(4)(identity)`.
fn map_async_identity() -> MapAsyncStage<SinkValue<i32>, i32> {
  MapAsyncStage::new(4, |value: SinkValue<i32>| Ok(value)).expect("a valid parallelism")
}

fn awaited() -> Flow<SinkValue<i32>, i32, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(map_async_identity())).map_materialized_value(|_| NotUsed)
}

/// Adds `source` and drops its materialized value (`Builder.add`).
fn add_source<T: Send + 'static, M: Send + 'static>(b: &mut GraphDsl, source: &Source<T, M>) -> Outlet<T> {
  let (outlet, mat) = source.graph().add_to(b).unwrap();
  b.discard(mat).unwrap();
  outlet
}

/// Adds `flow` and drops its materialized value (`Builder.add`).
fn add_flow<In: Send + 'static, Out: Send + 'static, M: Send + 'static>(
  b: &mut GraphDsl,
  flow: &Flow<In, Out, M>,
) -> FlowShape<In, Out> {
  let (shape, mat) = flow.graph().add_to(b).unwrap();
  b.discard(mat).unwrap();
  shape
}

/// Adds `sink` and drops its materialized value (`Builder.add`).
fn add_sink<T: Send + 'static, M: Send + 'static>(b: &mut GraphDsl, sink: &Sink<T, M>) -> Inlet<T> {
  let (inlet, mat) = sink.graph().add_to(b).unwrap();
  b.discard(mat).unwrap();
  inlet
}

/// `ZipWith[Int, Int, Int](_ + _)`.
fn add_zip_with_sum(b: &mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>) {
  let zip = b.add(Zip::<i32, i32>::new());
  let sum = add_flow(b, &Flow::from_function(|(left, right): (i32, i32)| left + right));
  b.from(zip.out()).to(sum.inlet()).unwrap();
  (zip.in0(), zip.in1(), sum.outlet())
}

/// Exposes the materialized value as a stream value (`GraphMatValueSpec.scala:76-81`).
fn fold_feedback_source() -> Source<SinkValue<i32>, SinkValue<i32>> {
  Source::from_graph(GraphFragment::new(|b| {
    let (fold, value) = fold_sink().graph().add_to(b)?;
    let numbers = add_source(b, &one_to_ten());
    b.from(numbers).to(fold)?;
    b.materialized_value(value)
  }))
}

/// `GraphMatValueSpec.scala:37-52`.
#[test]
fn expose_the_materialized_value_as_source() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let sub = TestSubscriber::manual_probe();
  let mut b = GraphDsl::new();
  let (fold, value) = fold_sink().graph().add_to(&mut b).unwrap();
  let numbers = add_source(&mut b, &one_to_ten());
  b.from(numbers).to(fold).unwrap();
  let (exposed, value) = b.materialized_value(value).unwrap();
  let flow = add_flow(&mut b, &awaited());
  let probe = add_sink(&mut b, &Sink::from_subscriber(sub.clone()));
  b.from(exposed).via(&flow).unwrap().to(probe).unwrap();

  let r1 = await_result(RunnableGraph::from_graph(b.build(value).unwrap()).run(&mat).unwrap());
  sub.expect_subscription().request(1).unwrap();
  assert_eq!(r1, 55);
  sub.expect_next(r1);
}

/// `GraphMatValueSpec.scala:54-74`.
#[test]
fn expose_the_materialized_value_as_source_multiple_times() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let sub = TestSubscriber::manual_probe();
  let mut b = GraphDsl::new();
  let (fold, value) = fold_sink().graph().add_to(&mut b).unwrap();
  let (in0, in1, sum) = add_zip_with_sum(&mut b);
  let numbers = add_source(&mut b, &one_to_ten());
  b.from(numbers).to(fold).unwrap();
  let (first, value) = b.materialized_value(value).unwrap();
  let (second, value) = b.materialized_value(value).unwrap();
  for (exposed, inlet) in [(first, in0), (second, in1)] {
    let flow = add_flow(&mut b, &awaited());
    b.from(exposed).via(&flow).unwrap().to(inlet).unwrap();
  }
  let probe = add_sink(&mut b, &Sink::from_subscriber(sub.clone()));
  b.from(sum).to(probe).unwrap();

  let r1 = await_result(RunnableGraph::from_graph(b.build(value).unwrap()).run(&mat).unwrap());
  sub.expect_subscription().request(1).unwrap();
  assert_eq!(r1, 55);
  sub.expect_next(r1 * 2);
}

/// `GraphMatValueSpec.scala:83-87`.
#[test]
fn allow_exposing_the_materialized_value_as_port() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let (f1, f2) = fold_feedback_source()
    .via(awaited())
    .via_stage(MapStage::new(|sum: i32| sum + 100))
    .to_mat(head_sink(), Keep::both)
    .run(&mat)
    .unwrap();
  assert_eq!(await_result(f1), 55);
  assert_eq!(await_result(f2), 155);
}

/// `GraphMatValueSpec.scala:89-93`.
#[test]
fn allow_exposing_the_materialized_value_as_port_even_if_wrapped_and_the_final_materialized_value_is_unit() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let no_mat_source: Source<i32, ()> =
    fold_feedback_source().via(awaited()).via_stage(MapStage::new(|sum: i32| sum + 100)).map_materialized_value(|_| ());
  assert_eq!(await_result(no_mat_source.run_with(&head_sink(), &mat).unwrap()), 155);
}

/// Sums `left` and `factor` times `right`, keeping both materialized values.
fn composite<T: Send + 'static, M: Send + 'static>(
  source: &Source<T, M>,
  value: impl Fn() -> Flow<T, i32, NotUsed>,
  factor: i32,
) -> Source<i32, (M, M)> {
  Source::from_graph(GraphFragment::new(|b| {
    let (s1, left) = source.graph().add_to(b)?;
    let (s2, right) = source.graph().add_to(b)?;
    let (in0, in1, sum) = add_zip_with_sum(b);
    let first = add_flow(b, &value());
    let second = add_flow(b, &value().via(Flow::from_function(move |element: i32| element * factor)));
    b.from(s1).via(&first)?.to(in0)?;
    b.from(s2).via(&second)?.to(in1)?;
    Ok((sum, b.combine(left, right, Keep::both)?))
  }))
}

/// `GraphMatValueSpec.scala:95-121`.
#[test]
fn work_properly_with_nesting_and_reusing() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let composite_source1 = composite(&fold_feedback_source(), awaited, 100);
  let composite_source2 = composite(&composite_source1, identity, 10000);

  let (((f1, f2), (f3, f4)), result) = composite_source2.to_mat(head_sink(), Keep::both).run(&mat).unwrap();

  assert_eq!(await_result(result), 55_555_555);
  for value in [f1, f2, f3, f4] {
    assert_eq!(await_result(value), 55);
  }
}

/// `GraphMatValueSpec.scala:123-130`.
#[test]
fn work_also_when_the_module_of_the_source_is_copied() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let fold_flow: Flow<i32, i32, SinkValue<i32>> = Flow::from_graph(GraphFragment::new(|b| {
    let (fold, value) = fold_sink().graph().add_to(b)?;
    let (exposed, value) = b.materialized_value(value)?;
    let mapped = add_flow(b, &awaited());
    let outlet = b.from(exposed).via(&mapped).map(|_| mapped.outlet())?;
    Ok((FlowShape::new(fold, outlet), value))
  }));

  assert_eq!(await_result(one_to_ten().via(fold_flow).run_with(&head_sink(), &mat).unwrap()), 55);
}

/// `GraphMatValueSpec.scala:132-141`.
#[test]
fn work_also_when_the_module_of_the_source_is_copied_and_the_graph_is_extended_before_using_the_mat_val_src() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let fold_flow: Flow<i32, i32, SinkValue<i32>> = Flow::from_graph(GraphFragment::new(|b| {
    let (fold, value) = fold_sink().graph().add_to(b)?;
    let map = add_flow(b, &awaited());
    let (exposed, value) = b.materialized_value(value)?;
    b.from(exposed).to(map.inlet())?;
    Ok((FlowShape::new(fold, map.outlet()), value))
  }));

  assert_eq!(await_result(one_to_ten().via(fold_flow).run_with(&head_sink(), &mat).unwrap()), 55);
}

/// `GraphMatValueSpec.scala:143-157`.
#[test]
fn perform_side_effecting_transformations_even_when_not_used_as_source() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let done = Arc::new(AtomicBool::new(false));
  let flag = done.clone();
  let g: GraphFragment<(), NotUsed> = GraphFragment::new(move |b| {
    let source = add_source(b, &empty().map_materialized_value(move |_| flag.store(true, Ordering::SeqCst)));
    let sink = add_sink(b, &Sink::ignore());
    b.from(source).to(sink)?;
    Ok(((), b.not_used()))
  });
  let mut b = GraphDsl::new();
  let (s, completion) = Sink::ignore().graph().add_to(&mut b).unwrap();
  let ((), unused) = g.add_to(&mut b).unwrap();
  b.discard(unused).unwrap();
  let numbers = add_source(&mut b, &one_to_ten());
  b.from(numbers).to(s).unwrap();

  await_result(RunnableGraph::from_graph(b.build(completion).unwrap()).run(&mat).unwrap());
  assert!(done.load(Ordering::SeqCst));
}

/// `GraphMatValueSpec.scala:159-164`.
#[test]
fn produce_not_used_when_not_importing_materialized_value() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let source: Source<NotUsed> = Source::from_graph(GraphFragment::new(|b| {
    let unused = b.not_used();
    b.materialized_value(unused)
  }));
  assert_eq!(await_result(source.run_with(&seq_sink(), &mat).unwrap()), [NotUsed]);
}

/// `GraphMatValueSpec.scala:166-168`.
#[test]
fn produce_not_used_when_starting_from_flow_via() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let doubled = Flow::from_function(|element: i32| element * 2);
  assert_eq!(empty().via_mat(doubled, Keep::right).to(Sink::ignore()).run(&mat).unwrap(), NotUsed);
}

/// `GraphMatValueSpec.scala:170-177`.
#[test]
fn produce_not_used_when_starting_from_flow_via_with_transformation() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let done = Arc::new(AtomicBool::new(false));
  let flag = done.clone();
  let inner = identity().map_materialized_value(move |_| flag.store(true, Ordering::SeqCst));
  let value = empty().via_mat(identity().via(inner), Keep::right).to(Sink::ignore()).run(&mat).unwrap();
  assert_eq!(value, NotUsed);
  assert!(done.load(Ordering::SeqCst));
}

/// `src ~> flow ~> sink` in a graph that exposes no materialized value.
fn graph_without_materialized_value<M: Send + 'static>(sink: &Sink<i32, M>) -> RunnableGraph<NotUsed> {
  let mut b = GraphDsl::new();
  let s = add_sink(&mut b, sink);
  let src = add_source(&mut b, &Source::from_vec(vec![1, 2, 3]));
  let flow = add_flow(&mut b, &identity());
  b.from(src).via(&flow).unwrap().to(s).unwrap();
  RunnableGraph::from_graph(b.build_closed().unwrap())
}

/// `GraphMatValueSpec.scala:179-196`.
#[test]
fn ignore_materialized_values_for_a_graph_with_no_materialized_values_exposed() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  assert_eq!(graph_without_materialized_value(&Sink::ignore()).run(&mat).unwrap(), NotUsed);
}

/// `GraphMatValueSpec.scala:198-218`.
#[test]
fn ignore_materialized_values_for_a_graph_with_no_materialized_values_exposed_but_keep_side_effects() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let effects = Arc::new(AtomicU32::new(0));
  let seen = effects.clone();
  let sink = Sink::ignore().map_materialized_value(move |_| seen.fetch_add(1, Ordering::SeqCst));
  assert_eq!(graph_without_materialized_value(&sink).run(&mat).unwrap(), NotUsed);
  assert_eq!(effects.load(Ordering::SeqCst), 1);
}

/// `GraphMatValueSpec.scala:220-243`.
#[test]
fn work_with_identity_flow_optimization_even_if_ports_are_wired_in_an_arbitrary_higher_nesting_level() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let subflow: Flow<String, (String, String), NotUsed> = Flow::from_graph(GraphFragment::new(|b| {
    let zip = b.add(Zip::<String, String>::new());
    let bc = b.add(Broadcast::<String>::new(2, false).unwrap());
    b.from(bc.out(0)).to(zip.in0())?;
    b.from(bc.out(1)).to(zip.in1())?;
    Ok((FlowShape::new(bc.inlet(), zip.out()), b.not_used()))
  }))
  .named("nestedFlow");
  let nest = (0..4).fold(subflow, |inner, _| Flow::from_graph(GraphFlow::identity()).via(inner));

  let value = Source::from_vec(vec![String::new()]).via(nest).to(Sink::ignore()).run(&mat).unwrap();
  assert_eq!(value, NotUsed);
}

/// `GraphMatValueSpec.scala:245-256`.
#[test]
fn not_ignore_materialized_value_of_identity_flow_which_is_optimized_away() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let both = Source::single(1).via_mat(identity(), Keep::both).to(Sink::ignore()).run(&mat).unwrap();
  assert_eq!(both, (NotUsed, NotUsed));

  let m3 = Source::<i32, _>::maybe().via_mat(identity(), Keep::left).to(Sink::ignore()).run(&mat).unwrap();
  assert!(m3.try_success(None));

  let m4 = Source::single(1).via_mat(identity(), Keep::right).to(Sink::ignore()).run(&mat).unwrap();
  assert_eq!(m4, NotUsed);
}

/// `GraphMatValueSpec.scala:258-275`.
#[test]
fn build_more_complicated_graph_with_flows_optimized_for_identity_flows() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let source = Source::single(1).via_mat(identity(), Keep::both);
  let flow1 = Flow::from_sink_and_source_mat(Sink::<i32, _>::ignore(), source, Keep::both);
  let (m_a, values) = Source::single(8).via_mat(flow1, Keep::right).to(Sink::ignore()).run(&mat).unwrap();
  await_result(m_a);
  assert_eq!(values, (NotUsed, NotUsed));

  let source = Source::<i32, _>::maybe().via_mat(identity(), Keep::left);
  let flow2 = Flow::from_sink_and_source_mat(Sink::<i32, _>::ignore(), source, Keep::both);
  let (m_b, m3) = Source::single(8).via_mat(flow2, Keep::right).to(Sink::ignore()).run(&mat).unwrap();
  await_result(m_b);
  assert!(m3.try_success(None));

  let source = Source::single(1).via_mat(identity(), Keep::right);
  let flow3 = Flow::from_sink_and_source_mat(Sink::<i32, _>::ignore(), source, Keep::both);
  let (m_c, m4) = Source::single(8).via_mat(flow3, Keep::right).to(Sink::ignore()).run(&mat).unwrap();
  await_result(m_c);
  assert_eq!(m4, NotUsed);
}

/// `GraphMatValueSpec.scala:277-294`.
#[test]
fn provide_a_new_materialized_value_for_each_materialization() {
  let (_system, mat) = started_system_with_dispatchers("GraphMatValueSpec", &[]);
  let mat_gen = AtomicI32::new(0);
  let source = empty().map_materialized_value(move |_| mat_gen.fetch_add(1, Ordering::SeqCst) + 1);
  let graph: Source<i32, i32> = Source::from_graph(GraphFragment::new(|b| {
    let (s, value) = source.graph().add_to(b)?;
    let merge = b.add(Merge::<i32>::new(2, false).unwrap());
    b.from(s).to_fan_in(&merge)?;
    let (exposed, value) = b.materialized_value(value)?;
    b.from(exposed).to_fan_in(&merge)?;
    Ok((merge.outlet(), value))
  }));

  assert_eq!(await_result(graph.run_with(&head_sink(), &mat).unwrap()), 1);
  assert_eq!(await_result(graph.run_with(&head_sink(), &mat).unwrap()), 2);
}

#[test]
fn transform_side_effect_runs_even_when_result_is_discarded() {
  let (_system, mat) = started_system("GraphMatValueSpec");
  let side_effect = Arc::new(AtomicU32::new(0));
  let se = side_effect.clone();

  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 1, idle_stage(1u32));
  b.transform_mat(move |v| {
    se.fetch_add(1, Ordering::SeqCst);
    Ok(v)
  });
  b.push_atomic(2, 1, 0, idle_stage(2u32));
  b.add_keep_none();
  b.complete().unwrap();

  let t = b.build_traversal().unwrap();
  assert_eq!(mat.materialize_traversal(&t).unwrap().downcast::<NotUsed>().unwrap(), NotUsed);
  assert_eq!(side_effect.load(Ordering::SeqCst), 1);
}

#[test]
fn reusable_traversal_materializes_independent_values() {
  let (_system, mat) = started_system("GraphMatValueSpec");
  let seq = Arc::new(AtomicU32::new(0));
  let s = seq;

  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, move |ins, outs, _| {
    Ok((StageLogic::new(ins, outs), MatValue::new(s.fetch_add(1, Ordering::SeqCst) + 1)))
  });
  b.complete().unwrap();
  let t = b.build_traversal().unwrap();

  assert_eq!(mat.materialize_traversal(&t).unwrap().downcast::<u32>().unwrap(), 1);
  assert_eq!(mat.materialize_traversal(&t).unwrap().downcast::<u32>().unwrap(), 2);
}

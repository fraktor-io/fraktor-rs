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

//! Port of Apache Pekko v2.0.0 `stream-tests/.../scaladsl/SinkSpec.scala` (46 of 46 cases).

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
  thread::sleep,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::{AsyncBoundaryAttribute, Attributes, NameAttribute},
  dsl::{Flow, Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::{
    junction::{Balance, Broadcast, Partition},
    GraphFragment,
  },
  operators::basic_sources_sinks::SinkValue,
  shape::UniformFanOutShape,
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSink, TestSubscriber};

use super::{
  stage_blueprint::{await_result, await_some, await_some_within},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

fn broadcast_strategy<T: Clone + Send + 'static>(n: usize) -> GraphFragment<UniformFanOutShape<T>, NotUsed> {
  GraphFragment::from_stage(Broadcast::new(n, false).expect("valid broadcast fan-out"))
}

fn balance_strategy<T: Send + 'static>(n: usize) -> GraphFragment<UniformFanOutShape<T>, NotUsed> {
  GraphFragment::from_stage(Balance::new(n, false).expect("valid balance fan-out"))
}

/// The `Future[Int]` that a test makes out of the materialized values of the combined sinks.
type FutureSum = Pin<Box<dyn Future<Output = Result<i32, StreamError>> + Send>>;

/// `Future.reduceLeft(futures)(_ + _)`, which fails with the first future that fails.
fn sum_of(results: impl IntoIterator<Item = SinkValue<i32>, IntoIter: Send + 'static>) -> FutureSum {
  let results = results.into_iter();
  Box::pin(async move {
    let mut sum = 0;
    for result in results {
      sum += result.await?;
    }
    Ok(sum)
  })
}

/// `result.futureValue`.
fn future_value(mut result: FutureSum) -> i32 {
  let mut context = Context::from_waker(Waker::noop());
  let sum = await_some("the combined value", || match result.as_mut().poll(&mut context) {
    | Poll::Ready(sum) => Some(sum),
    | Poll::Pending => None,
  });
  sum.expect("the combined sinks succeed")
}

fn filter_eq(target: i32) -> Flow<i32, i32, NotUsed> {
  Flow::from_function(|element: i32| element).filter(move |&element| element == target)
}

fn assert_three_filtered_probes(probes: &[Arc<TestSubscriber<i32>>]) {
  let subscriptions: Vec<_> = probes.iter().map(|probe| probe.expect_subscription()).collect();
  for sub in &subscriptions {
    sub.request(3).expect("request");
  }
  for (idx, probe) in probes.iter().enumerate() {
    probe.expect_next(i32::try_from(idx).expect("index fits i32"));
  }
  for probe in probes {
    probe.expect_complete();
  }
}

/// `SinkSpec.scala:35-49`: "A Sink must be composable without importing modules".
#[test]
fn be_composable_without_importing_modules() {
  let mat = StreamSystem::start();
  let probes: Vec<_> = (0..3).map(|_| TestSubscriber::<i32>::manual_probe()).collect();
  let graph_probes = probes.clone();
  let sink = Sink::from_graph(GraphFragment::new(move |b| {
    let bcast = b.add(Broadcast::<i32>::new(3, false).expect("3 outputs"));
    for (idx, probe) in graph_probes.iter().enumerate() {
      let (filter, filter_mat) = filter_eq(i32::try_from(idx).expect("idx")).graph().add_to(b)?;
      b.discard(filter_mat)?;
      let (inlet, sink_mat) = Sink::from_subscriber(probe.clone()).graph().add_to(b)?;
      b.discard(sink_mat)?;
      b.connect(bcast.out(idx), filter.inlet())?;
      b.connect(filter.outlet(), inlet)?;
    }
    Ok((bcast.inlet(), b.not_used()))
  }));
  Source::from_vec(vec![0, 1, 2]).run_with(&sink, &mat).expect("the stream runs");
  assert_three_filtered_probes(&probes);
}

/// `SinkSpec.scala:51-66`: "A Sink must be composable with importing 1 module".
#[test]
fn be_composable_with_importing_1_module() {
  let mat = StreamSystem::start();
  let probes: Vec<_> = (0..3).map(|_| TestSubscriber::<i32>::manual_probe()).collect();
  let imported0 = Sink::from_subscriber(probes[0].clone());
  let graph_probes = probes.clone();
  let sink = Sink::from_graph(GraphFragment::new(move |b| {
    let (s0, m0) = imported0.graph().add_to(b)?;
    let bcast = b.add(Broadcast::<i32>::new(3, false).expect("3 outputs"));
    let (f0, fm0) = filter_eq(0).graph().add_to(b)?;
    b.discard(fm0)?;
    b.connect(bcast.out(0), f0.inlet())?;
    b.connect(f0.outlet(), s0)?;
    for (idx, probe) in graph_probes.iter().enumerate().skip(1) {
      let (filter, filter_mat) = filter_eq(i32::try_from(idx).expect("idx")).graph().add_to(b)?;
      b.discard(filter_mat)?;
      let (inlet, sink_mat) = Sink::from_subscriber(probe.clone()).graph().add_to(b)?;
      b.discard(sink_mat)?;
      b.connect(bcast.out(idx), filter.inlet())?;
      b.connect(filter.outlet(), inlet)?;
    }
    Ok((bcast.inlet(), m0))
  }));
  Source::from_vec(vec![0, 1, 2]).run_with(&sink, &mat).expect("the stream runs");
  assert_three_filtered_probes(&probes);
}

/// `SinkSpec.scala:68-88`: "A Sink must be composable with importing 2 modules".
#[test]
fn be_composable_with_importing_2_modules() {
  let mat = StreamSystem::start();
  let probes: Vec<_> = (0..3).map(|_| TestSubscriber::<i32>::manual_probe()).collect();
  let imported0 = Sink::from_subscriber(probes[0].clone());
  let imported1 = Sink::from_subscriber(probes[1].clone());
  let probe2 = probes[2].clone();
  let sink = Sink::from_graph(GraphFragment::new(move |b| {
    let (s0, m0) = imported0.graph().add_to(b)?;
    let (s1, m1) = imported1.graph().add_to(b)?;
    let bcast = b.add(Broadcast::<i32>::new(3, false).expect("3 outputs"));
    let (f0, fm0) = filter_eq(0).graph().add_to(b)?;
    b.discard(fm0)?;
    let (f1, fm1) = filter_eq(1).graph().add_to(b)?;
    b.discard(fm1)?;
    let (f2, fm2) = filter_eq(2).graph().add_to(b)?;
    b.discard(fm2)?;
    let (s2, m2) = Sink::from_subscriber(probe2.clone()).graph().add_to(b)?;
    b.discard(m2)?;
    b.connect(bcast.out(0), f0.inlet())?;
    b.connect(f0.outlet(), s0)?;
    b.connect(bcast.out(1), f1.inlet())?;
    b.connect(f1.outlet(), s1)?;
    b.connect(bcast.out(2), f2.inlet())?;
    b.connect(f2.outlet(), s2)?;
    let both = b.combine(m0, m1, |a, c| vec![a, c])?;
    Ok((bcast.inlet(), both))
  }));
  let mats = Source::from_vec(vec![0, 1, 2]).run_with(&sink, &mat).expect("the stream runs");
  assert_eq!(mats.len(), 2);
  assert_three_filtered_probes(&probes);
}

/// `SinkSpec.scala:90-111`: "A Sink must be composable with importing 3 modules".
#[test]
fn be_composable_with_importing_3_modules() {
  let mat = StreamSystem::start();
  let probes: Vec<_> = (0..3).map(|_| TestSubscriber::<i32>::manual_probe()).collect();
  let imported0 = Sink::from_subscriber(probes[0].clone());
  let imported1 = Sink::from_subscriber(probes[1].clone());
  let imported2 = Sink::from_subscriber(probes[2].clone());
  let sink = Sink::from_graph(GraphFragment::new(move |b| {
    let (s0, m0) = imported0.graph().add_to(b)?;
    let (s1, m1) = imported1.graph().add_to(b)?;
    let (s2, m2) = imported2.graph().add_to(b)?;
    let bcast = b.add(Broadcast::<i32>::new(3, false).expect("3 outputs"));
    for (idx, target) in [s0, s1, s2].into_iter().enumerate() {
      let (filter, filter_mat) = filter_eq(i32::try_from(idx).expect("idx")).graph().add_to(b)?;
      b.discard(filter_mat)?;
      b.connect(bcast.out(idx), filter.inlet())?;
      b.connect(filter.outlet(), target)?;
    }
    let first_two = b.combine(m0, m1, |a, c| vec![a, c])?;
    let all_three = b.combine(first_two, m2, |mut acc, c| {
      acc.push(c);
      acc
    })?;
    Ok((bcast.inlet(), all_three))
  }));
  let mats = Source::from_vec(vec![0, 1, 2]).run_with(&sink, &mat).expect("the stream runs");
  assert_eq!(mats.len(), 3);
  assert_three_filtered_probes(&probes);
}

/// `SinkSpec.scala:113-135`: "A Sink must combine to many outputs with simplified API".
#[test]
fn combine_to_many_outputs_with_simplified_api() {
  let mat = StreamSystem::start();
  let probes: Vec<_> = (0..3).map(|_| TestSubscriber::<i32>::manual_probe()).collect();
  let sink = Sink::combine_many(
    Sink::from_subscriber(probes[0].clone()),
    Sink::from_subscriber(probes[1].clone()),
    vec![Sink::from_subscriber(probes[2].clone())],
    broadcast_strategy,
  );
  Source::from_vec(vec![0, 1, 2]).run_with(&sink, &mat).expect("the stream runs");

  let subscriptions: Vec<_> = probes.iter().map(|probe| probe.expect_subscription()).collect();
  for sub in &subscriptions {
    sub.request(1).expect("request 1");
  }
  for probe in &probes {
    probe.expect_next(0);
  }
  for sub in &subscriptions {
    sub.request(2).expect("request 2");
  }
  for probe in &probes {
    probe.expect_next_n_elements([1, 2]);
    probe.expect_complete();
  }
}

/// `SinkSpec.scala:143-155`: "A Sink must combine many sinks to one".
#[test]
fn combine_many_sinks_to_one() {
  let mat = StreamSystem::start();
  let source = Source::from_vec(vec![0, 1, 2, 3, 4, 5]);
  let sink = Sink::combine(
    vec![
      Sink::reduce(|a: &mut i32, b: i32| *a += b),
      Sink::reduce(|a: &mut i32, b: i32| *a += b),
      Sink::reduce(|a: &mut i32, b: i32| *a += b),
    ],
    broadcast_strategy,
  )
  .map_materialized_value(sum_of);
  let result = source.run_with(&sink, &mat).expect("the stream runs");
  assert_eq!(future_value(result), 45);
}

/// `SinkSpec.scala:157-169`: "A Sink must combine two sinks with combineMat".
#[test]
fn combine_two_sinks_with_combine_mat() {
  let mat = StreamSystem::start();
  let result = Source::from_vec(vec![0, 1, 2, 3, 4, 5])
    .to_mat(
      Sink::combine_mat(
        Sink::reduce(|a: &mut i32, b: i32| *a += b),
        Sink::reduce(|a: &mut i32, b: i32| *a += b),
        broadcast_strategy,
        |f1, f2| sum_of([f1, f2]),
      ),
      Keep::right,
    )
    .run(&mat)
    .expect("the stream runs");
  assert_eq!(future_value(result), 30);
}

/// `SinkSpec.scala:165-186`: "A Sink must combine to two sinks with simplified API".
#[test]
fn combine_to_two_sinks_with_simplified_api() {
  let mat = StreamSystem::start();
  let probes: Vec<_> = (0..2).map(|_| TestSubscriber::<i32>::manual_probe()).collect();
  let sink = Sink::combine_many(
    Sink::from_subscriber(probes[0].clone()),
    Sink::from_subscriber(probes[1].clone()),
    Vec::new(),
    broadcast_strategy,
  );
  Source::from_vec(vec![0, 1, 2]).run_with(&sink, &mat).expect("the stream runs");

  let subscriptions: Vec<_> = probes.iter().map(|probe| probe.expect_subscription()).collect();
  for sub in &subscriptions {
    sub.request(1).expect("request 1");
  }
  for probe in &probes {
    probe.expect_next(0);
  }
  for sub in &subscriptions {
    sub.request(2).expect("request 2");
  }
  for probe in &probes {
    probe.expect_next_n_elements([1, 2]);
    probe.expect_complete();
  }
}

/// `SinkSpec.scala:191-197`: "A Sink must combine single sink with Broadcast should work (type-preserving bypass)".
#[test]
fn combine_single_sink_with_broadcast_should_work() {
  let mat = StreamSystem::start();
  let results = Source::from_vec(vec![1, 2, 3])
    .run_with(
      &Sink::combine(vec![Sink::seq()], |n| {
        let strategy = broadcast_strategy(n);
        assert!(strategy.is_type_preserving_fan_out(), "Broadcast must be type-preserving");
        strategy
      }),
      &mat,
    )
    .expect("the stream runs");
  let collected: Vec<Vec<i32>> = results.iter().map(await_result).collect();
  assert_eq!(collected, vec![vec![1, 2, 3]]);
}

/// `SinkSpec.scala:199-205`: "A Sink must combine single sink with Balance should work (type-preserving bypass)".
#[test]
fn combine_single_sink_with_balance_should_work() {
  let mat = StreamSystem::start();
  let results = Source::from_vec(vec![1, 2, 3])
    .run_with(
      &Sink::combine(vec![Sink::seq()], |n| {
        let strategy = balance_strategy(n);
        assert!(strategy.is_type_preserving_fan_out(), "Balance must be type-preserving");
        strategy
      }),
      &mat,
    )
    .expect("the stream runs");
  let collected: Vec<Vec<i32>> = results.iter().map(await_result).collect();
  assert_eq!(collected, vec![vec![1, 2, 3]]);
}

/// `SinkSpec.scala:214-222`: "A Sink must combine single sink with Partition should route through strategy".
///
/// Records what the partitioner sees: the collected elements are the same when the strategy is bypassed.
#[test]
fn combine_single_sink_with_partition_should_route_through_strategy() {
  let mat = StreamSystem::start();
  let partitioned = Arc::new(Mutex::new(Vec::new()));
  let seen = partitioned.clone();
  let results = Source::from_vec(vec![1, 2, 3])
    .run_with(
      &Sink::combine(vec![Sink::seq()], |n| {
        let partitioner = move |element: &i32| {
          seen.lock().expect("partitioned elements").push(*element);
          0
        };
        let strategy = GraphFragment::from_stage(Partition::new(n, partitioner).expect("partition"));
        assert!(!strategy.is_type_preserving_fan_out(), "Partition must not be type-preserving");
        strategy
      }),
      &mat,
    )
    .expect("the stream runs");
  let collected: Vec<Vec<i32>> = results.iter().map(await_result).collect();
  assert_eq!(collected, vec![vec![1, 2, 3]]);
  assert_eq!(*partitioned.lock().expect("partitioned elements"), vec![1, 2, 3], "the partitioner runs on each element");
}

/// `SinkSpec.scala:217-224`: "A Sink must combine single sink with wrapped Broadcast (.named) should still work".
#[test]
fn combine_single_sink_with_wrapped_broadcast_named_should_still_work() {
  let mat = StreamSystem::start();
  let results = Source::from_vec(vec![1, 2, 3])
    .run_with(
      &Sink::combine(vec![Sink::seq()], |n| {
        let strategy = broadcast_strategy(n).named("myBroadcast");
        assert!(!strategy.is_type_preserving_fan_out(), "wrapped Broadcast loses TypePreservingFanOut");
        strategy
      }),
      &mat,
    )
    .expect("the stream runs");
  let collected: Vec<Vec<i32>> = results.iter().map(await_result).collect();
  assert_eq!(collected, vec![vec![1, 2, 3]]);
}

/// `SinkSpec.scala:226-234`: "A Sink must suitably override attribute handling methods".
#[test]
fn suitably_override_attribute_handling_methods() {
  let s: Sink<i32, SinkValue<i32>> = Sink::head().async_boundary().add_attributes(Attributes::none()).named("name");
  let names: Vec<&str> = s.attributes().filtered::<NameAttribute>().into_iter().map(NameAttribute::name).collect();
  assert_eq!(names, vec!["name", "headSink"]);
  assert_eq!(s.attributes().get_first::<AsyncBoundaryAttribute>(), Some(&AsyncBoundaryAttribute));
}

/// `SinkSpec.scala:236-241`: "A Sink must given one attribute of a class get it as first with default value".
#[test]
fn given_one_attribute_get_first_with_default() {
  let s: Sink<i32, SinkValue<i32>> = Sink::head().async_boundary().add_attributes(Attributes::none()).named("name");
  let names: Vec<&str> = s.attributes().filtered::<NameAttribute>().into_iter().map(NameAttribute::name).collect();
  assert_eq!(names, vec!["name", "headSink"]);
}

/// `SinkSpec.scala:243-248`: "A Sink must given one attribute of a class get it as last with default value".
#[test]
fn given_one_attribute_get_last_with_default() {
  let s: Sink<i32, SinkValue<i32>> = Sink::head().async_boundary().add_attributes(Attributes::none()).named("name");
  let default = NameAttribute::new("default");
  assert_eq!(s.attributes().get::<NameAttribute>().unwrap_or(&default).name(), "name");
}

/// `SinkSpec.scala:250-257`: "A Sink must given no attributes get first attribute with default value".
#[test]
fn given_no_attributes_get_first_returns_default() {
  let s: Sink<i32, SinkValue<i32>> = Sink::head().with_attributes(Attributes::none()).async_boundary();
  let default = NameAttribute::new("default");
  assert_eq!(s.attributes().get_first::<NameAttribute>().unwrap_or(&default).name(), "default");
}

/// `SinkSpec.scala:259-264`: "A Sink must given no attributes get last attribute with default value".
#[test]
fn given_no_attributes_get_last_returns_default() {
  let s: Sink<i32, SinkValue<i32>> = Sink::head().with_attributes(Attributes::none()).async_boundary();
  let default = NameAttribute::new("default");
  assert_eq!(s.attributes().get::<NameAttribute>().unwrap_or(&default).name(), "default");
}

/// `SinkSpec.scala:266-272`: "A Sink must given multiple attributes get first attribute".
#[test]
fn given_multiple_attributes_get_first_returns_first() {
  let s: Sink<i32, SinkValue<i32>> =
    Sink::head().with_attributes(Attributes::none()).async_boundary().named("name").named("another_name");
  let default = NameAttribute::new("default");
  assert_eq!(s.attributes().get_first::<NameAttribute>().unwrap_or(&default).name(), "name");
}

/// `SinkSpec.scala:274-279`: "A Sink must given multiple attributes get last attribute".
#[test]
fn given_multiple_attributes_get_last_returns_last() {
  let s: Sink<i32, SinkValue<i32>> =
    Sink::head().async_boundary().add_attributes(Attributes::none()).named("name").named("another_name");
  let default = NameAttribute::new("default");
  assert_eq!(s.attributes().get::<NameAttribute>().unwrap_or(&default).name(), "another_name");
}

/// `SinkSpec.scala:281-283`: "A Sink must support contramap".
#[test]
fn support_contramap() {
  let mat = StreamSystem::start();
  let result = Source::from_vec((0..=9).collect())
    .to_mat(Sink::seq().contramap(|x: i32| x + 1), Keep::right)
    .run(&mat)
    .expect("the stream runs");
  assert_eq!(await_result(&result), (1..=10).collect::<Vec<_>>());
}

/// `SinkSpec.scala:288-297`: "The ignore sink should fail its materialized value on abrupt materializer termination".
#[test]
fn ignore_sink_fail_materialized_value_on_abrupt_materializer_termination() {
  let mat = StreamSystem::start();
  let mat_val = Source::<i32, _>::maybe().run_with(&Sink::ignore(), &mat).expect("the stream runs");
  mat.shutdown();
  let error = await_some("ignore abrupt termination", || mat_val.value()).expect_err("must fail");
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "unexpected error: {error}");
}

/// `SinkSpec.scala:302-308`: "The never sink should always backpressure".
#[test]
fn never_sink_always_backpressure() {
  let mat = StreamSystem::start();
  let source = TestPublisher::<i32>::probe();
  let done = Source::from_publisher(source.clone()).run_with(&Sink::never(), &mat).expect("the stream runs");
  source.expect_subscription();
  source.expect_request();
  source.send_complete();
  await_some_within(Duration::from_millis(100), "never sink done", || done.value()).expect("must complete");
}

/// `SinkSpec.scala:310-318`: "The never sink should fail with upstream failure".
#[test]
fn never_sink_can_fail_with_upstream_failure() {
  let mat = StreamSystem::start();
  let source = TestPublisher::<i32>::probe();
  let done = Source::from_publisher(source.clone()).run_with(&Sink::never(), &mat).expect("the stream runs");
  source.expect_subscription();
  source.expect_request();
  source.send_error(StreamError::from_message("Oops"));
  let error =
    await_some_within(Duration::from_millis(100), "never sink error", || done.value()).expect_err("must fail");
  assert!(error.to_string().contains("Oops"), "unexpected error: {error}");
}

/// `SinkSpec.scala:320-326`: "The never sink should fail its materialized value on abrupt materializer termination".
#[test]
fn never_sink_fail_materialized_value_on_abrupt_materializer_termination() {
  let mat = StreamSystem::start();
  let mat_val = Source::single(1).run_with(&Sink::never(), &mat).expect("the stream runs");
  mat.shutdown();
  let error = await_some("never abrupt termination", || mat_val.value()).expect_err("must fail");
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "unexpected error: {error}");
}

/// `SinkSpec.scala:330-339`: "The reduce sink must sum up 1 to 10 correctly".
#[test]
fn reduce_sink_sum_up_1_to_10_correctly() {
  let mat = StreamSystem::start();
  let source = Source::from_vec((1..=10).collect());
  let result = source.run_with(&Sink::reduce(|a: &mut i32, b: i32| *a += b), &mat).expect("the stream runs");
  assert_eq!(await_result(&result), (1..=10).sum::<i32>());
}

/// `SinkSpec.scala:343-355`: "The seq sink must collect the streamed elements into a sequence".
#[test]
fn seq_sink_collect_streamed_elements_into_sequence() {
  let mat = StreamSystem::start();
  let source = Source::from_vec(vec![1, 2, 3]);
  let result = source.run_with(&Sink::seq(), &mat).expect("the stream runs");
  assert_eq!(await_result(&result), vec![1, 2, 3]);
}

/// `SinkSpec.scala:359-368`: "The count sink must count the number of elements in the stream".
#[test]
fn count_sink_count_number_of_elements_in_stream() {
  let mat = StreamSystem::start();
  let source = Source::from_vec((1..=10).collect());
  let result = source.run_with(&Sink::count(), &mat).expect("the stream runs");
  assert_eq!(await_result(&result), 10);
}

/// `SinkSpec.scala:372-385`: "The foreach sink must illustrate println".
#[test]
fn foreach_sink_illustrate_println() {
  let mat = StreamSystem::start();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let recorded = seen.clone();
  let sink = Sink::foreach(move |elem: i32| recorded.lock().expect("seen lock").push(elem));
  let done = Source::from_vec((1..=4).collect()).run_with(&sink, &mat).expect("the stream runs");
  await_some_within(Duration::from_millis(100), "foreach done", || done.value()).expect("must complete");
  assert_eq!(*seen.lock().expect("seen lock"), vec![1, 2, 3, 4]);
}

/// `SinkSpec.scala:390-394`: "The forall sink must complete with true when all elements match".
#[test]
fn forall_sink_completes_with_true_when_all_elements_match() {
  let mat = StreamSystem::start();
  let result = Source::from_vec((1..=4).collect()).run_with(&Sink::forall(|x| x > 0), &mat).expect("the stream runs");
  assert!(await_result(&result));
}

/// `SinkSpec.scala:396-400`: "The forall sink must complete with false when any element does not match".
#[test]
fn forall_sink_completes_with_false_when_any_element_does_not_match() {
  let mat = StreamSystem::start();
  let result = Source::from_vec((1..=4).collect()).run_with(&Sink::forall(|x| x > 2), &mat).expect("the stream runs");
  assert!(!await_result(&result));
}

/// `SinkSpec.scala:402-406`: "The forall sink must complete with true if the stream is empty".
#[test]
fn forall_sink_completes_with_true_if_stream_is_empty() {
  let mat = StreamSystem::start();
  let result = Source::<i32>::empty().run_with(&Sink::forall(|x| x > 2), &mat).expect("the stream runs");
  assert!(await_result(&result));
}

/// `SinkSpec.scala:408-412`: "The forall sink must complete with Failure if the stream failed".
#[test]
fn forall_sink_completes_with_failure_if_stream_failed() {
  let mat = StreamSystem::start();
  let result = Source::<i32>::failed(StreamError::from_message("Oops"))
    .run_with(&Sink::forall(|x| x > 2), &mat)
    .expect("the stream runs");
  let error = await_some("forall failure", || result.value()).expect_err("must fail");
  assert!(error.to_string().contains("Oops"), "unexpected error: {error}");
}

/// `SinkSpec.scala:414-426`: "The forall sink must complete with true with restart strategy".
#[test]
fn forall_sink_completes_with_true_with_restart_strategy() {
  let mat = StreamSystem::start();
  let sink = Sink::forall(|elem: i32| {
    assert_ne!(elem, 2, "Oops");
    elem > 0
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  let result = Source::from_vec(vec![1, 2]).run_with(&sink, &mat).expect("the stream runs");
  assert!(await_result(&result));
}

/// `SinkSpec.scala:432-436`: "The none sink must complete with true when all elements do not match".
#[test]
fn none_sink_completes_with_true_when_all_elements_not_match() {
  let mat = StreamSystem::start();
  let result = Source::from_vec((1..=4).collect()).run_with(&Sink::none(|x| x < 0), &mat).expect("the stream runs");
  assert!(await_result(&result));
}

/// `SinkSpec.scala:438-442`: "The none sink must complete with false when any element matches".
#[test]
fn none_sink_completes_with_false_when_any_element_matches() {
  let mat = StreamSystem::start();
  let result = Source::from_vec((1..=4).collect()).run_with(&Sink::none(|x| x > 2), &mat).expect("the stream runs");
  assert!(!await_result(&result));
}

/// `SinkSpec.scala:444-448`: "The none sink must complete with true if the stream is empty".
#[test]
fn none_sink_completes_with_true_if_stream_is_empty() {
  let mat = StreamSystem::start();
  let result = Source::<i32>::empty().run_with(&Sink::none(|x| x > 2), &mat).expect("the stream runs");
  assert!(await_result(&result));
}

/// `SinkSpec.scala:450-454`: "The none sink must complete with Failure if the stream failed".
#[test]
fn none_sink_completes_with_failure_if_stream_failed() {
  let mat = StreamSystem::start();
  let result = Source::<i32>::failed(StreamError::from_message("Oops"))
    .run_with(&Sink::none(|x| x > 2), &mat)
    .expect("the stream runs");
  let error = await_some("none failure", || result.value()).expect_err("must fail");
  assert!(error.to_string().contains("Oops"), "unexpected error: {error}");
}

/// `SinkSpec.scala:456-468`: "The none sink must complete with false with restart strategy".
#[test]
fn none_sink_completes_with_false_with_restart_strategy() {
  let mat = StreamSystem::start();
  let sink = Sink::none(|elem: i32| {
    assert_ne!(elem, 2, "Oops");
    elem > 1
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  let result = Source::from_vec(vec![1, 2, 3]).run_with(&sink, &mat).expect("the stream runs");
  assert!(!await_result(&result));
}

/// `SinkSpec.scala:473-477`: "The exists sink must complete with false when no element matches".
#[test]
fn exists_sink_completes_with_false_when_no_element_matches() {
  let mat = StreamSystem::start();
  let result = Source::from_vec((1..=4).collect()).run_with(&Sink::exists(|x| x > 5), &mat).expect("the stream runs");
  assert!(!await_result(&result));
}

/// `SinkSpec.scala:479-483`: "The exists sink must complete with true when any element matches".
#[test]
fn exists_sink_completes_with_true_when_any_element_matches() {
  let mat = StreamSystem::start();
  let result = Source::from_vec((1..=4).collect()).run_with(&Sink::exists(|x| x > 2), &mat).expect("the stream runs");
  assert!(await_result(&result));
}

/// `SinkSpec.scala:485-489`: "The exists sink must complete with false if the stream is empty".
#[test]
fn exists_sink_completes_with_false_if_stream_is_empty() {
  let mat = StreamSystem::start();
  let result = Source::<i32>::empty().run_with(&Sink::exists(|x| x > 2), &mat).expect("the stream runs");
  assert!(!await_result(&result));
}

/// `SinkSpec.scala:491-495`: "The exists sink must complete with Failure if the stream failed".
#[test]
fn exists_sink_completes_with_failure_if_stream_failed() {
  let mat = StreamSystem::start();
  let result = Source::<i32>::failed(StreamError::from_message("Oops"))
    .run_with(&Sink::exists(|x| x > 2), &mat)
    .expect("the stream runs");
  let error = await_some("exists failure", || result.value()).expect_err("must fail");
  assert!(error.to_string().contains("Oops"), "unexpected error: {error}");
}

/// `SinkSpec.scala:497-509`: "The exists sink must complete with false with restart strategy".
#[test]
fn exists_sink_completes_with_false_with_restart_strategy() {
  let mat = StreamSystem::start();
  let sink = Sink::exists(|elem: i32| {
    assert_ne!(elem, 2, "Oops");
    elem > 1
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  let result = Source::from_vec(vec![1, 2]).run_with(&sink, &mat).expect("the stream runs");
  assert!(!await_result(&result));
}

/// `SinkSpec.scala:514-527`: "Sink pre-materialization must materialize the sink and wrap its exposed publisher in a Source".
#[test]
fn pre_materialize_sink_and_wrap_exposed_publisher_in_source() {
  let mat = StreamSystem::start();
  let publisher_sink = Sink::<String, _>::as_publisher(false);
  let (mat_pub, sink) = publisher_sink.pre_materialize(&mat).expect("pre_materialize");

  let probe = Source::from_publisher(mat_pub).run_with(&TestSink::probe(), &mat).expect("the stream runs");
  sleep(dilated(Duration::from_millis(100)));
  probe.expect_no_message();

  Source::single(String::from("hello")).run_with(&sink, &mat).expect("the stream runs");

  probe.expect_subscription();
  probe.request(1);
  probe.expect_next(String::from("hello"));
  probe.expect_complete();
}

/// `SinkSpec.scala:528-545`: "Sink pre-materialization must materialize the sink and wrap its exposed
/// publisher(fanout) in a Source twice".
#[test]
fn pre_materialize_sink_and_wrap_exposed_fanout_publisher_in_source_twice() {
  let mat = StreamSystem::start();
  let publisher_sink = Sink::<String, _>::as_publisher(true);
  let (mat_pub, sink) = publisher_sink.pre_materialize(&mat).expect("pre_materialize");

  let probe1 = Source::from_publisher(mat_pub.clone()).run_with(&TestSink::probe(), &mat).expect("stream 1 runs");
  let probe2 = Source::from_publisher(mat_pub).run_with(&TestSink::probe(), &mat).expect("stream 2 runs");

  Source::single(String::from("hello")).run_with(&sink, &mat).expect("upstream runs");

  for probe in [probe1, probe2] {
    probe.expect_subscription();
    probe.request(1);
    probe.expect_next(String::from("hello"));
    probe.expect_complete();
  }
}

/// `SinkSpec.scala:546-562`: "Sink pre-materialization must fail second materialization when not fanout".
#[test]
fn pre_materialize_sink_not_fanout_should_fail_second_materialization() {
  let mat = StreamSystem::start();
  let publisher_sink = Sink::<String, _>::as_publisher(false);
  let (mat_pub, sink) = publisher_sink.pre_materialize(&mat).expect("pre_materialize");

  let probe1 = Source::from_publisher(mat_pub.clone()).run_with(&TestSink::probe(), &mat).expect("stream 1 runs");
  let probe2 = Source::from_publisher(mat_pub).run_with(&TestSink::probe(), &mat).expect("stream 2 runs");

  Source::single(String::from("hello")).run_with(&sink, &mat).expect("upstream runs");

  probe1.expect_subscription();
  probe1.request(1);
  probe1.expect_next(String::from("hello"));
  probe1.expect_complete();

  probe2.expect_subscription();
  let error = probe2.expect_error();
  assert!(error.to_string().contains("only supports one subscriber"), "unexpected error: {error}");
}

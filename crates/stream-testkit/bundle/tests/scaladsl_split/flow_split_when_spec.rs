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

//! Port of `stream-tests/.../scaladsl/FlowSplitWhenSpec.scala` (Pekko v2.0.0).
//!
//! Three of its 13 cases are missing. `FlowSplitWhenSpec.scala:376-387` needs `Source.asSubscriber`
//! (`Source.scala:712`), and `:314-327` needs `delay` (`Flow.scala:2289-2292`). fraktor has neither.
//! `:292-312` expects the name of the outlet in the message of the error, which fraktor leaves out (#3622).

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::CancellingSubscriber,
  dsl::{Flow, Sink, Source},
  materializer::StreamMaterializer,
  operators::basic_sources_sinks::HeadOptionSink,
  substream::SplitStage,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{TestPublisher, TestSubscriber};

use super::{
  expect_cancellation, expect_quiet, expect_substream, expect_te, grouped, lift, one_to, run_each_async, start_system,
  supervised, throw_at_three, SubstreamsSupport, ThrowingSplit, QUIET,
};
use crate::{
  from_materialization_spec::sink_of,
  stage_blueprint::{await_result, head},
};

/// `splitWhen(_ == element)`.
fn when(element: i32) -> SplitStage<i32> {
  SplitStage::when(move |other| Ok(*other == element))
}

/// `Sink.cancelled`, a module whose subscriber cancels (`CancelSink`, `impl/Sinks.scala`).
fn cancelled<T: Send + 'static>() -> Sink<T, NotUsed> {
  Sink::from_subscriber(Arc::new(CancellingSubscriber::new()))
}

/// `FlowSplitWhenSpec.scala:83-108`.
#[test]
fn work_in_the_happy_case() {
  let support = SubstreamsSupport::new(when(3), 4);
  let s1 = support.next_puppet();
  expect_quiet(&support.master_subscriber);

  s1.request(2);
  s1.expect_next(1);
  s1.expect_next(2);
  s1.request(1);
  s1.expect_complete();

  let s2 = support.next_puppet();

  s2.request(1);
  s2.expect_next(3);
  expect_quiet(&s2.probe);

  s2.request(1);
  s2.expect_next(4);
  s2.request(1);
  s2.expect_complete();

  support.expect_master_complete();
}

/// `FlowSplitWhenSpec.scala:110-122`. An empty substream would give `Some([None])`.
#[test]
fn not_emit_substreams_if_the_parent_stream_is_empty() {
  let system = start_system();
  let source = lift(Source::from_vec(Vec::new()), SplitStage::when(|_| Ok(true)))
    .via_stage(run_each_async(&system, sink_of(HeadOptionSink::<i32>::new())))
    .via(grouped(10));
  let first = source.run_with(&sink_of(HeadOptionSink::<Vec<Option<i32>>>::new()), &system).expect("the stream runs");
  assert_eq!(await_result(&first), None);
}

/// `FlowSplitWhenSpec.scala:124-137`.
#[test]
fn work_when_first_element_is_split_by() {
  let support = SubstreamsSupport::new(when(1), 3);
  let s1 = support.next_puppet();

  s1.request(5);
  s1.expect_next(1);
  s1.expect_next(2);
  s1.expect_next(3);
  s1.expect_complete();

  support.expect_master_complete();
}

/// `FlowSplitWhenSpec.scala:139-156`.
#[test]
fn support_cancelling_substreams() {
  let support = SubstreamsSupport::new(when(5), 8);
  let s1 = support.next_puppet();
  s1.cancel();
  let s2 = support.next_puppet();

  s2.request(4);
  for element in 5..=8 {
    s2.expect_next(element);
  }
  s2.request(1);
  s2.expect_complete();

  support.expect_master_complete();
}

/// The stream of `FlowSplitWhenSpec.scala:164-168`, `:183-187`, and `:197-201`.
fn split_when_two(inputs: &Arc<TestPublisher<i32>>) -> Source<Source<i32>> {
  lift(Source::from_publisher(inputs.clone()), when(2)).with_attributes(supervised(SupervisionDecider::resuming()))
}

/// `map(_.runWith(sink))`.
fn run_each(materializer: &StreamMaterializer, sink: Sink<i32, NotUsed>) -> Flow<Source<i32>, NotUsed, NotUsed> {
  let materializer = materializer.clone();
  Flow::from_function(move |substream: Source<i32>| substream.run_with(&sink, &materializer).expect("a substream runs"))
}

/// `FlowSplitWhenSpec.scala:158-230`.
#[test]
fn support_cancelling_both_master_and_substream() {
  let system = start_system();
  let inputs = TestPublisher::<i32>::probe();
  let substream = TestSubscriber::<i32>::probe();
  let master_stream = TestSubscriber::<NotUsed>::probe();

  split_when_two(&inputs)
    .via(run_each(&system, Sink::from_subscriber(substream.clone())))
    .run_with(&Sink::from_subscriber(master_stream.clone()), &system)
    .expect("the stream runs");

  master_stream.request(1);
  inputs.send_next(1);

  substream.cancel();

  master_stream.expect_next(NotUsed);
  expect_quiet(&master_stream);
  master_stream.cancel();
  expect_cancellation(&inputs);

  let inputs2 = TestPublisher::<i32>::probe();
  split_when_two(&inputs2)
    .via(run_each(&system, cancelled()))
    .run_with(&cancelled(), &system)
    .expect("the stream runs");

  expect_cancellation(&inputs2);

  let inputs3 = TestPublisher::<i32>::probe();
  let master_stream3 = TestSubscriber::<Source<i32>>::probe();
  split_when_two(&inputs3).run_with(&Sink::from_subscriber(master_stream3.clone()), &system).expect("the stream runs");

  master_stream3.request(1);
  inputs3.send_next(1);

  let src = expect_substream(&master_stream3);
  src.run_with(&cancelled(), &system).expect("a substream runs");

  master_stream3.request(1);
  inputs3.send_next(2);
  let src2 = expect_substream(&master_stream3);
  let substream4 = TestSubscriber::<i32>::probe();
  src2.run_with(&Sink::from_subscriber(substream4.clone()), &system).expect("a substream runs");

  substream4.request(1);
  substream4.expect_next(2);
  expect_quiet(&substream4);
  expect_quiet(&master_stream3);
  inputs3.expect_request();
  inputs3.expect_request();
  assert_eq!(inputs3.receive_within(QUIET), []);

  substream4.cancel();
  assert_eq!(inputs3.receive_within(QUIET), []);
  expect_quiet(&master_stream3);

  master_stream3.cancel();
  expect_cancellation(&inputs3);
}

/// `FlowSplitWhenSpec.scala:232-244`.
#[test]
fn support_cancelling_the_master_stream() {
  let support = SubstreamsSupport::new(when(5), 8);
  let s1 = support.next_puppet();
  support.master_subscription.cancel().expect("cancel");
  s1.request(4);
  for element in 1..=4 {
    s1.expect_next(element);
  }
  s1.request(1);
  s1.expect_complete();
}

/// `FlowSplitWhenSpec.scala:246-278`.
#[test]
fn fail_stream_when_split_when_function_throws() {
  let stream = ThrowingSplit::start(SplitStage::when(|element| throw_at_three(*element)), Attributes::none());
  stream.upstream.send_next(1);

  let substream = stream.next_puppet();
  substream.expect_next(1);

  stream.upstream.send_next(2);
  substream.expect_next(2);

  stream.upstream.send_next(3);

  expect_te(&stream.subscriber);
  expect_te(&substream.probe);
  expect_cancellation(&stream.upstream);
}

/// `FlowSplitWhenSpec.scala:280-290`. `Sink.head` also asserts that no substream is empty.
#[test]
fn work_with_single_elem_splits() {
  let system = start_system();
  let source = lift(one_to(100), SplitStage::when(|_| Ok(true)))
    .with_attributes(supervised(SupervisionDecider::resuming()))
    .via_stage(run_each_async(&system, head()))
    .via(grouped(200));
  let elements = source.run_with(&head(), &system).expect("the stream runs");
  assert_eq!(await_result(&elements), (1..=100).collect::<Vec<_>>());
}

/// `FlowSplitWhenSpec.scala:329-374`.
#[test]
fn resume_stream_when_split_when_function_throws() {
  let stream = ThrowingSplit::start(
    SplitStage::when(|element| throw_at_three(*element)),
    supervised(SupervisionDecider::resuming()),
  );
  stream.upstream.send_next(1);

  let substream1 = stream.next_puppet();
  substream1.expect_next(1);

  stream.upstream.send_next(2);
  substream1.expect_next(2);

  stream.upstream.send_next(3);
  stream.upstream.send_next(4);
  substream1.expect_next(4); // 3 was dropped

  stream.upstream.send_next(5);
  substream1.expect_next(5);

  stream.upstream.send_next(6);
  substream1.expect_complete();
  let substream2 = stream.next_puppet();
  substream2.expect_next(6);

  stream.upstream.send_complete();
  stream.subscriber.expect_complete();
  substream2.expect_complete();
}

/// `FlowSplitWhenSpec.scala:389-395`.
#[test]
fn support_eager_cancellation_of_master_stream_on_cancelling_substreams() {
  let support = SubstreamsSupport::with_decider(when(5), 8, SupervisionDecider::stopping());
  let s1 = support.next_puppet();
  s1.cancel();
  support.master_subscriber.expect_complete();
}

// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0 `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala`.

extern crate fraktor_actor;

use std::sync::mpsc::channel;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  operators::{sink::ForeachSink, AccumulateStage},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSink, TestSubscriber};

use crate::{
  from_materialization_spec::sink_of, junction_streams::expect_cancellation, stage_blueprint::await_some,
  stream_system::StreamSystem,
};

/// The system of the spec (`FlowInterleaveAllSpec.scala:23-26`).
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 2).expect("a valid input buffer"))
}

fn numbers<const N: usize>(elements: [i32; N]) -> Source<i32> {
  Source::from_vec(elements.to_vec())
}

/// `source.interleaveAll(those, 2, eagerClose)`.
fn by_two(source: Source<i32>, those: Vec<Source<i32>>, eager_close: bool) -> Source<i32> {
  source.interleave_all(those, 2, eager_close).expect("a valid segment size")
}

/// The three sources of the cases at lines 30 and 51.
fn three_sources(eager_close: bool) -> Source<i32> {
  by_two(numbers([1, 2, 7]), vec![numbers([3, 4, 8]), numbers([5, 6, 9, 10])], eager_close)
}

/// `FlowInterleaveAllSpec.scala:30-36`.
#[test]
fn work_in_the_happy_case() {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let sub = three_sources(false).run_with(&TestSink::probe(), &mat).expect("the stream runs");
    sub.expect_subscription().request(10).expect("a running stream");
    sub.expect_next_n_elements(1..=10).expect_complete();
  });
}

/// `FlowInterleaveAllSpec.scala:38-42`.
#[test]
fn work_with_none_other_sources() {
  let mat = stream_system();
  let source = by_two(numbers([1, 2, 3]), vec![], false);
  let sub = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  sub.expect_subscription().request(3).expect("a running stream");
  sub.expect_next_n_elements(1..=3).expect_complete();
}

/// `FlowInterleaveAllSpec.scala:44-49`.
#[test]
fn work_with_empty_other_source() {
  let mat = stream_system();
  let source = by_two(numbers([1, 2, 3]), vec![Source::empty()], false);
  let sub = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  sub.expect_subscription().request(3).expect("a running stream");
  sub.expect_next_n_elements(1..=3).expect_complete();
}

/// `FlowInterleaveAllSpec.scala:51-57`.
#[test]
fn eager_close_true_first_stream_closed() {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let sub = three_sources(true).run_with(&TestSink::probe(), &mat).expect("the stream runs");
    sub.expect_subscription().request(10).expect("a running stream");
    sub.expect_next_n_elements(1..=7).expect_complete();
  });
}

/// `FlowInterleaveAllSpec.scala:59-94`.
#[test]
fn eager_close_true_other_stream_closed() {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let probe = TestSubscriber::<i32>::manual_probe();
    let pub1 = TestPublisher::<i32>::probe();
    let pub2 = TestPublisher::<i32>::probe();
    let pub3 = TestPublisher::<i32>::probe();
    let those = vec![Source::from_publisher(pub2.clone()), Source::from_publisher(pub3.clone())];
    by_two(Source::from_publisher(pub1.clone()), those, true)
      .run_with(&Sink::from_subscriber(probe.clone()), &mat)
      .expect("the stream runs");
    probe.expect_subscription().request(10).expect("a running stream");

    // It pulls all inputs eagerly.
    pub1.expect_request();
    pub2.expect_request();
    pub3.expect_request();

    pub1.send_next(0);
    pub2.send_next(10);
    pub3.send_next(20);

    pub1.expect_request();
    pub1.send_next(1);

    pub2.expect_request();
    pub2.send_next(11);
    pub2.send_complete();

    probe.expect_next_n_elements([0, 1, 10, 11, 20]);
    probe.expect_complete();

    expect_cancellation(&pub1);
    expect_cancellation(&pub3);
  });
}

/// `FlowInterleaveAllSpec.scala:96-110`.
#[test]
fn pass_along_early_cancellation() {
  let mat = stream_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let publishers = [(); 3].map(|()| TestPublisher::<i32>::manual_probe());
    let sub1 = TestSubscriber::<i32>::manual_probe();
    let [first, second, third] = publishers.clone().map(|publisher| Source::from_publisher(publisher));
    by_two(first, vec![second, third], false)
      .run_with(&Sink::from_subscriber(sub1.clone()), &mat)
      .expect("the stream runs");
    sub1.expect_subscription().cancel().expect("a running stream");
    for publisher in &publishers {
      publisher.expect_subscription();
      expect_cancellation(publisher);
    }
  });
}

/// `FlowInterleaveAllSpec.scala:112-125`. The original prints the text and checks nothing, so this
/// expects the text of its comment.
#[test]
fn work_in_example() {
  let mat = stream_system();
  let (sender, printed) = channel();
  let print = sink_of(ForeachSink::new(move |text: String| sender.send(text).expect("the test listens")));
  let join = AccumulateStage::fold(String::new(), |joined: &mut String, element: i32| {
    let separator = if joined.is_empty() { "" } else { "," };
    *joined += &format!("{separator}{element}");
  });
  let source_a = numbers([1, 2, 7, 8]);
  let source_b = numbers([3, 4, 9]);
  let source_c = numbers([5, 6]);
  let example = by_two(source_a, vec![source_b, source_c], false).via_stage(join);
  let completion = example.run_with(&print, &mat).expect("the stream runs");
  await_some("the end of the stream", || completion.value()).expect("the stream succeeds");
  assert_eq!(printed.try_iter().collect::<Vec<_>>(), ["1,2,3,4,5,6,7,8,9"]);
}

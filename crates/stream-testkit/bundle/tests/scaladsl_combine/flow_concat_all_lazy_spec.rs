// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowConcatAllLazySpec.scala` (Pekko v2.0.0).
//!
//! A `Subscription` cancels without a cause, so the case that looks at the cause of a cancellation reads it
//! from `watchTermination` right behind the publisher, and sees at the publisher only that it was cancelled.

extern crate fraktor_actor;

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread::sleep,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Source},
  error::StreamError,
  flow_control::monitor::{WatchTerminationFlow, WatchTerminationFuture},
  graph_ops::GraphFlow,
  operators::{lazy_future_unfold::LazySource, AccumulateStage},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher, TestSink, TestSubscriber};

use crate::{
  fusing_spec::source_of, side_sink::SideSink, stage_blueprint::await_some, stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// The settings of the spec (`FlowConcatAllLazySpec.scala:25-28`).
fn system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 2).expect("a valid input buffer"))
}

fn probe(source: &Source<i32>, mat: &StreamSystem) -> Arc<TestSubscriber<i32>> {
  source.run_with(&TestSink::probe(), mat).expect("the stream runs")
}

fn numbers(elements: impl IntoIterator<Item = i32>) -> Source<i32> {
  Source::from_vec(elements.into_iter().collect())
}

/// `expectNoMessage()`, which waits 100 milliseconds (`pekko.test.expect-no-message-default`).
fn expect_no_message(probe: &TestSubscriber<i32>) {
  sleep(dilated(Duration::from_millis(100)));
  probe.expect_no_message();
}

/// `expectCancellation()`, which skips the demand of the input buffer that came before.
fn expect_cancellation(publisher: &TestPublisher<i32>) {
  publisher.expect_subscription();
  while publisher.expect_event() != PublisherEvent::CancelSubscription {}
}

/// ConcatAllLazy must: work in the happy case (`FlowConcatAllLazySpec.scala:34-46`).
#[test]
fn work_in_the_happy_case() {
  let mat = system();
  let later = [numbers([]), numbers([3]), numbers(4..=6), numbers(7..=10), Source::empty(), Source::single(11)];
  let sub = probe(&numbers(1..=2).concat_all_lazy(later), &mat);
  sub.request(11).expect_next_n_elements(1..=11).expect_complete();
}

/// ConcatAllLazy must: concat single upstream elements to its downstream
/// (`FlowConcatAllLazySpec.scala:48-52`).
#[test]
fn concat_single_upstream_elements_to_its_downstream() {
  let mat = system();
  let sub = probe(&numbers(1..=3).concat_all_lazy(Vec::<Source<i32>>::new()), &mat);
  sub.request(3).expect_next_n_elements(1..=3).expect_complete();
}

/// ConcatAllLazy must: can cancel other upstream sources (`FlowConcatAllLazySpec.scala:54-66`).
#[test]
fn can_cancel_other_upstream_sources() {
  let mat = system();
  let (pub1, pub2) = (TestPublisher::probe(), TestPublisher::probe());
  let later = [Source::from_publisher(pub1.clone()), Source::from_publisher(pub2.clone())];
  let sub = probe(&numbers(1..=3).concat_all_lazy(later), &mat);
  sub.request(2).expect_next_n_elements([1, 2]).cancel();
  expect_no_message(&sub);
  expect_cancellation(&pub1);
  expect_cancellation(&pub2);
}

/// ConcatAllLazy must: can cancel other upstream sources with error
/// (`FlowConcatAllLazySpec.scala:68-80`).
#[test]
fn can_cancel_other_upstream_sources_with_error() {
  let mat = system();
  let (pub1, pub2) = (TestPublisher::probe(), TestPublisher::probe());
  let ends = Arc::new(Mutex::new(Vec::<WatchTerminationFuture>::new()));
  let later = [pub1.clone(), pub2.clone()].map(|publisher| {
    let ends = ends.clone();
    let watch = Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()));
    Source::from_publisher(publisher).via_mat(watch, Keep::right).map_materialized_value(move |end| {
      ends.lock().expect("ends").push(end);
      NotUsed
    })
  });
  let graph = Source::maybe().concat_all_lazy(later).to_mat(TestSink::probe(), Keep::both);
  let (promise, sub) = graph.run(&mat).expect("the stream runs");
  let test_exception = StreamError::from_message("test");
  assert!(promise.try_failure(test_exception.clone()));
  sub.expect_subscription().request(1).expect("request");
  let error = sub.expect_error();
  assert!(error.same_instance(&test_exception), "unexpected error: {error}");
  expect_cancellation(&pub1);
  expect_cancellation(&pub2);
  let ends = ends.lock().expect("ends").clone();
  assert_eq!(ends.len(), 2);
  for end in ends {
    let cause = await_some("the end of a later source", || end.value()).expect_err("a cause");
    assert!(cause.same_instance(&test_exception), "unexpected cause: {cause}");
  }
}

/// ConcatAllLazy must: lazy materialization other sources (`FlowConcatAllLazySpec.scala:82-95`).
#[test]
fn lazy_materialization_other_sources() {
  let mat = system();
  let materialized = Arc::new(AtomicBool::new(false));
  let created = materialized.clone();
  let lazy = source_of(LazySource::new(move || {
    created.store(true, Ordering::SeqCst);
    Ok(Source::single(4))
  }));
  let sub = probe(&numbers(1..=3).concat_all_lazy([lazy]), &mat);
  sub.request(2).expect_next_n_elements([1, 2]).cancel();
  expect_no_message(&sub);
  assert!(!materialized.load(Ordering::SeqCst));
}

/// ConcatAllLazy must: work in example (`FlowConcatAllLazySpec.scala:97-108`). The original prints the
/// result and asserts nothing; its comment promises this one.
#[test]
fn work_in_example() {
  let mat = system();
  let joined = AccumulateStage::fold(String::new(), |joiner: &mut String, input: i32| {
    if !joiner.is_empty() {
      joiner.push(',');
    }
    joiner.push_str(&input.to_string());
  });
  let printed = SideSink::new();
  let source = numbers(1..=3).concat_all_lazy([numbers(4..=6), numbers(7..=9)]).via_stage(joined);
  let done = source.run_with(&printed.sink(), &mat).expect("the stream runs");
  await_some("the end of the stream", || done.value()).expect("the stream completes");
  assert_eq!(printed.await_received(|_| true), ["1,2,3,4,5,6,7,8,9"]);
}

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

//! Port of `stream-tests/.../scaladsl/SubstreamSubscriptionTimeoutSpec.scala` (Pekko v2.0.0).
//!
//! fraktor has `GroupByStage`, `PrefixAndTailStage`, `Concat`, and `FlattenStage` but not `SubFlow`,
//! so [`group_by_and_lift`] wires the exact graph that `groupBy(maxSubstreams, key).lift(key)` builds
//! (`Flow.scala:2722-2735`, `SubFlow.scala:72`, `FlowGroupBySpec.scala:44-49`).

extern crate fraktor_actor;

use std::{num::NonZeroUsize, thread::sleep, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::{StreamAttributes, SubscriptionTimeoutMode},
  dsl::{Flow, Sink, Source},
  error::SubscriptionTimeoutError,
  graph_ops::GraphFragment,
  shape::{FlowShape, Inlet, Outlet},
  substream::{prefix_and_tail::PrefixAndTailStage, source::SubSource, GroupByStage},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSubscriber};

use super::{
  fusing_spec::{flat_map_merge, source_of},
  stage_blueprint::{await_some, concat, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

/// Materializer settings of `SubstreamSubscriptionTimeoutSpec.scala:22-30`.
fn start_system() -> StreamSystem {
  let timeout = u64::try_from(dilated(Duration::from_millis(300)).as_millis()).expect("milliseconds");
  let attributes = StreamAttributes::defaults()
    .with_input_buffer(2, 2)
    .expect("a valid input buffer")
    .with_subscription_timeout_mode(SubscriptionTimeoutMode::Cancel)
    .with_subscription_timeout_millis(timeout);
  StreamSystem::with_stream_attributes(attributes)
}

/// `Flow[Int].prefixAndTail(1)` (`Flow.scala:2638-2639`).
fn prefix_and_tail_one() -> Flow<i32, (Vec<i32>, SubSource<i32>), NotUsed> {
  Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    |ins, outs, cx| {
      let timers = cx.env().timers().expect("a stage on an actor has timers");
      let stage = cx.stage_id().expect("a stage of a graph has an id");
      let logic =
        PrefixAndTailStage::<i32>::new(1).build_stage_logic(stage, ins[0], outs[0], timers, cx.inherited())?;
      Ok((logic, NotUsed))
    },
  )))
}

/// `source.groupBy(maxSubstreams, key).lift(key)`
/// (`Flow.scala:2722-2735`, `SubFlow.scala:72`, `FlowGroupBySpec.scala:44-49`).
fn group_by_and_lift(source: Source<i32>, max_substreams: usize, key: fn(i32) -> i32) -> Source<(i32, Source<i32>)> {
  let group_by =
    GroupByStage::new(NonZeroUsize::new(max_substreams).expect("positive"), move |element: &i32| Ok(key(*element)));
  source.via_stage(group_by).via(flat_map_merge(1, move |substream: SubSource<i32>| {
    source_of(substream).via(prefix_and_tail_one()).via(Flow::from_function(
      move |(prefix, tail): (Vec<i32>, SubSource<i32>)| {
        let head = prefix[0];
        (key(head), Source::single(head).via(concat(source_of(tail))))
      },
    ))
  }))
}

fn expect_lifted(subscriber: &TestSubscriber<(i32, Source<i32>)>) -> (i32, Source<i32>) {
  subscriber.expect_next_pf(|(key, substream)| Some((*key, substream.clone())))
}

/// `SubstreamSubscriptionTimeoutSpec.scala:35-73`.
#[test]
fn timeout_and_cancel_substream_publishers_when_no_one_subscribes_to_them_after_some_time() {
  let mat = start_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let subscriber = TestSubscriber::<(i32, Source<i32>)>::manual_probe();
    let publisher_probe = TestPublisher::<i32>::probe();
    group_by_and_lift(Source::from_publisher(publisher_probe.clone()), 3, |x| x % 3)
      .run_with(&Sink::from_subscriber(subscriber.clone()), &mat)
      .expect("the stream runs");

    let downstream_subscription = subscriber.expect_subscription();
    downstream_subscription.request(100).expect("request");

    publisher_probe.send_next(1);
    publisher_probe.send_next(2);
    publisher_probe.send_next(3);

    let (_, s1) = expect_lifted(&subscriber);
    // should not break normal usage
    let s1_subscriber_probe = TestSubscriber::<i32>::manual_probe();
    s1.run_with(&Sink::from_subscriber(s1_subscriber_probe.clone()), &mat).expect("s1 runs");
    let s1_subscription = s1_subscriber_probe.expect_subscription();
    s1_subscription.request(100).expect("request");
    s1_subscriber_probe.expect_next(1);

    let (_, s2) = expect_lifted(&subscriber);
    // should not break normal usage
    let s2_subscriber_probe = TestSubscriber::<i32>::manual_probe();
    s2.run_with(&Sink::from_subscriber(s2_subscriber_probe.clone()), &mat).expect("s2 runs");
    let s2_subscription = s2_subscriber_probe.expect_subscription();
    s2_subscription.request(100).expect("request");
    s2_subscriber_probe.expect_next(2);

    let (_, s3) = expect_lifted(&subscriber);

    // sleep long enough for it to be cleaned up
    sleep(dilated(Duration::from_millis(1500)));

    // Must be a Sink.seq, otherwise there is a race due to the concat in the `lift` implementation
    let f = s3.run_with(&Sink::seq(), &mat).expect("s3 runs");
    let error = await_some("s3 timeout failure", || f.value()).expect_err("s3 must fail with SubscriptionTimeoutError");
    assert!(error.downcast_ref::<SubscriptionTimeoutError>().is_some(), "unexpected error: {error}");

    publisher_probe.send_complete();
  });
}

/// `SubstreamSubscriptionTimeoutSpec.scala:75-89`.
#[test]
fn timeout_and_stop_group_by_parent_actor_if_none_of_the_substreams_are_actually_consumed() {
  let mat = start_system();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let publisher_probe = TestPublisher::<i32>::probe();
    let subscriber = TestSubscriber::<(i32, Source<i32>)>::manual_probe();
    group_by_and_lift(Source::from_publisher(publisher_probe.clone()), 2, |x| x % 2)
      .run_with(&Sink::from_subscriber(subscriber.clone()), &mat)
      .expect("the stream runs");

    let downstream_subscription = subscriber.expect_subscription();
    downstream_subscription.request(100).expect("request");

    publisher_probe.send_next(1);
    publisher_probe.send_next(2);
    publisher_probe.send_next(3);
    publisher_probe.send_complete();

    let _ = expect_lifted(&subscriber);
    let _ = expect_lifted(&subscriber);
  });
}

/// `SubstreamSubscriptionTimeoutSpec.scala:91-129`.
#[test]
fn not_timeout_and_cancel_substream_publishers_when_they_have_been_subscribed_to() {
  let mat = start_system();
  let publisher_probe = TestPublisher::<i32>::probe();
  let subscriber = TestSubscriber::<(i32, Source<i32>)>::manual_probe();
  group_by_and_lift(Source::from_publisher(publisher_probe.clone()), 2, |x| x % 2)
    .run_with(&Sink::from_subscriber(subscriber.clone()), &mat)
    .expect("the stream runs");

  let downstream_subscription = subscriber.expect_subscription();
  downstream_subscription.request(100).expect("request");

  publisher_probe.send_next(1);
  publisher_probe.send_next(2);

  let (_, s1) = expect_lifted(&subscriber);
  // should not break normal usage
  let s1_subscriber_probe = TestSubscriber::<i32>::manual_probe();
  s1.run_with(&Sink::from_subscriber(s1_subscriber_probe.clone()), &mat).expect("s1 runs");
  let s1_sub = s1_subscriber_probe.expect_subscription();
  s1_sub.request(1).expect("request");
  s1_subscriber_probe.expect_next(1);

  let (_, s2) = expect_lifted(&subscriber);
  // should not break normal usage
  let s2_subscriber_probe = TestSubscriber::<i32>::manual_probe();
  s2.run_with(&Sink::from_subscriber(s2_subscriber_probe.clone()), &mat).expect("s2 runs");
  let s2_sub = s2_subscriber_probe.expect_subscription();

  // sleep long enough for timeout to trigger if not canceled
  sleep(dilated(Duration::from_millis(1000)));

  s2_sub.request(100).expect("request");
  s2_subscriber_probe.expect_next(2);
  s1_sub.request(100).expect("request");
  publisher_probe.send_next(3);
  publisher_probe.send_next(4);
  s1_subscriber_probe.expect_next(3);
  s2_subscriber_probe.expect_next(4);

  StreamTestKit::assert_all_stages_stopped(&mat, || mat.shutdown());
}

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

//! Port of `stream-tests/.../scaladsl/TickSourceSpec.scala` (Pekko v2.0.0).
//!
//! The time factor scales the ticks together with the waits, so that their order stays the one of the original.
//! [`run`] gives each stream a system of its own and checks that no stage is left over, as `StreamSpec.scala:46-73`
//! does.

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_stream_kernel::kernel::{
  boundary::Publisher,
  dsl::{Flow, Sink, Source},
  graph_ops::{zip_unzip::Zip, GraphDsl},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSubscriber};

use crate::{
  from_materialization_spec::await_some,
  junction_streams::{connect_source, run_closed},
  scaladsl_window::expect_no_message_for,
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

const SECOND: Duration = Duration::from_secs(1);
const HALF_SECOND: Duration = Duration::from_millis(500);
const SILENCE: Duration = Duration::from_millis(200);

/// `Source.tick(initialDelay, interval, "tick")`.
fn ticks(initial_delay: Duration, interval: Duration) -> Source<&'static str, Arc<dyn Cancellable>> {
  Source::tick(dilated(initial_delay), dilated(interval), "tick")
}

/// Runs `test` on a system of its own. All stages stop.
fn run(test: impl FnOnce(&StreamSystem)) {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || test(&mat));
}

/// Runs `source` into a probe.
fn run_into_probe(
  source: Source<&'static str, Arc<dyn Cancellable>>,
  mat: &StreamSystem,
) -> (Arc<TestSubscriber<&'static str>>, Arc<dyn Cancellable>) {
  let c = TestSubscriber::manual_probe();
  let cancellable = source.to(Sink::from_subscriber(c.clone())).run(mat).expect("the stream runs");
  (c, cancellable)
}

/// `TickSourceSpec.scala:26-36`.
#[test]
fn produce_ticks() {
  run(|mat| {
    let (c, _cancellable) = run_into_probe(ticks(SECOND, SECOND), mat);
    let sub = c.expect_subscription();
    sub.request(2).expect("request");
    c.expect_next("tick");
    expect_no_message_for(&c, SILENCE);
    c.expect_next("tick");
    sub.cancel().expect("cancel");
    expect_no_message_for(&c, SILENCE);
  });
}

/// `TickSourceSpec.scala:38-53`.
#[test]
fn drop_ticks_when_not_requested() {
  run(|mat| {
    let (c, _cancellable) = run_into_probe(ticks(SECOND, SECOND), mat);
    let sub = c.expect_subscription();
    sub.request(2).expect("request");
    c.expect_next("tick");
    expect_no_message_for(&c, SILENCE);
    c.expect_next("tick");
    expect_no_message_for(&c, Duration::from_millis(1400));
    sub.request(2).expect("request");
    c.expect_next("tick");
    expect_no_message_for(&c, SILENCE);
    c.expect_next("tick");
    sub.cancel().expect("cancel");
    expect_no_message_for(&c, SILENCE);
  });
}

/// `TickSourceSpec.scala:55-69`.
#[test]
fn reject_multiple_subscribers_but_keep_the_first() {
  run(|mat| {
    let p = ticks(SECOND, SECOND).run_with(&Sink::as_publisher(false), mat).expect("the stream runs");
    let (c1, c2) = (TestSubscriber::manual_probe(), TestSubscriber::manual_probe());
    p.subscribe(c1.clone()).expect("the first subscriber");
    p.subscribe(c2.clone()).expect("the second subscriber hears of its refusal");
    let sub1 = c1.expect_subscription();
    // `expectSubscriptionAndError()`, which signals a demand of one (`StreamTestKit.scala:636-652`).
    c2.expect_subscription().request(1).expect("request");
    c2.expect_error();
    sub1.request(1).expect("request");
    c1.expect_next("tick");
    expect_no_message_for(&c1, SILENCE);
    sub1.request(2).expect("request");
    c1.expect_next("tick");
    sub1.cancel().expect("cancel");
  });
}

/// `TickSourceSpec.scala:71-92`.
#[test]
fn be_usable_with_zip_for_a_simple_form_of_rate_limiting() {
  run(|mat| {
    let c = TestSubscriber::<i32>::manual_probe();
    let mut b = GraphDsl::new();
    let zip = b.add(Zip::<i32, &'static str>::new());
    connect_source(&mut b, &Source::from_vec((1..=100).collect()), zip.in0());
    connect_source(&mut b, &ticks(SECOND, SECOND).map_materialized_value(|_| NotUsed), zip.in1());
    let numbers =
      Flow::from_function(|(n, _): (i32, &'static str)| n).to_mat(Sink::from_subscriber(c.clone()), Keep::right);
    let (inlet, value) = numbers.graph().add_to(&mut b).expect("the sink joins the graph");
    b.discard(value).expect("the sink belongs to the graph");
    b.connect(zip.out(), inlet).expect("the outlet is free");
    run_closed(b, mat);

    let sub = c.expect_subscription();
    sub.request(1000).expect("request");
    c.expect_next(1);
    expect_no_message_for(&c, SILENCE);
    c.expect_next(2);
    expect_no_message_for(&c, SILENCE);
    sub.cancel().expect("cancel");
  });
}

/// `TickSourceSpec.scala:94-108`.
#[test]
fn be_possible_to_cancel() {
  run(|mat| {
    let (c, cancellable) = run_into_probe(ticks(SECOND, SECOND), mat);
    let sub = c.expect_subscription();
    sub.request(2).expect("request");
    expect_no_message_for(&c, Duration::from_millis(600));
    c.expect_next("tick");
    expect_no_message_for(&c, SILENCE);
    c.expect_next("tick");
    cancellable.cancel();
    await_some(|| cancellable.is_cancelled().then_some(()));
    sub.request(3).expect("request");
    c.expect_complete();
  });
}

/// `TickSourceSpec.scala:110-119`.
#[test]
fn acknowledge_cancellation_only_once() {
  run(|mat| {
    let (c, cancellable) = run_into_probe(ticks(SECOND, HALF_SECOND), mat);
    c.expect_subscription().request(2).expect("request");
    c.expect_next("tick");
    assert!(cancellable.cancel());
    assert!(!cancellable.cancel());
    c.expect_complete();
  });
}

/// `TickSourceSpec.scala:121-131`.
#[test]
fn have_is_cancelled_mirror_the_cancellation_state() {
  run(|mat| {
    let (c, cancellable) = run_into_probe(ticks(SECOND, HALF_SECOND), mat);
    c.expect_subscription().request(2).expect("request");
    c.expect_next("tick");
    assert!(!cancellable.is_cancelled());
    assert!(cancellable.cancel());
    assert!(cancellable.is_cancelled());
    c.expect_complete();
  });
}

/// `TickSourceSpec.scala:133-140`.
#[test]
fn support_being_cancelled_immediately_after_its_materialization() {
  run(|mat| {
    let (c, cancellable) = run_into_probe(ticks(SECOND, HALF_SECOND), mat);
    assert!(cancellable.cancel());
    c.expect_subscription().request(2).expect("request");
    c.expect_complete();
  });
}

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

//! Port of `stream-tests/.../scaladsl/FlowSplitAfterSpec.scala` (Pekko v2.0.0).
//!
//! Two of its 11 cases are missing. `FlowSplitAfterSpec.scala:262-273` needs `Source.asSubscriber`
//! (`Source.scala:712`), and `:299-312` needs `delay` (`Flow.scala:2289-2292`). fraktor has neither.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{attributes::Attributes, substream::SplitStage, supervision::SupervisionDecider};

use super::{
  expect_cancellation, expect_quiet, expect_te, grouped, lift, one_to, run_each_async, start_system, supervised,
  throw_at_three, SubstreamsSupport, ThrowingSplit,
};
use crate::stage_blueprint::{await_result, head};

/// `splitAfter(_ == element)`.
fn after(element: i32) -> SplitStage<i32> {
  SplitStage::after(move |other| Ok(*other == element))
}

/// `FlowSplitAfterSpec.scala:90-113`.
#[test]
fn work_in_the_happy_case() {
  let support = SubstreamsSupport::new(after(3), 5);
  let s1 = support.next_puppet();
  expect_quiet(&support.master_subscriber);

  s1.request(2);
  s1.expect_next(1);
  s1.expect_next(2);
  s1.request(1);
  s1.expect_next(3);
  s1.request(1);
  s1.expect_complete();

  let s2 = support.next_puppet();

  s2.request(2);
  s2.expect_next(4);
  s2.expect_next(5);
  s2.expect_complete();

  support.expect_master_complete();
}

/// `FlowSplitAfterSpec.scala:115-134`.
#[test]
fn work_when_first_element_is_split_by() {
  let support = SubstreamsSupport::new(after(1), 3);
  let s1 = support.next_puppet();
  expect_quiet(&support.master_subscriber);

  s1.request(3);
  s1.expect_next(1);
  s1.expect_complete();

  let s2 = support.next_puppet();

  s2.request(3);
  s2.expect_next(2);
  s2.expect_next(3);
  s2.expect_complete();

  support.expect_master_complete();
}

/// `FlowSplitAfterSpec.scala:136-145`. `Sink.head` also asserts that no substream is empty.
#[test]
fn work_with_single_elem_splits() {
  let system = start_system();
  let source =
    lift(one_to(10), SplitStage::after(|_| Ok(true))).via_stage(run_each_async(&system, head())).via(grouped(10));
  let elements = source.run_with(&head(), &system).expect("the stream runs");
  assert_eq!(await_result(&elements), (1..=10).collect::<Vec<_>>());
}

/// `FlowSplitAfterSpec.scala:147-162`.
#[test]
fn support_cancelling_substreams() {
  let support = SubstreamsSupport::new(after(5), 8);
  let s1 = support.next_puppet();
  s1.cancel();
  let s2 = support.next_puppet();

  s2.request(4);
  s2.expect_next(6);
  s2.expect_next(7);
  s2.expect_next(8);
  s2.expect_complete();

  support.expect_master_complete();
}

/// `FlowSplitAfterSpec.scala:164-177`.
#[test]
fn support_cancelling_the_master_stream() {
  let support = SubstreamsSupport::new(after(5), 8);
  let s1 = support.next_puppet();
  support.master_subscription.cancel().expect("cancel");
  s1.request(5);
  for element in 1..=5 {
    s1.expect_next(element);
  }
  s1.request(1);
  s1.expect_complete();
}

/// `FlowSplitAfterSpec.scala:179-211`.
#[test]
fn fail_stream_when_split_after_function_throws() {
  let stream = ThrowingSplit::start(SplitStage::after(|element| throw_at_three(*element)), Attributes::none());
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

/// `FlowSplitAfterSpec.scala:213-260`.
#[test]
fn resume_stream_when_split_after_function_throws() {
  let stream = ThrowingSplit::start(
    SplitStage::after(|element| throw_at_three(*element)),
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
  substream1.expect_next(6);
  substream1.expect_complete();
  stream.upstream.send_next(7);
  let substream2 = stream.next_puppet();
  substream2.expect_next(7);

  stream.upstream.send_complete();
  stream.subscriber.expect_complete();
  substream2.expect_complete();
}

/// `FlowSplitAfterSpec.scala:275-281`.
#[test]
fn support_eager_cancellation_of_master_stream_on_cancelling_substreams() {
  let support = SubstreamsSupport::with_decider(after(5), 8, SupervisionDecider::stopping());
  let s1 = support.next_puppet();
  s1.cancel();
  support.master_subscriber.expect_complete();
}

/// `FlowSplitAfterSpec.scala:283-297`.
#[test]
fn work_when_last_element_is_split_by() {
  let support = SubstreamsSupport::new(after(3), 3);
  let s1 = support.next_puppet();
  expect_quiet(&support.master_subscriber);

  s1.request(3);
  s1.expect_next(1);
  s1.expect_next(2);
  s1.expect_next(3);
  s1.expect_complete();

  support.expect_master_complete();
}

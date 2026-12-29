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

//! `receive_within` of [`TestPublisher`] and [`TestSubscriber`] ends as `TestKit.receiveWhile` does
//! (`TestKit.scala:786-815`): `max` bounds the wait on an empty queue, and an event that is already
//! queued is taken even when no time is left (`TestKit.scala:844-849`).

use std::{
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::boundary::{Publisher, Subscriber};
use fraktor_stream_testkit::testkit::{PublisherEvent, SubscriberEvent, TestPublisher, TestSubscriber};

const BACKLOG: i32 = 10_000;
/// The probe dilates it.
const MAX: Duration = Duration::from_millis(500);

fn elements(events: Vec<SubscriberEvent<i32>>) -> Vec<i32> {
  let element = |event| match event {
    | SubscriberEvent::OnNext(element) => element,
    | _ => panic!("expected only OnNext"),
  };
  events.into_iter().map(element).collect()
}

fn requests(range: impl Iterator<Item = i32>) -> Vec<PublisherEvent> {
  range.map(|n| PublisherEvent::RequestMore(i64::from(n))).collect()
}

#[test]
fn subscriber_takes_the_queued_events_when_no_time_is_left() {
  for max in [Duration::ZERO, Duration::from_nanos(1)] {
    let probe = TestSubscriber::manual_probe();
    for n in 1..=BACKLOG {
      probe.on_next(n).expect("on_next");
    }
    assert_eq!(elements(probe.receive_within(max)), (1..=BACKLOG).collect::<Vec<_>>(), "max: {max:?}");
    assert!(probe.receive_within(max).is_empty(), "max: {max:?}");
  }
}

#[test]
fn publisher_takes_the_queued_events_when_no_time_is_left() {
  for max in [Duration::ZERO, Duration::from_nanos(1)] {
    let (publisher, subscriber) = (TestPublisher::<i32>::manual_probe(), TestSubscriber::manual_probe());
    publisher.subscribe(subscriber.clone()).expect("subscribe");
    publisher.expect_subscription();
    let subscription = subscriber.expect_subscription();
    for n in 1..=BACKLOG {
      subscription.request(i64::from(n)).expect("request");
    }
    assert_eq!(publisher.receive_within(max), requests(1..=BACKLOG), "max: {max:?}");
    assert!(publisher.receive_within(max).is_empty(), "max: {max:?}");
  }
}

#[test]
fn subscriber_collects_the_events_that_arrive_until_max_is_over() {
  let probe = TestSubscriber::manual_probe();
  probe.on_next(1).expect("on_next");
  thread::scope(|scope| {
    let start = Instant::now();
    scope.spawn(|| (2..=5).for_each(|n| probe.on_next(n).expect("on_next")));
    assert_eq!(elements(probe.receive_within(MAX)), [1, 2, 3, 4, 5]);
    assert!(start.elapsed() >= MAX, "returned before max was over");
  });
}

#[test]
fn publisher_collects_the_events_that_arrive_until_max_is_over() {
  let (publisher, subscriber) = (TestPublisher::<i32>::manual_probe(), TestSubscriber::manual_probe());
  publisher.subscribe(subscriber.clone()).expect("subscribe");
  publisher.expect_subscription();
  let subscription = subscriber.expect_subscription();
  subscription.request(1).expect("request");
  thread::scope(|scope| {
    let start = Instant::now();
    scope.spawn(|| (2..=5).for_each(|n| subscription.request(n).expect("request")));
    assert_eq!(publisher.receive_within(MAX), requests(1..=5));
    assert!(start.elapsed() >= MAX, "returned before max was over");
  });
}

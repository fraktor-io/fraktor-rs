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

//! Port of Pekko v2.0.0 `TestPublisherSubscriberSpec.scala` (3 cases), following the upstream
//! bodies line by line. Upstream configures `initial-input-buffer-size = 2` and
//! `max-input-buffer-size = 2` (`TestPublisherSubscriberSpec.scala:27-30`).

use std::panic::{catch_unwind, AssertUnwindSafe};

use fraktor_stream_kernel::kernel::{
  attributes::StreamAttributes,
  boundary::Publisher,
  dsl::{Sink, Source},
};
use fraktor_stream_testkit::testkit::{PublisherEvent, StreamTestKit, SubscriberEvent, TestPublisher, TestSubscriber};

use super::stream_system::StreamSystem;

fn materializer() -> StreamSystem {
  let attributes = StreamAttributes::default().with_input_buffer(2, 2).expect("valid input buffer");
  StreamSystem::with_stream_attributes(attributes)
}

/// `TestPublisherSubscriberSpec.scala:33-55`.
#[test]
fn have_all_events_accessible_from_manual_probes() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let upstream = TestPublisher::<i32>::manual_probe();
    let downstream = TestSubscriber::<i32>::manual_probe();
    Source::from_publisher(upstream.clone())
      .run_with(&Sink::as_publisher(false), &mat)
      .expect("the stream runs")
      .subscribe(downstream.clone())
      .expect("subscribe");

    upstream.expect_subscription();
    let SubscriberEvent::OnSubscribe(downstream_subscription) = downstream.expect_event() else {
      panic!("expected OnSubscribe");
    };

    upstream.send_next(1);
    downstream_subscription.request(1).expect("request");
    let requested = upstream.expect_event_pf(|event| match event {
      | PublisherEvent::RequestMore(e) => Some(*e),
      | _ => None,
    });
    assert_eq!(requested, 1);
    let SubscriberEvent::OnNext(element) = downstream.expect_event() else {
      panic!("expected OnNext");
    };
    assert_eq!(element, 1);

    upstream.send_next(1);
    downstream_subscription.request(1).expect("request");
    assert_eq!(downstream.expect_next_pf(|&e| Some(e)), 1);

    upstream.send_complete();
    assert!(matches!(downstream.expect_event(), SubscriberEvent::OnComplete));
  });
}

/// `TestPublisherSubscriberSpec.scala:57-70`.
#[test]
fn handle_gracefully_partial_function_that_is_not_suitable() {
  let mat = materializer();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let upstream = TestPublisher::<i32>::manual_probe();
    let downstream = TestSubscriber::<i32>::manual_probe();
    Source::from_publisher(upstream.clone())
      .run_with(&Sink::as_publisher(false), &mat)
      .expect("the stream runs")
      .subscribe(downstream.clone())
      .expect("subscribe");
    upstream.expect_subscription();
    let SubscriberEvent::OnSubscribe(downstream_subscription) = downstream.expect_event() else {
      panic!("expected OnSubscribe");
    };

    upstream.send_next(1);
    downstream_subscription.request(1).expect("request");
    let publisher_mismatch = catch_unwind(AssertUnwindSafe(|| {
      upstream.expect_event_pf(|event| matches!(event, PublisherEvent::Subscribe).then_some(()));
    }));
    assert!(publisher_mismatch.is_err(), "an unsuitable partial function on the publisher must fail");
    // Upstream `expectNextPF[String] { case e: String => e }` never matches an `Int` element.
    let subscriber_mismatch = catch_unwind(AssertUnwindSafe(|| {
      downstream.expect_next_pf(|_: &i32| None::<String>);
    }));
    assert!(subscriber_mismatch.is_err(), "an unsuitable partial function on the subscriber must fail");

    upstream.send_complete();
  });
}

/// `TestPublisherSubscriberSpec.scala:72-83`.
#[test]
fn properly_update_pending_request_in_expect_request() {
  let mat = materializer();
  let upstream = TestPublisher::<i32>::probe();
  let downstream = TestSubscriber::<i32>::manual_probe();

  Source::from_publisher(upstream.clone())
    .run_with(&Sink::from_subscriber(downstream.clone()), &mat)
    .expect("the stream runs");

  downstream.expect_subscription().request(10).expect("request");

  assert_eq!(upstream.expect_request(), 10);
  upstream.send_next(1);
  downstream.expect_next(1);
}

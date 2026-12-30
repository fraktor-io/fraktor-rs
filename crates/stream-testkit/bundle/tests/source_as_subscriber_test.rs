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

//! `Source::as_subscriber` with the island of the stream on the threads of a dispatcher and the publisher on
//! the thread of the test, so that either may come first.

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  boundary::{Publisher, Subscriber},
  dsl::{Sink, Source},
  error::{AbruptTerminationError, StreamError},
  sync::Arc,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher};

use crate::{
  scaladsl_pub_sub::sum,
  stage_blueprint::{await_result, await_some, head},
  stream_system::StreamSystem,
};

/// How often a case races with the threads of the system.
const RACES: usize = 50;

type Consumer = Arc<dyn Subscriber<i32>>;

/// The scenario of `HeadSinkSpec.scala:52-64`.
#[test]
fn gives_the_head_of_a_publisher_that_comes_later() {
  let system = StreamSystem::start();
  let probe = TestPublisher::manual_probe();
  let (subscriber, value) = Source::as_subscriber().to_mat(head(), Keep::both).run(&system).expect("the stream runs");
  probe.subscribe(subscriber).expect("the source takes the publisher");
  probe.expect_subscription();
  probe.expect_request();
  probe.send_next(42);
  assert_eq!(await_result(&value), 42);
  assert_eq!(probe.expect_event(), PublisherEvent::CancelSubscription);
}

#[test]
fn takes_every_element_whichever_side_comes_first() {
  let system = StreamSystem::start();
  for _ in 0..RACES {
    let (subscriber, value) = Source::as_subscriber().to_mat(sum(), Keep::both).run(&system).expect("the stream runs");
    let source = Source::from_vec((1..=40).collect()).to(Sink::from_subscriber(subscriber));
    source.run(&system).expect("the stream into the subscriber runs");
    assert_eq!(await_result(&value), 820);
  }
}

#[test]
fn makes_a_subscriber_for_each_run_of_the_blueprint() {
  let system = StreamSystem::start();
  let blueprint = Source::as_subscriber().to_mat(sum(), Keep::both);
  let runs: Vec<_> = (0..2).map(|_| blueprint.run(&system).expect("the stream runs")).collect();
  for (factor, (subscriber, _)) in (1..).zip(&runs) {
    let source = Source::from_vec(vec![factor, 2 * factor]).to(Sink::from_subscriber(subscriber.clone()));
    source.run(&system).expect("the stream into the subscriber runs");
  }
  assert_eq!(runs.iter().map(|(_, value)| await_result(value)).collect::<Vec<_>>(), [3, 6]);
}

#[test]
fn hears_of_an_end_whichever_side_comes_first() {
  type End = fn(&Consumer) -> Result<(), StreamError>;
  let ends: [(End, &str); 2] =
    [(|to| to.on_complete(), "head of empty stream"), (|to| to.on_error(StreamError::from_message("boom")), "boom")];
  let system = StreamSystem::start();
  for (end, message) in ends {
    for _ in 0..RACES {
      let (subscriber, value) =
        Source::as_subscriber().to_mat(head(), Keep::both).run(&system).expect("the stream runs");
      end(&subscriber).expect("the source takes the end");
      let failure = await_some("the end of the stream", || value.value()).expect_err("no element came");
      assert_eq!(failure.to_string(), message);
    }
  }
}

/// What becomes of a publisher that comes later still is not said here: in Pekko its subscription goes to an
/// actor that has stopped (`ActorGraphInterpreter.scala:190-193`).
#[test]
fn fails_abruptly_when_the_shutdown_comes_before_the_publisher() {
  for _ in 0..RACES {
    let system = StreamSystem::start();
    let (_subscriber, value) =
      Source::as_subscriber().to_mat(head::<i32>(), Keep::both).run(&system).expect("the stream runs");
    system.shutdown();
    let failure = await_some("the end of the stream", || value.value()).expect_err("no element came");
    assert!(failure.downcast_ref::<AbruptTerminationError>().is_some(), "{failure:?}");
  }
}

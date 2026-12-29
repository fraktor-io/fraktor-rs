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

//! How a `BoundedSourceQueue` in a running stream tells why the stream ended (#3625,
//! `BoundedSourceQueue.scala:64-74`, `BoundedSourceQueueSpec.scala:92-133`).

extern crate fraktor_actor;

#[expect(dead_code, reason = "the module is shared with `integration`, which uses the rest of it")]
mod stream_system;

use std::{
  env,
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  dsl::Source,
  error::{NoMoreElementsNeededError, StreamError},
  flow_control::queue::{BoundedQueueStage, BoundedSourceQueue, QueueOfferResult},
  graph_ops::{GraphFragment, GraphStage},
  operators::{MapStage, SourceStage},
  shape::Outlet,
  stage::{CreateContext, StageLogic},
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};
use stream_system::StreamSystem;

/// `Source.queue[Int](10)`.
struct Queue;

impl GraphStage for Queue {
  type Mat = BoundedSourceQueue<i32>;
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    BoundedQueueStage::new(10).create_logic_and_materialized_value(outlets[0], cx)
  }
}

/// Runs the queue through a `map` that fails on a negative element.
fn run(system: &StreamSystem) -> (BoundedSourceQueue<i32>, Arc<TestSubscriber<i32>>) {
  Source::from_graph(GraphFragment::from_stage(Queue))
    .via_stage(MapStage::new(|element: i32| {
      assert!(element >= 0, "oops");
      element
    }))
    .to_mat(TestSink::probe(), |queue, subscriber| (queue, subscriber))
    .run(system)
    .expect("the stream runs")
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 1.0).unwrap_or(1.0))
}

/// The error that `offer` answers with once the stream is over (`awaitAssert` of the original).
fn failure(queue: &BoundedSourceQueue<i32>) -> StreamError {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  loop {
    match queue.offer(1) {
      | QueueOfferResult::Failure(error) => return error,
      | answer => assert!(Instant::now() < deadline, "the queue does not fail, it answers {answer:?}"),
    }
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

/// The error that the subscriber gets and the one that `offer` answers with are the same.
#[test]
fn the_failure_of_a_map_behind_the_queue_is_the_answer_to_later_offers() {
  let system = StreamSystem::start();
  let (queue, subscriber) = run(&system);
  subscriber.request(2);
  assert!(matches!(queue.offer(7), QueueOfferResult::Enqueued));
  subscriber.expect_next(7);

  assert!(matches!(queue.offer(-1), QueueOfferResult::Enqueued));

  let cause = subscriber.expect_error();
  let error = failure(&queue);
  assert!(error.same_instance(&cause), "expected `{cause}`, got `{error}`");
  assert!(queue.is_completed());
}

#[test]
fn a_subscriber_that_cancels_is_the_answer_to_later_offers() {
  let system = StreamSystem::start();
  let (queue, subscriber) = run(&system);
  subscriber.cancel();

  let error = failure(&queue);
  assert!(error.downcast_ref::<NoMoreElementsNeededError>().is_some(), "got `{error}`");
}

#[test]
fn the_failure_of_the_holder_reaches_the_subscriber_and_later_offers() {
  let system = StreamSystem::start();
  let (queue, subscriber) = run(&system);
  let cause = StreamError::from_message("the queue failed");
  subscriber.request(1);
  queue.fail(cause.clone()).expect("the first end");

  assert!(subscriber.expect_error().same_instance(&cause));
  assert!(failure(&queue).same_instance(&cause));
}

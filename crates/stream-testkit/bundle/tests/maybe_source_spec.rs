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

//! Port of `stream-tests/.../scaladsl/MaybeSourceSpec.scala`.

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    boundary::Publisher,
    dsl::{Flow, Sink, Source},
    error::{AbruptStageTerminationError, StreamError},
    flow_control::{KillSwitch, KillSwitches},
    graph_ops::GraphFlow,
    operators::{
      basic_sources_sinks::{MaybePromise, SinkValue},
      AccumulateStage,
    },
    traversal::{Keep, NotUsed},
  },
};
use fraktor_stream_testkit::testkit::TestSubscriber;

use super::{
  stage_blueprint::{await_result, await_some, head},
  stream_system::StreamSystem,
};

/// `promise.future.futureValue shouldEqual None`.
fn expect_none(promise: &MaybePromise<i32>) {
  await_some("the promise", || promise.is_completed().then_some(()));
  assert!(promise.is_none(), "the promise has an element or failed: {:?}", promise.failure());
}

/// `Flow[Int].filter(_ => false)`. The operator belongs to `FlowWithContext`, so each element carries an
/// empty context through it.
fn drop_all() -> Flow<i32, i32, NotUsed> {
  let flow = FlowWithContext::as_source_with_context(|_: &i32| ()).filter(|_| false);
  flow.as_flow().via(Flow::from_function(|(element, ())| element))
}

/// `Sink.fold[Int, Int](0) { (acc, _) => acc + 1 }`.
fn counter_sink() -> Sink<i32, SinkValue<i32>> {
  let count = AccumulateStage::fold(0, |acc: &mut i32, _: i32| *acc += 1);
  Flow::from_graph(GraphFlow::from_flow_stage(count)).to_mat(head(), Keep::right).named("foldSink")
}

/// `MaybeSourceSpec.scala:30-45`.
#[test]
fn complete_materialized_promise_with_none_when_stream_cancels() {
  let mat = StreamSystem::start();
  let (f, never_pub) =
    Source::maybe().to_mat(Sink::as_publisher(false), Keep::both).run(&mat).expect("the stream runs");

  let c = TestSubscriber::<i32>::manual_probe();
  never_pub.subscribe(c.clone()).expect("subscribe");
  let subs = c.expect_subscription();

  subs.request(1000).expect("request");
  assert!(c.receive_within(Duration::from_millis(300)).is_empty(), "a signal without a completed promise");

  subs.cancel().expect("cancel");
  expect_none(&f);
}

/// `MaybeSourceSpec.scala:47-54`.
#[test]
fn complete_materialized_promise_with_none_when_stream_cancels_with_a_failure_cause() {
  let mat = StreamSystem::start();
  let switch = Flow::from_graph(GraphFlow::from_flow_stage(KillSwitches::single::<i32>()));
  let (promise, killswitch) =
    Source::maybe().via_mat(switch, Keep::both).to(Sink::ignore()).run(&mat).expect("the stream runs");
  killswitch.abort(StreamError::from_message("Boom"));
  expect_none(&promise);
}

/// `MaybeSourceSpec.scala:56-68`.
#[test]
fn allow_external_triggering_of_empty_completion() {
  let mat = StreamSystem::start();
  let (never_promise, counter_future) =
    Source::maybe().via(drop_all()).to_mat(counter_sink(), Keep::both).run(&mat).expect("the stream runs");

  // external cancellation
  assert!(never_promise.try_success(None));

  assert_eq!(await_result(&counter_future), 0);
}

/// `MaybeSourceSpec.scala:70-78`.
#[test]
fn allow_external_triggering_of_empty_completion_when_there_was_no_demand() {
  let mat = StreamSystem::start();
  let probe = TestSubscriber::<i32>::probe();
  let promise = Source::maybe().to(Sink::from_subscriber(probe.clone())).run(&mat).expect("the stream runs");

  // external cancellation
  probe.expect_subscription();
  assert!(promise.try_success(None));
  probe.expect_complete();
}

/// `MaybeSourceSpec.scala:80-90`.
#[test]
fn allow_external_triggering_of_non_empty_completion() {
  let mat = StreamSystem::start();
  let (never_promise, counter_future) = Source::maybe().to_mat(head(), Keep::both).run(&mat).expect("the stream runs");

  // external cancellation
  assert!(never_promise.try_success(Some(6)));

  assert_eq!(await_result(&counter_future), 6);
}

/// `MaybeSourceSpec.scala:92-104`.
#[test]
fn allow_external_triggering_of_on_error() {
  let mat = StreamSystem::start();
  let (never_promise, counter_future) =
    Source::maybe().to_mat(counter_sink(), Keep::both).run(&mat).expect("the stream runs");

  // external cancellation
  assert!(never_promise.try_failure(StreamError::from_message("Boom")));

  let error = await_some("the end of the stream", || counter_future.value()).expect_err("the stream fails");
  assert!(error.to_string().contains("Boom"), "unexpected error: {error}");
}

/// `MaybeSourceSpec.scala:106-119`.
#[test]
fn complete_materialized_future_when_materializer_is_shutdown() {
  let mat = StreamSystem::start();
  let (f, never_pub) =
    Source::maybe().to_mat(Sink::as_publisher(false), Keep::both).run(&mat).expect("the stream runs");

  let c = TestSubscriber::<i32>::manual_probe();
  never_pub.subscribe(c.clone()).expect("subscribe");
  c.expect_subscription();

  mat.shutdown();
  let error = await_some("the failure of the promise", || f.failure());
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "unexpected error: {error:?}");
}

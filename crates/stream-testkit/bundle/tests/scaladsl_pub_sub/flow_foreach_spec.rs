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

//! Port of `stream-tests/.../scaladsl/FlowForeachSpec.scala`.
//!
//! The channel of [`TestActor`] stands for `testActor`: it keeps the order in which the messages were sent.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::mpsc::{channel, Receiver, Sender},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::{
    sink::{ForeachSink, SinkCompletion},
    SinkStage,
  },
  shape::Inlet,
};
use fraktor_stream_testkit::testkit::TestPublisher;

use crate::{
  stage_blueprint::{await_some, StageBlueprint},
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

const WAIT: Duration = Duration::from_secs(3);

#[derive(Debug)]
struct RuntimeError(&'static str);

impl fmt::Display for RuntimeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for RuntimeError {}

#[derive(Debug, PartialEq)]
enum TestMessage<T> {
  Element(T),
  Done,
}

/// `testActor` and the messages that it has received.
struct TestActor<T> {
  sender: Sender<TestMessage<T>>,
  messages: Receiver<TestMessage<T>>,
}

impl<T: fmt::Debug + PartialEq + Send + 'static> TestActor<T> {
  fn new() -> Self {
    let (sender, messages) = channel();
    Self { sender, messages }
  }

  /// `runForeach(testActor ! _)`.
  fn run_foreach(&self, source: &Source<T>, mat: &StreamSystem) -> SinkCompletion {
    let sender = self.sender.clone();
    let tell = move |element| sender.send(TestMessage::Element(element)).expect("the test actor lives");
    source.run_with(&foreach(tell), mat).expect("the stream runs")
  }

  /// `future.foreach { _ => testActor ! "done" }`.
  fn tell_done_after(&self, future: &SinkCompletion) {
    await_end(future).expect("the stream succeeds");
    self.sender.send(TestMessage::Done).expect("the test actor lives");
  }

  fn expect_message(&self, expected: TestMessage<T>) {
    assert_eq!(self.messages.recv_timeout(dilated(WAIT)), Ok(expected));
  }
}

/// `Sink.foreach(f)`.
fn foreach<T: Send + 'static>(f: impl Fn(T) + Send + Sync + 'static) -> Sink<T, SinkCompletion> {
  let sink = ForeachSink::new(f);
  let stage = StageBlueprint::new(
    (1, 0),
    |stage| Inlet::new(stage, 0),
    move |ins, _, cx| sink.create_logic_and_materialized_value(ins[0], cx),
  );
  Sink::from_graph(GraphFragment::from_stage(stage))
}

fn await_end(future: &SinkCompletion) -> Result<(), StreamError> {
  await_some("the end of the stream", || future.value())
}

/// `FlowForeachSpec.scala:30-38`.
#[test]
fn call_the_procedure_for_each_element() {
  let mat = StreamSystem::start();
  let test_actor = TestActor::new();
  let future = test_actor.run_foreach(&Source::from_vec(vec![1, 2, 3]), &mat);
  test_actor.tell_done_after(&future);
  test_actor.expect_message(TestMessage::Element(1));
  test_actor.expect_message(TestMessage::Element(2));
  test_actor.expect_message(TestMessage::Element(3));
  test_actor.expect_message(TestMessage::Done);
}

/// `FlowForeachSpec.scala:40-45`.
#[test]
fn complete_the_future_for_an_empty_stream() {
  let mat = StreamSystem::start();
  let test_actor = TestActor::<String>::new();
  let future = test_actor.run_foreach(&Source::from_vec(Vec::new()), &mat);
  test_actor.tell_done_after(&future);
  test_actor.expect_message(TestMessage::Done);
}

/// `FlowForeachSpec.scala:47-57`.
#[test]
fn yield_the_first_error() {
  let mat = StreamSystem::start();
  let test_actor = TestActor::<i32>::new();
  let p = TestPublisher::<i32>::manual_probe();
  let future = test_actor.run_foreach(&Source::from_publisher(p.clone()), &mat);
  p.expect_subscription();
  p.expect_request();
  let rte = StreamError::from_error(RuntimeError("ex"));
  p.send_error(rte.clone());
  let error = await_end(&future).expect_err("the stream fails");
  assert!(error.same_instance(&rte), "unexpected error: {error}");
  assert!(test_actor.messages.try_recv().is_err(), "the procedure ran without an element");
}

/// `FlowForeachSpec.scala:59-63`. A panic stands for the exception, and its text for the exception's equality.
#[test]
fn complete_future_with_failure_when_function_throws() {
  let mat = StreamSystem::start();
  let sink = foreach(|_: i32| panic!("Boom!"));
  let future = Source::single(1).run_with(&sink, &mat).expect("the stream runs");
  assert_eq!(await_end(&future).expect_err("the stream fails").to_string(), "Boom!");
}

// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowOnCompleteSpec.scala` (#1889).

extern crate fraktor_actor;

use std::{error::Error, fmt, sync::Arc};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::{AbruptTerminationError, StreamError},
};
use fraktor_stream_testkit::testkit::TestPublisher;

use super::{
  stream_system::StreamSystem,
  test_actor::{TellEnd, TestActor},
};

#[derive(Debug)]
struct RuntimeError(&'static str);

impl fmt::Display for RuntimeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for RuntimeError {}

/// `Source.fromPublisher(p).to(Sink.onComplete[Int](onCompleteProbe.ref ! _)).run()(mat)`.
fn run_on_complete(probe: &TestActor<String>, mat: &StreamSystem) -> Arc<TestPublisher<i32>> {
  let p = TestPublisher::<i32>::manual_probe();
  Source::from_publisher(p.clone()).to(Sink::on_complete(probe.tell_end())).run(mat).expect("the stream runs");
  p.expect_subscription();
  p.expect_request();
  p
}

/// `FlowOnCompleteSpec.scala:69-84`: a stream whose `map`, `foreach` and future all tell the probe.
fn run_transform_and_foreach(probe: &TestActor<String>, mat: &StreamSystem) -> (Arc<TestPublisher<i32>>, TellEnd) {
  let (map, foreach) = (probe.tell_element(), probe.tell_element());
  let mapped = Flow::from_function(move |x: i32| {
    map(format!("map-{x}"));
    x
  });
  let sink = Sink::foreach(move |x| foreach(format!("foreach-{x}")));
  probe.run_from_publisher(|source| source.clone().via(mapped).run_with(&sink, mat).expect("the stream runs"))
}

/// `FlowOnCompleteSpec.scala:33-43`.
#[test]
fn invoke_callback_on_normal_completion() {
  let (mat, probe) = (StreamSystem::start(), TestActor::new());
  let p = run_on_complete(&probe, &mat);
  p.send_next(42);
  probe.expect_no_message();
  p.send_complete();
  probe.expect_success();
}

/// `FlowOnCompleteSpec.scala:45-55`.
#[test]
fn yield_the_first_error() {
  let (mat, probe) = (StreamSystem::start(), TestActor::new());
  let p = run_on_complete(&probe, &mat);
  let ex = StreamError::from_error(RuntimeError("ex"));
  p.send_error(ex.clone());
  probe.expect_failure(&ex);
  probe.expect_no_message();
}

/// `FlowOnCompleteSpec.scala:57-66`.
#[test]
fn invoke_callback_for_an_empty_stream() {
  let (mat, probe) = (StreamSystem::start(), TestActor::new());
  let p = run_on_complete(&probe, &mat);
  p.send_complete();
  probe.expect_success();
  probe.expect_no_message();
}

/// `FlowOnCompleteSpec.scala:68-90`.
#[test]
fn invoke_callback_after_transform_and_foreach_steps() {
  let (mat, probe) = (StreamSystem::start(), TestActor::new());
  let steps = ["map-42", "foreach-42"].map(String::from);

  // The future stays pending until the upstream completes.
  let (p, end) = run_transform_and_foreach(&probe, &mat);
  probe.expect_no_message();
  p.send_next(42);
  steps.iter().for_each(|step| probe.expect_element(step));
  probe.expect_no_message();
  end.expect_pending();
  p.send_complete();
  probe.expect_success();

  // As in Pekko, the upstream completes without waiting for the steps of its element.
  let (p, _end) = run_transform_and_foreach(&probe, &mat);
  p.send_next(42);
  p.send_complete();
  steps.iter().for_each(|step| probe.expect_element(step));
  probe.expect_success();
}

/// `FlowOnCompleteSpec.scala:92-103`.
#[test]
fn yield_error_on_abrupt_termination() {
  let (mat, probe) = (StreamSystem::start(), TestActor::new());
  let _p = run_on_complete(&probe, &mat);
  mat.shutdown();
  let error = probe.expect_error();
  // The input boundary fails first (`ActorGraphInterpreter.scala:887-906`), so the stage gets its error.
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "unexpected error: {error}");
  probe.expect_no_message();
}

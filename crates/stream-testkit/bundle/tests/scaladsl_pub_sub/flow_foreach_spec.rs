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
//! The source of `:30-45` does not wait for the callback of the future, so the callback can come from the first
//! poll. Both cases therefore run a second stream, whose publisher waits until the callback is registered.

extern crate fraktor_actor;

use std::{error::Error, fmt, panic::panic_any};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  operators::sink::SinkCompletion,
};

use crate::{stage_blueprint::await_some, stream_system::StreamSystem, test_actor::TestActor};

/// `RuntimeException` (`FlowForeachSpec.scala:54`), and its subclass `TE` (`Utils.scala:31`), a case class: two
/// are equal when their messages are.
#[derive(Debug, PartialEq)]
struct RuntimeError(&'static str);

impl fmt::Display for RuntimeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for RuntimeError {}

/// `source.runForeach(testActor ! _)`.
fn run_foreach<T>(source: &Source<T>, test_actor: &TestActor<T>, mat: &StreamSystem) -> SinkCompletion
where
  T: fmt::Debug + PartialEq + Send + 'static,
{
  source.run_with(&Sink::foreach(test_actor.tell_element()), mat).expect("the stream runs")
}

/// `FlowForeachSpec.scala:30-38`.
#[test]
fn call_the_procedure_for_each_element() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::new());
  let _end = test_actor.tell_end_of(run_foreach(&Source::from_vec(vec![1, 2, 3]), &test_actor, &mat));
  (1..=3).for_each(|element| test_actor.expect_element(&element));
  test_actor.expect_success();

  let (p, end) = test_actor.run_from_publisher(|source| run_foreach(source, &test_actor, &mat));
  (1..=3).for_each(|element| p.send_next(element));
  (1..=3).for_each(|element| test_actor.expect_element(&element));
  test_actor.expect_no_message();
  end.expect_pending();
  p.send_complete();
  test_actor.expect_success();
}

/// `FlowForeachSpec.scala:40-45`.
#[test]
fn complete_the_future_for_an_empty_stream() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<String>::new());
  let _end = test_actor.tell_end_of(run_foreach(&Source::empty(), &test_actor, &mat));
  test_actor.expect_success();

  let (p, _end) = test_actor.run_from_publisher(|source| run_foreach(source, &test_actor, &mat));
  test_actor.expect_no_message();
  p.send_complete();
  test_actor.expect_success();
}

/// `FlowForeachSpec.scala:47-57`.
#[test]
fn yield_the_first_error() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<i32>::new());
  let (p, _end) = test_actor.run_from_publisher(|source| run_foreach(source, &test_actor, &mat));
  let rte = StreamError::from_error(RuntimeError("ex"));
  p.send_error(rte.clone());
  test_actor.expect_failure(&rte);
  test_actor.expect_no_message();
}

/// `FlowForeachSpec.scala:59-63`. `Map` fails the stream with the exception that it has caught (`Ops.scala:75-78`),
/// so the error is also the same instance.
#[test]
fn complete_future_with_failure_when_function_throws() {
  let mat = StreamSystem::start();
  let error = StreamError::from_error(RuntimeError("Boom!"));
  let thrown = error.clone();
  let sink = Sink::foreach(move |_: i32| panic_any(thrown.clone()));
  let future = Source::single(1).run_with(&sink, &mat).expect("the stream runs");
  let failure = await_some("the end of the stream", || future.value()).expect_err("the stream fails");
  assert_eq!(failure.downcast_ref(), Some(&RuntimeError("Boom!")), "{failure:?}");
  assert!(failure.same_instance(&error), "expected the thrown instance, got another {failure:?}");
}

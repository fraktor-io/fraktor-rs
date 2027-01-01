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

//! Port of `stream-tests/.../scaladsl/FlowWireTapSpec.scala` (#1889).
//!
//! The source of `:36-41` does not wait for the callback of the future, so the callback can come from the first
//! poll. That case therefore runs a second stream, whose publisher waits until the callback is registered.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  operators::sink::SinkCompletion,
  traversal::NotUsed,
};

use super::{stream_system::StreamSystem, test_actor::TestActor};

macro_rules! test_error {
  ($name:ident) => {
    #[derive(Debug)]
    struct $name(&'static str);

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
      }
    }

    impl Error for $name {}
  };
}

/// `source.wireTap(testActor ! _).runWith(Sink.ignore)`.
fn run_wire_tap<T>(source: &Source<T>, test_actor: &TestActor<T>, mat: &StreamSystem) -> SinkCompletion
where
  T: Clone + fmt::Debug + PartialEq + Send + Sync + 'static,
{
  let tapped = source.clone().wire_tap_foreach(test_actor.tell_element());
  tapped.run_with(&Sink::ignore(), mat).expect("the stream runs")
}

/// `FlowWireTapSpec.scala:29-34`.
#[test]
fn call_the_procedure_for_each_element() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<i32>::new());
  let _end = test_actor.tell_end_of(run_wire_tap(&Source::from_vec((1..=100).collect()), &test_actor, &mat));
  for i in 1..=100 {
    test_actor.expect_element(&i);
  }
  test_actor.expect_success();
}

/// `FlowWireTapSpec.scala:36-41`.
#[test]
fn complete_the_future_for_an_empty_stream() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<String>::new());
  let _end = test_actor.tell_end_of(run_wire_tap(&Source::empty(), &test_actor, &mat));
  test_actor.expect_success();

  let (p, _end) = test_actor.run_from_publisher(|source| run_wire_tap(source, &test_actor, &mat));
  test_actor.expect_no_message();
  p.send_complete();
  test_actor.expect_success();
}

/// `FlowWireTapSpec.scala:43-53`.
#[test]
fn yield_the_first_error() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<i32>::new());
  let (p, _end) = test_actor.run_from_publisher(|source| run_wire_tap(source, &test_actor, &mat));
  let ex = StreamError::from_error(TestError("ex"));
  p.send_error(ex.clone());
  test_actor.expect_failure(&ex);
}

/// `FlowWireTapSpec.scala:55-59`.
#[test]
fn not_cause_subsequent_stages_to_be_failed_if_throws() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<i32>::new());
  let panics = Source::single(1).wire_tap_foreach(|_| panic!("Boom!"));
  let _end = test_actor.tell_end_of(panics.run_with(&Sink::ignore(), &mat).expect("the stream runs"));
  test_actor.expect_success();

  let fails = Source::single(1).try_wire_tap_foreach(|_| Err(TestError("Boom!")));
  let _end = test_actor.tell_end_of(fails.run_with(&Sink::ignore(), &mat).expect("the stream runs"));
  test_actor.expect_success();
}

/// The junction gives an element to its main outlet first (`Graph.scala:795-803`).
#[test]
fn call_the_procedure_after_the_element_has_gone_on() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<i32>::new());
  let order = Arc::new(Mutex::new(Vec::new()));
  let (beside, main) = (order.clone(), order.clone());
  let tapped =
    Source::from_vec(vec![1, 2, 3]).wire_tap_foreach(move |element| beside.lock().unwrap().push(("tap", element)));
  let sink = Sink::foreach(move |element| main.lock().unwrap().push(("main", element)));
  let _end = test_actor.tell_end_of(tapped.run_with(&sink, &mat).expect("the stream runs"));
  test_actor.expect_success();
  let expected = [("main", 1), ("tap", 1), ("main", 2), ("tap", 2), ("main", 3), ("tap", 3)];
  assert_eq!(*order.lock().unwrap(), expected);
}

/// The tap can neither hold the main flow back nor cancel it (`Graph.scala:812-835`). `Sink.head` cancels in the
/// interpreter of the stream, while elements are left.
#[test]
fn go_on_without_a_sink_that_never_asks_or_leaves() {
  let (mat, test_actor) = (StreamSystem::start(), TestActor::<i32>::new());
  let sinks: [Sink<i32, NotUsed>; 2] =
    [Sink::never().map_materialized_value(|_| NotUsed), Sink::head().map_materialized_value(|_| NotUsed)];
  for sink in sinks {
    let tapped = Source::from_vec((1..=6).collect()).wire_tap(sink);
    let main = Sink::foreach(test_actor.tell_element());
    let _end = test_actor.tell_end_of(tapped.run_with(&main, &mat).expect("the stream runs"));
    for element in 1..=6 {
      test_actor.expect_element(&element);
    }
    test_actor.expect_success();
  }
}

test_error!(TestError);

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

use fraktor_stream_kernel::kernel::traversal::NotUsed;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::{
    sink::{ForeachSink, SinkCompletion},
    FlowStage, WireTapStage,
  },
  shape::{FlowShape, Inlet, Outlet},
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

use super::{stage_blueprint::StageBlueprint, stream_system::StreamSystem, test_actor::TestActor};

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

/// `Sink.ignore`, which materializes the end of the stream.
fn ignore_sink<T: Send + 'static>() -> ForeachSink<T> {
  ForeachSink::new(drop)
}

fn outcome_of(outcome: &SinkCompletion) -> Option<Result<(), String>> {
  outcome.value().map(|end| end.map_err(|e| e.to_string()))
}

/// `source.wireTap(testActor ! _).runWith(Sink.ignore)`.
fn run_wire_tap<T>(source: &Source<T>, test_actor: &TestActor<T>, mat: &StreamSystem) -> SinkCompletion
where
  T: Clone + fmt::Debug + PartialEq + Send + Sync + 'static,
{
  let tell = test_actor.tell_element();
  let tap = WireTapStage::new(move |element: &T| tell(element.clone()));
  let wire_tap: Flow<T, T, NotUsed> = Flow::from_graph(GraphFragment::from_stage(StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    move |ins, outs, cx| tap.create_logic_and_materialized_value(ins[0], outs[0], cx),
  )));
  source.clone().via(wire_tap).run_with(&Sink::ignore(), mat).expect("the stream runs")
}

#[test]
fn call_the_procedure_for_each_element() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let tap_seen = seen.clone();
  let sink = ignore_sink::<i32>();
  let tap = WireTapStage::new(move |x: &i32| tap_seen.lock().unwrap().push(*x));
  let (_probe, outcome) = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    (1..=100).map(Ok).collect(),
    vec![Arc::new(tap) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
  assert_eq!(*seen.lock().unwrap(), (1..=100).collect::<Vec<_>>());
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

#[test]
fn not_cause_subsequent_stages_to_be_failed_if_throws() {
  let sink = ignore_sink::<i32>();
  let (_probe, outcome) = LinearStreamProbe::<i32, i32>::scripted_to_sink(
    vec![Ok(1)],
    vec![Arc::new(WireTapStage::new(|_: &i32| panic!("Boom!"))) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &sink,
    &Attributes::none(),
  );
  assert_eq!(outcome_of(&outcome), Some(Ok(())));
}

test_error!(TestError);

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

//! Port of `stream-tests/.../scaladsl/FlowTakeWhileSpec.scala` (Pekko v2.0.0).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes, dsl::Source, operators::basic_sources_sinks::TakeLastSink, supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSink, TestSubscriber};

use crate::{
  from_materialization_spec::{await_value, sink_of},
  stream_system::StreamSystem,
};

/// Runs `source.runWith(TestSink())` and then `case`. All stages stop (`StreamSpec.scala:46-73`).
fn with_probe(source: &Source<i32>, case: impl FnOnce(&TestSubscriber<i32>)) {
  let mat = StreamSystem::start();
  StreamTestKit::assert_all_stages_stopped(&mat, || {
    case(&source.run_with(&TestSink::probe(), &mat).expect("the stream runs"));
  });
}

/// `FlowTakeWhileSpec.scala:28-30`.
#[test]
fn take_while_predicate_is_true() {
  let source = Source::from_vec(vec![1, 2, 3, 4]).take_while(|a| *a < 3, false);
  with_probe(&source, |probe| {
    probe.request(3).expect_next(1).expect_next(2).expect_complete();
  });
}

/// `FlowTakeWhileSpec.scala:32-34`.
#[test]
fn complete_the_future_for_an_empty_stream() {
  let source = Source::<i32>::empty().take_while(|a| *a < 2, false);
  with_probe(&source, |probe| {
    probe.request(1).expect_complete();
  });
}

/// `FlowTakeWhileSpec.scala:36-41`.
#[test]
fn can_be_used_to_implemented_take_until() {
  let mat = StreamSystem::start();
  let words = StreamTestKit::assert_all_stages_stopped(&mat, || {
    let source = Source::from_vec(vec!["message", "message", "DONE", "unexpected"]).take_until(|word| *word == "DONE");
    await_value(&source.run_with(&sink_of(TakeLastSink::<&str>::new(usize::MAX)), &mat).expect("the stream runs"))
  });
  assert_eq!(words.expect("a value"), ["message", "message", "DONE"]);
}

/// `FlowTakeWhileSpec.scala:43-53`.
#[test]
fn continue_if_error() {
  let source = Source::from_vec(vec![1, 2, 3, 4])
    .take_while(|a| if *a == 3 { panic!("test") } else { true }, false)
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  with_probe(&source, |probe| {
    probe.request(4).expect_next(1).expect_next(2).expect_next(4).expect_complete();
  });
}

/// `FlowTakeWhileSpec.scala:55-61`.
#[test]
fn emit_the_element_that_caused_the_predicate_to_return_false_and_then_no_more_with_inclusive_set() {
  let source = Source::from_vec((1..=10).collect()).take_while(|a| *a < 3, true);
  with_probe(&source, |probe| {
    probe.request(4).expect_next(1).expect_next(2).expect_next(3).expect_complete();
  });
}

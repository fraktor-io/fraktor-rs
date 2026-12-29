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

//! Port of `stream-tests/.../scaladsl/FlowDropRepeatedSpec.scala` (Pekko v2.0.0).
//!
//! `dropRepeated` is an operator of `FlowWithContext` only, so the elements carry an empty context.

extern crate fraktor_actor;

use std::{error::Error, fmt, panic::panic_any};

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    attributes::Attributes,
    dsl::{Flow, Source},
    supervision::SupervisionDecider,
    traversal::NotUsed,
  },
};
use fraktor_stream_testkit::testkit::TestSink;

use crate::stream_system::StreamSystem;

/// `TE` (`FlowDropRepeatedSpec.scala:27-29`).
#[derive(Debug)]
struct TestError;

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("TE")
  }
}

impl Error for TestError {}

type Paired = FlowWithContext<i32, i32, ()>;

/// `StreamSpec("pekko.stream.materializer.initial-input-buffer-size = 2")`
/// (`FlowDropRepeatedSpec.scala:24-26`). The maximum stays at the 16 of `reference.conf:18`.
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"))
}

/// An operator of `FlowWithContext` on elements without a context.
fn on_elements(operator: impl FnOnce(Paired) -> Paired) -> Flow<i32, i32, NotUsed> {
  operator(FlowWithContext::as_source_with_context(|_: &i32| ()))
    .as_flow()
    .via(Flow::from_function(|(element, ())| element))
}

/// `(a, b) => if (b == 2) throw TE else a == b`.
fn fail_on_two(a: i32, b: i32) -> bool {
  if b == 2 {
    panic_any(TestError);
  }
  a == b
}

fn drop_repeated_under(decider: SupervisionDecider) -> Source<i32> {
  Source::from_vec(vec![1, 2, 2, 3, 3, 1, 4])
    .via(on_elements(|flow| flow.drop_repeated_with(|a, b| fail_on_two(*a, *b))))
    .with_attributes(Attributes::supervision_strategy(decider))
}

/// `source.runWith(TestSink[Int]()).request(demand).expectNext(..).expectComplete()`.
fn expect_elements(source: &Source<i32>, demand: i64, expected: &[i32]) {
  let mat = stream_system();
  let probe = source.run_with(&TestSink::probe(), &mat).expect("the stream runs");
  probe.request(demand).expect_next_n_elements(expected.iter().copied()).expect_complete();
}

/// A DropRepeated must: remove duplicated elements (`FlowDropRepeatedSpec.scala:33-40`).
#[test]
fn remove_duplicated_elements() {
  let source = Source::from_vec(vec![1, 2, 2, 3, 3, 1, 4]).via(on_elements(FlowWithContext::drop_repeated));
  expect_elements(&source, 7, &[1, 2, 3, 1, 4]);
}

/// A DropRepeated must: only distinct with the previous element (`FlowDropRepeatedSpec.scala:42-49`).
#[test]
fn only_distinct_with_the_previous_element() {
  let distinct = on_elements(|flow| flow.drop_repeated_with(|a, b| a == b));
  expect_elements(&Source::from_vec(vec![1, 2, 2, 3, 2, 3]).via(distinct), 6, &[1, 2, 3, 2, 3]);
}

/// A DropRepeated must: continue if error (`FlowDropRepeatedSpec.scala:51-62`).
#[test]
fn continue_if_error() {
  expect_elements(&drop_repeated_under(SupervisionDecider::resuming()), 7, &[1, 3, 1, 4]);
}

/// A DropRepeated must: restart if error (`FlowDropRepeatedSpec.scala:64-75`).
#[test]
fn restart_if_error() {
  expect_elements(&drop_repeated_under(SupervisionDecider::restarting()), 6, &[1, 2, 3, 1, 4]);
}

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

//! Port of `stream-tests/.../impl/fusing/InterpreterSupervisionSpec.scala` (#1886).
//!
//! The stages are the production operators. An exception that the original throws from a function is an `Err` here.
//!
//! One case is open: "fail when Expand `expander` throws" (`InterpreterSupervisionSpec.scala:175`). Pekko only asks
//! `hasNext` when an element arrives without demand and fails at the next pull (`Ops.scala:1253-1262,1276-1293`).
//! `ExpandStage` has no `hasNext` to ask, so it takes the next element at once and fails when the element arrives.

extern crate fraktor_actor;

use std::{error::Error, fmt, iter, sync::LazyLock};

use fraktor_stream_kernel::kernel::{
  dsl::Flow,
  error::StreamError,
  graph_ops::GraphFlow,
  operators::{expand::ExpandStage, MapStage},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};

use super::interpreter_spec::{cancel, expand, grouped, on_complete, on_error, on_next, request_one, OneBounded};

/// `new Exception("TEST") with NoStackTrace`, printed as `TE`.
#[derive(Debug)]
struct TestError;

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("TE")
  }
}

impl Error for TestError {}

/// `val TE` (`InterpreterSupervisionSpec.scala:25`): the one instance that the stages throw and the events hold.
static TE: LazyLock<StreamError> = LazyLock::new(|| StreamError::from_error(TestError));

fn map(f: impl Fn(i32) -> i32 + Send + Sync + 'static) -> Flow<i32, i32, NotUsed> {
  Flow::from_function(f)
}

/// `Map(x => if (fails(x)) throw TE else f(x))`.
fn map_unless(
  fails: impl Fn(i32) -> bool + Send + Sync + 'static,
  f: impl Fn(i32) -> i32 + Send + Sync + 'static,
) -> Flow<i32, i32, NotUsed> {
  let checked = MapStage::try_new(move |x| if fails(x) { Err(TE.clone()) } else { Ok(f(x)) });
  Flow::from_graph(GraphFlow::from_flow_stage(checked))
}

/// `Iterator(in) ++ Iterator.continually(-math.abs(in))`.
fn once_then_negated(x: i32) -> impl Iterator<Item = Result<i32, StreamError>> {
  iter::once(Ok(x)).chain(iter::repeat_with(move || Ok(-x.abs())))
}

/// Interpreter error handling must: handle external failure (`InterpreterSupervisionSpec.scala:31`).
#[test]
fn handle_external_failure() {
  let mut s = OneBounded::new(map(|x| x + 1));
  s.expect_events(&[]);
  s.on_error(TE.clone());
  s.expect_events(&[on_error(&TE)]);
}

/// Interpreter error handling must: emit failure when op throws (`InterpreterSupervisionSpec.scala:38`).
#[test]
fn emit_failure_when_op_throws() {
  let mut s = OneBounded::new(map_unless(|x| x == 0, |x| x));
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[on_next(2)]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0); // boom
  s.expect_events(&[cancel(&TE), on_error(&TE)]);
}

/// Interpreter error handling must: emit failure when op throws in middle of the chain (`InterpreterSupervisionSpec.scala:50`).
#[test]
fn emit_failure_when_op_throws_in_middle_of_the_chain() {
  let mut s = OneBounded::new(map(|x| x + 1).via(map_unless(|x| x == 0, |x| x + 10)).via(map(|x| x + 100)));
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[on_next(113)]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(-1); // boom
  s.expect_events(&[cancel(&TE), on_error(&TE)]);
}

/// Interpreter error handling must: resume when Map throws (`InterpreterSupervisionSpec.scala:66`).
#[test]
fn resume_when_map_throws() {
  let mut s = OneBounded::with_decider(SupervisionDecider::resuming(), map_unless(|x| x == 0, |x| x));
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[on_next(2)]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0); // boom
  s.expect_events(&[request_one()]);
  s.on_next(3);
  s.expect_events(&[on_next(3)]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(0); // boom
  s.expect_events(&[request_one()]);
  s.on_next(4);
  s.expect_events(&[on_next(4)]);
}

/// Interpreter error handling must: resume when Map throws in middle of the chain (`InterpreterSupervisionSpec.scala:92`).
#[test]
fn resume_when_map_throws_in_middle_of_the_chain() {
  let mut s = OneBounded::with_decider(
    SupervisionDecider::resuming(),
    map(|x| x + 1).via(map_unless(|x| x == 0, |x| x + 10)).via(map(|x| x + 100)),
  );
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[on_next(113)]);
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(-1); // boom
  s.expect_events(&[request_one()]);
  s.on_next(3);
  s.expect_events(&[on_next(114)]);
}

/// Interpreter error handling must: resume when Map throws before Grouped (`InterpreterSupervisionSpec.scala:112`).
#[test]
fn resume_when_map_throws_before_grouped() {
  let mut s = OneBounded::with_decider(
    SupervisionDecider::resuming(),
    map(|x| x + 1).via(map_unless(|x| x <= 0, |x| x + 10)).via(grouped(3)),
  );
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[request_one()]);
  s.on_next(-1); // boom
  s.expect_events(&[request_one()]);
  s.on_next(3);
  s.expect_events(&[request_one()]);
  s.on_next(4);
  s.expect_events(&[on_next([13, 14, 15])]);
}

/// Interpreter error handling must: complete after resume when Map throws before Grouped (`InterpreterSupervisionSpec.scala:133`).
#[test]
fn complete_after_resume_when_map_throws_before_grouped() {
  let mut s = OneBounded::with_decider(
    SupervisionDecider::resuming(),
    map(|x| x + 1).via(map_unless(|x| x <= 0, |x| x + 10)).via(grouped(1000)),
  );
  s.request_one();
  s.expect_events(&[request_one()]);
  s.on_next(2);
  s.expect_events(&[request_one()]);
  s.on_next(-1); // boom
  s.expect_events(&[request_one()]);
  s.on_next(3);
  s.expect_events(&[request_one()]);
  s.on_complete();
  s.expect_events(&[on_next([13, 14]), on_complete()]);
}

/// Interpreter error handling must: fail when Expand `seed` throws (`InterpreterSupervisionSpec.scala:154`).
#[test]
fn fail_when_expand_seed_throws() {
  let mut s =
    OneBounded::new(expand(ExpandStage::try_new(|x| if x == 2 { Err(TE.clone()) } else { Ok(once_then_negated(x)) })));
  s.expect_events(&[request_one()]);
  s.on_next(1);
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one(), on_next(1)]);
  s.request_one();
  s.expect_events(&[on_next(-1)]);
  s.request_one();
  s.expect_events(&[on_next(-1)]);
  s.on_next(2); // boom
  s.expect_events(&[on_error(&TE), cancel(&TE)]);
}

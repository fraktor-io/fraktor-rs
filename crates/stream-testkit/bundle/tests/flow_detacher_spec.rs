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

//! Port of `stream-tests/.../scaladsl/FlowDetacherSpec.scala` (Pekko v2.0.0, #1888, #4022).
//!
//! Each case materializes the `Detacher` stage on an actor system, as `detach` does
//! (`GraphStages.scala:95-132`).

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{Detacher, GraphFragment},
  operators::MapStage,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::TestSink;

use super::{
  stage_blueprint::{await_result, await_some_within},
  stream_system::StreamSystem,
};

/// `Flow[Int].detach`.
fn detach() -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFragment::from_stage(Detacher::new()))
}

/// A Detacher must: pass through all elements (`FlowDetacherSpec.scala:27-29`).
#[test]
fn detacher_passes_elements_through_in_order() {
  let all: Vec<i32> = (1..=100).collect();
  let system = StreamSystem::start();
  let result = Source::from_vec(all.clone()).via(detach()).run_with(&Sink::seq(), &system).expect("the stream runs");
  assert_eq!(await_result(&result), all);
}

/// A Detacher must: pass through failure (`FlowDetacherSpec.scala:31-38`).
#[test]
fn detacher_passes_upstream_failure_through() {
  let ex = StreamError::from_message("buh");
  let thrown = ex.clone();
  let system = StreamSystem::start();
  let result = Source::from_vec((1..=100).collect())
    .via_stage(MapStage::try_new(move |x: i32| if x == 50 { Err(thrown.clone()) } else { Ok(x) }))
    .via(detach())
    .run_with(&Sink::seq(), &system)
    .expect("the stream runs");
  let failure =
    await_some_within(Duration::from_secs(2), "the failure", || result.value()).expect_err("the stream fails");
  assert!(failure.same_instance(&ex), "expected `{ex}`, got `{failure}`");
}

/// A Detacher must: emit the last element when completed without demand (`FlowDetacherSpec.scala:40-48`).
///
/// The upstream has completed before the first demand. The completion of the stream after the element
/// comes from `onPull` (`GraphStages.scala:115-122`), which Pekko's case does not look at.
#[test]
fn detacher_holds_last_element_across_upstream_completion_until_pulled() {
  let system = StreamSystem::start();
  let probe = Source::single(42).via(detach()).run_with(&TestSink::probe(), &system).expect("the stream runs");
  probe.expect_subscription();
  let early = probe.receive_within(Duration::from_millis(500));
  assert!(early.is_empty(), "{} event(s) came before the first demand", early.len());
  probe.request(1).expect_next(42).expect_complete();
}

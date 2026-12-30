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

//! Port of `stream-tests/.../scaladsl/FlowMapConcatSpec.scala`.
//!
//! There is no `Flow.mapConcat` (`Flow.scala:1159`) and no stage of its own (`MapConcat.scala:36-88`) yet, so the node
//! stays red. The cases run `FlowWithContext::map_concat`, through which each element carries an empty context. In
//! Pekko that operator is built on `Flow.mapConcat` (`FlowWithContextOps.scala:437-440`).

extern crate fraktor_actor;

use std::{iter::repeat_n, ops::RangeInclusive, thread::sleep, time::Duration};

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  operators::MapStage,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{Script, TestSink, TestSubscriber};

use super::{scripted_test::run_script, stream_system::StreamSystem, stream_test_kit_spec::dilated};

/// `TestConfig.RandomTestRange` with its default of ten tests (`TestConfig.scala:17-18`).
const RANDOM_TEST_RANGE: RangeInclusive<i32> = 1..=10;

fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid buffer"))
}

/// `mapConcat(f)`.
fn map_concat<T, It>(f: impl Fn(T) -> It + Send + Sync + 'static) -> Flow<T, i32, NotUsed>
where
  T: Send + 'static,
  It: IntoIterator<Item = i32> + 'static,
  It::IntoIter: Send + 'static,
{
  let flow = FlowWithContext::as_source_with_context(|_: &T| ()).map_concat(f);
  flow.as_flow().via(Flow::from_function(|(element, ())| element))
}

/// Runs the script of the first two cases, where each `x` comes out `x` times, through `mapConcat(f)`.
fn run_repeating_script<It>(f: fn(i32) -> It)
where
  It: IntoIterator<Item = i32> + 'static,
  It::IntoIter: Send + 'static,
{
  let system = stream_system();
  for _ in RANDOM_TEST_RANGE {
    let script = Script::new([
      (vec![0], vec![]),
      (vec![1], vec![1]),
      (vec![2], vec![2, 2]),
      (vec![3], vec![3, 3, 3]),
      (vec![2], vec![2, 2]),
      (vec![1], vec![1]),
    ]);
    run_script(&system, script, |flow| flow.via(map_concat(f)));
  }
}

/// Runs `Source(1 to 5)` through a resuming `mapConcat(f)`, where `f` fails for 3.
fn assert_resumes<It>(f: fn(i32) -> It)
where
  It: IntoIterator<Item = i32> + 'static,
  It::IntoIter: Send + 'static,
{
  Source::from_vec((1..=5).collect())
    .via(map_concat(f))
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()))
    .run_with(&TestSink::probe(), &stream_system())
    .expect("the stream runs")
    .request(4)
    .expect_next_n_elements([1, 2, 4, 5])
    .expect_complete();
}

/// A MapConcat must: map and concat (`FlowMapConcatSpec.scala:30-39`).
#[test]
fn map_and_concat() {
  run_repeating_script(|x| (1..=x).map(|_| x).collect::<Vec<i32>>());
}

/// A MapConcat must: map and concat iterator (`FlowMapConcatSpec.scala:41-50`).
#[test]
fn map_and_concat_iterator() {
  run_repeating_script(|x| repeat_n(x, x as usize));
}

/// A MapConcat must: map and concat grouping with slow downstream (`FlowMapConcatSpec.scala:52-60`).
#[test]
fn map_and_concat_grouping_with_slow_downstream() {
  let mat = stream_system();
  let s = TestSubscriber::<i32>::manual_probe();
  let elements: Vec<i32> = (1..=20).collect();
  let input: Vec<Vec<i32>> = elements.chunks(5).map(<[i32]>::to_vec).collect();
  Source::from_vec(input)
    .via(map_concat(|group: Vec<i32>| group))
    .via_stage(MapStage::new(|x: i32| {
      sleep(dilated(Duration::from_millis(10)));
      x
    }))
    .run_with(&Sink::from_subscriber(s.clone()), &mat)
    .expect("the stream runs");
  s.expect_subscription().request(100).expect("request");
  s.expect_next_n_elements(elements);
  s.expect_complete();
}

/// A MapConcat must: be able to resume (`FlowMapConcatSpec.scala:62-72`).
#[test]
fn be_able_to_resume() {
  assert_resumes(|x| {
    assert!(x != 3, "TEST");
    vec![x]
  });
}

/// A MapConcat must: be able to resume (iterator) (`FlowMapConcatSpec.scala:74-84`).
#[test]
fn be_able_to_resume_iterator() {
  assert_resumes(|x| {
    assert!(x != 3, "TEST");
    repeat_n(x, 1)
  });
}

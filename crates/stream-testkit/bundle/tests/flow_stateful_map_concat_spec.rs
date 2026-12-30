// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/FlowStatefulMapConcatSpec.scala` (Pekko v2.0.0).
//!
//! A function that throws is one that returns an error here, so the cases with a supervision strategy run
//! `try_stateful_map_concat`.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  iter::{empty, repeat_n},
  mem::take,
  ops::RangeInclusive,
  sync::Arc,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Source,
  error::StreamError,
  operators::stateful_map_concat::{StatefulMapConcatAccumulator, StatefulMapConcatElements},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::{Script, StreamTestKit, TestSink, TestSubscriber};

use super::{scripted_test::run_script, stream_system::StreamSystem};

/// `TestConfig.RandomTestRange` with its default of ten tests (`TestConfig.scala:17-18`).
const RANDOM_TEST_RANGE: RangeInclusive<i32> = 1..=10;

/// `new Exception("TEST") with NoStackTrace`.
#[derive(Debug)]
struct TestError;

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("TEST")
  }
}

impl Error for TestError {}

/// Collects two elements each before it emits them, and at the end those that are left.
#[derive(Default)]
struct GroupedByTwo {
  count: usize,
  buffer: Vec<i32>,
}

impl GroupedByTwo {
  fn result(&mut self) -> StatefulMapConcatElements<i32> {
    Box::new(take(&mut self.buffer).into_iter().map(Ok))
  }
}

impl StatefulMapConcatAccumulator<i32, i32> for GroupedByTwo {
  fn apply(&mut self, element: i32) -> Result<StatefulMapConcatElements<i32>, StreamError> {
    self.buffer.push(element);
    self.count += 1;
    if self.count < 2 {
      return Ok(Box::new(empty()));
    }
    self.count = 0;
    Ok(self.result())
  }

  fn on_complete(&mut self) -> Result<StatefulMapConcatElements<i32>, StreamError> {
    Ok(self.result())
  }
}

fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"))
}

/// The function of the first three cases: each element comes out as often as the one before it says.
fn repeat_by_previous() -> impl FnMut(i32) -> Vec<i32> + Send + 'static {
  let mut previous: Option<i32> = None;
  move |x| {
    let times = previous.replace(x).unwrap_or(0);
    repeat_n(x, usize::try_from(times).expect("a positive element")).collect()
  }
}

/// Runs `Source(List(2, 1, 3, 4, 1))` under `decider`, where the function fails for each multiple of 3.
fn run_failing_for_three(system: &StreamSystem, decider: SupervisionDecider) -> Arc<TestSubscriber<i32>> {
  Source::from_vec(vec![2, 1, 3, 4, 1])
    .try_stateful_map_concat(|| {
      let mut repeat = repeat_by_previous();
      move |x| if x % 3 == 0 { Err(TestError) } else { Ok(repeat(x).into_iter().map(Ok).collect::<Vec<_>>()) }
    })
    .with_attributes(Attributes::supervision_strategy(decider))
    .run_with(&TestSink::probe(), system)
    .expect("the stream runs")
}

/// A StatefulMapConcat must: work in happy case (`FlowStatefulMapConcatSpec.scala:34-49`).
#[test]
fn work_in_happy_case() {
  let system = stream_system();
  StreamTestKit::assert_all_stages_stopped(&system, || {
    for _ in RANDOM_TEST_RANGE {
      let script =
        Script::new([(vec![2], vec![]), (vec![1], vec![1, 1]), (vec![3], vec![3]), (vec![6], vec![6, 6, 6])]);
      run_script(&system, script, |flow| flow.stateful_map_concat(repeat_by_previous));
    }
  });
}

/// A StatefulMapConcat must: be able to restart (`FlowStatefulMapConcatSpec.scala:51-74`).
#[test]
fn be_able_to_restart() {
  let system = stream_system();
  StreamTestKit::assert_all_stages_stopped(&system, || {
    run_failing_for_three(&system, SupervisionDecider::restarting())
      .request(2)
      .expect_next_n_elements([1, 1])
      .request(4)
      .expect_next_n_elements([1, 1, 1, 1])
      .expect_complete();
  });
}

/// A StatefulMapConcat must: be able to resume (`FlowStatefulMapConcatSpec.scala:76-100`).
#[test]
fn be_able_to_resume() {
  let system = stream_system();
  StreamTestKit::assert_all_stages_stopped(&system, || {
    run_failing_for_three(&system, SupervisionDecider::resuming())
      .request(2)
      .expect_next_n_elements([1, 1])
      .request(1)
      .expect_next_n_elements([4])
      .request(4)
      .expect_next_n_elements([1, 1, 1, 1])
      .expect_complete();
  });
}

/// A StatefulMapConcat must: be able to handle onComplete signal (`FlowStatefulMapConcatSpec.scala:102-131`).
#[test]
fn be_able_to_handle_on_complete_signal() {
  let system = stream_system();
  StreamTestKit::assert_all_stages_stopped(&system, || {
    Source::from_vec((1..=5).collect())
      .stateful_map_concat_with(GroupedByTwo::default)
      .run_with(&TestSink::probe(), &system)
      .expect("the stream runs")
      .request(5)
      .expect_next_n_elements([1, 2, 3, 4, 5])
      .expect_complete();
  });
}

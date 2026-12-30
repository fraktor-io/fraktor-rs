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

//! What a failure among the last elements of `statefulMapConcat` does, which `FlowStatefulMapConcatSpec` leaves
//! open.
//!
//! The elements that `onComplete` returns go out through `emitMultiple` (`Ops.scala:2579-2588`). Once some of them
//! wait for demand, `EmittingIterator.onPull` serves it in place of the stage (`GraphStage.scala:1192-1202,
//! 1354-1363`), so an error does not reach the `catch` around `pushPull` (`Ops.scala:2597-2599`). The interpreter
//! fails the stage, whatever the supervision strategy says (`GraphInterpreter.scala:454-484`).

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Source,
  error::StreamError,
  operators::stateful_map_concat::{StatefulMapConcatAccumulator, StatefulMapConcatElements},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestSink};

use super::stream_system::StreamSystem;

/// Returns an element, a failure, and another element once the upstream has completed.
struct FailsAmongTheLast {
  completions: Arc<AtomicUsize>,
  failure: StreamError,
}

impl StatefulMapConcatAccumulator<i32, i32> for FailsAmongTheLast {
  fn apply(&mut self, element: i32) -> Result<StatefulMapConcatElements<i32>, StreamError> {
    Ok(Box::new([Ok(element)].into_iter()))
  }

  fn on_complete(&mut self) -> Result<StatefulMapConcatElements<i32>, StreamError> {
    self.completions.fetch_add(1, Ordering::SeqCst);
    Ok(Box::new([Ok(10), Err(self.failure.clone()), Ok(20)].into_iter()))
  }
}

fn assert_a_waiting_element_fails_the_stage(decider: SupervisionDecider) {
  let system = StreamSystem::start();
  let (completions, failure) = (Arc::new(AtomicUsize::new(0)), StreamError::from_message("TEST"));
  StreamTestKit::assert_all_stages_stopped(&system, || {
    let (calls, cause) = (completions.clone(), failure.clone());
    let probe = Source::single(1)
      .stateful_map_concat_with(move || FailsAmongTheLast { completions: calls.clone(), failure: cause.clone() })
      .with_attributes(Attributes::supervision_strategy(decider))
      .run_with(&TestSink::probe(), &system)
      .expect("the stream runs");
    probe.request(2).expect_next_n_elements([1, 10]);
    let error = probe.request(2).expect_error();
    assert!(error.same_instance(&failure), "expected {failure}, got {error}");
  });
  assert_eq!(completions.load(Ordering::SeqCst), 1, "onComplete runs once");
}

#[test]
fn a_waiting_last_element_that_fails_fails_a_resuming_stage() {
  assert_a_waiting_element_fails_the_stage(SupervisionDecider::resuming());
}

#[test]
fn a_waiting_last_element_that_fails_fails_a_restarting_stage() {
  assert_a_waiting_element_fails_the_stage(SupervisionDecider::restarting());
}

#[test]
fn a_waiting_last_element_that_fails_fails_a_stopping_stage() {
  assert_a_waiting_element_fails_the_stage(SupervisionDecider::stopping());
}

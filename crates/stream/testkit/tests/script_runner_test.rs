// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Tests of `Script` and `ScriptRunner`, the port of `ScriptedTest`
//! (`stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/ScriptedTest.scala`).

use std::{
  any::Any,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{BatchingActorInputBoundary, Subscription},
  error::StreamError,
  operators::{FlowStage, MapStage},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, Script, ScriptRunner, UpstreamSignal};

fn plus(n: i32) -> Vec<Arc<dyn FlowStage<Mat = NotUsed>>> {
  vec![Arc::new(MapStage::new(move |x: i32| x + n)) as Arc<dyn FlowStage<Mat = NotUsed>>]
}

fn increment_script(count: i32) -> Script<i32, i32> {
  Script::new((0..count).map(|i| (vec![i], vec![i + 1])))
}

fn panic_message(f: impl FnOnce()) -> String {
  let payload: Box<dyn Any + Send> = catch_unwind(AssertUnwindSafe(f)).expect_err("expected a failure");
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()))
    .expect("panic payload is a string message")
}

#[test]
fn script_allows_a_phase_outputs_only_after_its_last_input() {
  let script: Script<i32, i32> = Script::new([(vec![1, 2], vec![3]), (vec![4], vec![5, 6])]);
  assert_eq!((script.pending_ins(), script.pending_outs()), (3, 0));
  let (input, script) = script.provide_input();
  assert_eq!((input, script.pending_outs()), (1, 0));
  let (input, script) = script.provide_input();
  assert_eq!((input, script.pending_outs()), (2, 1));
  let script = script.consume_output(3);
  let (input, script) = script.provide_input();
  assert_eq!((input, script.pending_outs(), script.some_ins_pending()), (4, 2, false));
  let script = script.consume_output(5).consume_output(6);
  assert!(script.finished());
  assert!(!script.completed());
  let completed = script.complete();
  assert!(completed.completed());
  assert_eq!(completed.pending_outs(), -1);
  assert!(completed.some_outs_pending());
  assert!(completed.debug().contains("pending=(0 in, -1 out)"), "{}", completed.debug());
}

#[test]
fn script_rejects_a_phase_without_input() {
  let message = panic_message(|| drop(Script::<i32, i32>::new([(vec![], vec![1])])));
  assert!(message.contains("every script phase needs at least one input"), "{message}");
}

#[test]
fn script_rejects_an_output_while_none_is_pending() {
  let script: Script<i32, i32> = Script::new([(vec![1], vec![2])]);
  let message = panic_message(|| drop(script.consume_output(2)));
  assert!(message.contains("no elements should be produced right now"), "{message}");
}

#[test]
fn script_rejects_an_unexpected_output() {
  let (_, script) = Script::<i32, i32>::new([(vec![1], vec![2])]).provide_input();
  let message = panic_message(|| drop(script.consume_output(3)));
  assert!(message.contains("unexpected output"), "{message}");
}

#[test]
fn script_rejects_a_premature_completion() {
  let (_, script) = Script::<i32, i32>::new([(vec![1], vec![2])]).provide_input();
  let message = panic_message(|| drop(script.complete()));
  assert!(message.contains("received onComplete prematurely"), "{message}");
}

#[test]
fn script_rejects_input_beyond_the_script() {
  let (_, script) = Script::<i32, i32>::new([(vec![1], vec![2])]).provide_input();
  let message = panic_message(|| drop(script.provide_input()));
  assert!(message.contains("Script cannot provide more input."), "{message}");
}

#[test]
fn run_script_passes_for_an_operator_that_follows_the_script() {
  ScriptRunner::run_script(increment_script(10), plus(1));
}

#[test]
fn script_runner_passes_for_many_random_schedules() {
  for seed in 0..64 {
    ScriptRunner::with_seed(increment_script(10), plus(1), 3, 3, 3, seed).run();
  }
}

/// Negative control: an operator producing a different element fails the run.
#[test]
fn script_runner_fails_when_the_operator_produces_an_unexpected_element() {
  let message = panic_message(|| ScriptRunner::with_seed(increment_script(3), plus(2), 3, 3, 3, 7).run());
  assert!(message.contains("unexpected output"), "{message}");
  assert!(message.contains("Steps leading to failure:"), "{message}");
}

/// Negative control: an operator completing before every expected output fails the run.
#[test]
fn script_runner_fails_when_the_operator_completes_prematurely() {
  let script: Script<i32, i32> = Script::new([(vec![1], vec![2, 3])]);
  let message = panic_message(|| ScriptRunner::with_seed(script, plus(1), 3, 3, 3, 11).run());
  assert!(message.contains("received onComplete prematurely"), "{message}");
}

#[test]
fn script_transitions_share_elements_but_advance_independent_cursors() {
  let input = Arc::new(1);
  let output = Arc::new(2);
  let script = Script::new([(vec![input.clone()], vec![output.clone()])]);
  let (sent, next) = script.provide_input();
  let done = next.consume_output(output.clone()).complete();
  assert_eq!(script.pending_ins(), 1);
  assert_eq!(next.pending_outs(), 1);
  assert!(done.completed());
  assert_eq!(sent, input);
  assert_eq!(Arc::strong_count(&input), 3);
  assert_eq!(Arc::strong_count(&output), 2);
}

#[test]
fn script_runner_rejects_empty_overrun_ranges() {
  for limit in [0, 1] {
    let message = panic_message(|| drop(ScriptRunner::with_seed(increment_script(1), plus(1), limit, 3, 3, 7)));
    assert!(message.contains("maximum_overrun"), "{message}");
  }
}

#[test]
fn script_runner_rejects_zero_request_but_allows_one() {
  let message = panic_message(|| ScriptRunner::with_seed(increment_script(1), plus(1), 2, 0, 3, 7).run());
  assert!(message.contains("maximum_request"), "{message}");
  ScriptRunner::with_seed(increment_script(1), plus(1), 2, 1, 3, 7).run();
}

struct ObservableMap(Arc<AtomicBool>);

impl FlowStage for ObservableMap {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (mut logic, mat) = MapStage::new(|x: i32| x + 2).create_logic_and_materialized_value(in_conn, out_conn, cx)?;
    let stopped = self.0.clone();
    logic.set_post_stop(move || stopped.store(true, Ordering::SeqCst));
    Ok((logic, mat))
  }
}

#[test]
fn script_runner_stops_a_live_stage_before_reporting_a_mismatch() {
  let stopped = Arc::new(AtomicBool::new(false));
  let stage = Arc::new(ObservableMap(stopped.clone()));
  let message = panic_message(|| ScriptRunner::with_seed(increment_script(3), vec![stage], 3, 3, 3, 7).run());
  assert!(message.contains("unexpected output"), "{message}");
  assert!(stopped.load(Ordering::SeqCst));
}

#[derive(Default)]
struct RequestLog(Mutex<Vec<i64>>);

impl Subscription for RequestLog {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(n);
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

/// ScriptedTest.scala:179-187 accepts a batch in RequestMore. The manual probe records
/// individual pulls. Exercise Rust's input boundary separately from the runner's manual path.
#[test]
fn input_boundary_prefetches_and_replenishes_while_manual_probe_pulls_one_at_a_time() {
  let requests = Arc::new(RequestLog::default());
  let mut boundary = BatchingActorInputBoundary::<i32>::try_new(4).unwrap();
  boundary.receive_subscribe(requests.clone());
  let mut buffered = LinearStreamProbe::<i32, i32>::manual(plus(1), &Attributes::none());
  let mut manual = LinearStreamProbe::<i32, i32>::manual(plus(1), &Attributes::none());
  assert_eq!(*requests.0.lock().unwrap(), [4], "prefetch on subscription");
  assert_eq!(boundary.total_requested(), 4);
  assert!(manual.poll_upstream_signal().is_none());

  buffered.request(4);
  manual.request(4);
  let mut pulls = 0;
  for (input, expected, total) in [(1, 2, 4), (2, 3, 6), (3, 4, 6), (4, 5, 8)] {
    while let Some(signal) = manual.poll_upstream_signal() {
      assert!(matches!(signal, UpstreamSignal::Request));
      pulls += 1;
    }
    assert_eq!(pulls, input);
    manual.send_next(input).expect_next(expected);

    boundary.receive_next(input).unwrap();
    buffered.expect_request().send_next(boundary.dequeue().unwrap()).expect_next(expected);
    assert_eq!(requests.0.lock().unwrap().iter().sum::<i64>(), total, "after input {input}");
  }
  assert_eq!(*requests.0.lock().unwrap(), [4, 2, 2]);
  assert_eq!(boundary.total_requested(), 8);
  assert_eq!(pulls, 4);
  assert!(manual.poll_upstream_signal().is_none());
  boundary.receive_complete();
  buffered.send_complete().expect_complete();
  manual.send_complete().expect_complete();
}

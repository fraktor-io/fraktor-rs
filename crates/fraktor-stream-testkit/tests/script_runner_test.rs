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
  sync::Arc,
};

use fraktor_stream_kernel::kernel::{
  operators::{FlowStage, MapStage},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{Script, ScriptRunner};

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
  assert_eq!(completed.pending_outs(), 0);
  assert!(completed.debug().contains("pending=(0 in, 0 out)"), "{}", completed.debug());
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

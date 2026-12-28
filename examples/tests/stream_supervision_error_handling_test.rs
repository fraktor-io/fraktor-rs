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

//! Runs the graphs of the stream supervision example, also with a decider or a number of attempts that does not fit.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_examples::{
  stream_supervision_error_handling::{
    recover_from_bad_value, recover_with_plan_b, restart_on_negative_number, resume_on_division_by_zero,
    running_total_with_negative_number, sum_of_quotients, sum_of_supervised_section, supervised_sum_of_quotients,
    DivisionByZeroError, NegativeNumberError,
  },
  stream_support::StreamRunner,
};
use fraktor_stream_kernel::kernel::supervision::SupervisionDecider;

fn runner() -> StreamRunner {
  StreamRunner::start("stream-supervision-test", Arc::new(ChannelBoundary::new())).expect("stream runner")
}

#[test]
fn a_failed_operator_stops_the_stream_without_a_strategy() {
  let error = runner().run_value(&sum_of_quotients()).expect_err("division by zero");
  assert_eq!(error.downcast_ref(), Some(&DivisionByZeroError));
}

#[test]
fn resume_drops_the_failed_element() {
  let graph = supervised_sum_of_quotients(resume_on_division_by_zero());
  assert_eq!(runner().run_value(&graph).expect("sum"), 228);
}

#[test]
fn a_decider_for_another_error_does_not_resume() {
  let graph = supervised_sum_of_quotients(restart_on_negative_number());
  let error = runner().run_value(&graph).expect_err("not the error of the decider");
  assert_eq!(error.downcast_ref(), Some(&DivisionByZeroError));
}

#[test]
fn a_section_resumes_only_with_its_own_strategy() {
  let mut runner = runner();
  let resumed = sum_of_supervised_section(resume_on_division_by_zero());
  assert_eq!(runner.run_value(&resumed).expect("sum"), 150);

  let error = runner.run_value(&sum_of_supervised_section(SupervisionDecider::stopping())).expect_err("stopped");
  assert_eq!(error.downcast_ref(), Some(&DivisionByZeroError));
}

#[test]
fn restart_resets_the_running_total_and_resume_keeps_it() {
  let mut runner = runner();
  let restarted = running_total_with_negative_number(restart_on_negative_number());
  assert_eq!(runner.run_value(&restarted).expect("restarted"), [0, 1, 4, 0, 5, 12]);

  let resumed = running_total_with_negative_number(SupervisionDecider::resuming());
  assert_eq!(runner.run_value(&resumed).expect("resumed"), [0, 1, 4, 9, 16]);

  let stopped = running_total_with_negative_number(SupervisionDecider::stopping());
  let error = runner.run_value(&stopped).expect_err("stopped");
  assert_eq!(error.downcast_ref(), Some(&NegativeNumberError));
}

#[test]
fn recover_replaces_the_failure_only_when_it_matches() {
  let mut runner = runner();
  let recovered = recover_from_bad_value(|error| Some(error.to_string()));
  assert_eq!(runner.run_value(&recovered).expect("recovered"), ["0", "1", "2", "3", "Boom! Bad value found: 4"]);

  let error = runner.run_value(&recover_from_bad_value(|_| None)).expect_err("no match");
  assert_eq!(error.to_string(), "Boom! Bad value found: 4");
}

#[test]
fn recover_with_retries_needs_an_attempt_to_switch_the_source() {
  let mut runner = runner();
  let switched = runner.run_value(&recover_with_plan_b(1)).expect("switched");
  assert_eq!(switched, ["0", "1", "2", "3", "4", "five", "six", "seven", "eight"]);

  let error = runner.run_value(&recover_with_plan_b(0)).expect_err("no attempt");
  assert_eq!(error.to_string(), "Boom!");
}

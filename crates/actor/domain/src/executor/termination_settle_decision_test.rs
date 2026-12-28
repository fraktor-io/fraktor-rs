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

//! Unit tests for [`TerminationSettleDecision`](super::TerminationSettleDecision).

use crate::executor::{TerminationSettleDecision, TerminationSettleInput};

const fn base_input() -> TerminationSettleInput {
  TerminationSettleInput {
    active_runs: 0,
    driving_callbacks: false,
    is_terminating: false,
    fatal_shutdown_requested: false,
    finish_ready: false,
    end_requested: false,
    reserved: false,
    manual_empty: false,
  }
}

#[test]
fn active_runs_or_callbacks_always_yield_idle() {
  let active = TerminationSettleInput {
    active_runs: 1,
    fatal_shutdown_requested: true,
    finish_ready: true,
    end_requested: true,
    ..base_input()
  };
  assert!(TerminationSettleDecision::decide(active) == TerminationSettleDecision::Idle);

  let callbacks = TerminationSettleInput {
    driving_callbacks: true,
    fatal_shutdown_requested: true,
    finish_ready: true,
    end_requested: true,
    ..base_input()
  };
  assert!(TerminationSettleDecision::decide(callbacks) == TerminationSettleDecision::Idle);
}

#[test]
fn terminating_never_double_starts_fatal_or_advance() {
  let fatal_while_terminating =
    TerminationSettleInput { is_terminating: true, fatal_shutdown_requested: true, ..base_input() };
  assert!(TerminationSettleDecision::decide(fatal_while_terminating) == TerminationSettleDecision::Idle);

  let end_while_terminating = TerminationSettleInput { is_terminating: true, end_requested: true, ..base_input() };
  assert!(TerminationSettleDecision::decide(end_while_terminating) == TerminationSettleDecision::Idle);
}

#[test]
fn fatal_shutdown_has_priority_over_normal_termination() {
  let input = TerminationSettleInput {
    fatal_shutdown_requested: true,
    finish_ready: true,
    end_requested: true,
    reserved: true,
    manual_empty: true,
    ..base_input()
  };
  assert!(TerminationSettleDecision::decide(input) == TerminationSettleDecision::DriveFatalShutdown);
}

#[test]
fn finish_ready_and_advance_end_cases() {
  let finish = TerminationSettleInput { finish_ready: true, end_requested: true, ..base_input() };
  assert!(TerminationSettleDecision::decide(finish) == TerminationSettleDecision::FinishSystem);

  let requested = TerminationSettleInput { end_requested: true, ..base_input() };
  assert!(TerminationSettleDecision::decide(requested) == TerminationSettleDecision::AdvanceEnd);

  let reserved_empty = TerminationSettleInput { reserved: true, manual_empty: true, ..base_input() };
  assert!(TerminationSettleDecision::decide(reserved_empty) == TerminationSettleDecision::AdvanceEnd);

  let reserved_non_empty = TerminationSettleInput { reserved: true, manual_empty: false, ..base_input() };
  assert!(TerminationSettleDecision::decide(reserved_non_empty) == TerminationSettleDecision::Idle);
}

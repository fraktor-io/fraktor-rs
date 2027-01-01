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

use alloc::format;

use super::StackTraceDecision;
use crate::event::CausePayload;
use crate::supervision::SupervisionFailureKind;

const NO_STACK_TRACE: [&str; 3] = ["ActorKilledException", "DeathPactException", "AskTimeoutException"];

fn is_no_stack_trace(name: &str) -> bool {
  StackTraceDecision::is_no_stack_trace(name.as_bytes())
}

#[test]
fn only_the_exact_name_of_a_no_stack_trace_leaves_the_trace_out() {
  for class in NO_STACK_TRACE {
    assert!(is_no_stack_trace(class), "{class}");
    for name in [
      format!("app::{class}"),
      format!("{class}: text"),
      format!("{class}::"),
      format!("My{class}"),
      format!("{class}2"),
      class.to_lowercase(),
      class[1..].into(),
    ] {
      assert!(!is_no_stack_trace(&name), "{name}");
    }
  }
  for name in ["", "Boom", "NoCause", "&str", "ActorInitializationException", "PostRestartException"] {
    assert!(!is_no_stack_trace(name), "{name}");
  }
}

#[test]
fn a_failure_that_the_actor_raised_is_told_by_its_value() {
  for kind in [SupervisionFailureKind::MessageHandling, SupervisionFailureKind::NonException] {
    for payload in [
      CausePayload::ActorKilled,
      CausePayload::DeathPact,
      CausePayload::AskTimeout,
      CausePayload::ApplicationNoStackTrace,
    ] {
      assert!(StackTraceDecision::leaves_out(kind, payload));
    }
    assert!(!StackTraceDecision::leaves_out(kind, CausePayload::Other));
  }
}

#[test]
fn a_failure_that_the_kernel_raised_is_told_by_its_kind() {
  for (kind, leaves_out) in [
    (SupervisionFailureKind::Initialization, false),
    (SupervisionFailureKind::PostRestart, false),
    (SupervisionFailureKind::Killed, true),
    (SupervisionFailureKind::DeathPact, true),
  ] {
    for payload in [
      CausePayload::ActorKilled,
      CausePayload::DeathPact,
      CausePayload::AskTimeout,
      CausePayload::ApplicationNoStackTrace,
      CausePayload::Other,
    ] {
      assert_eq!(StackTraceDecision::leaves_out(kind, payload), leaves_out);
    }
  }
}

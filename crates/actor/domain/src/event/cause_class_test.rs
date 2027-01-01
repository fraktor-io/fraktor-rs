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

use super::CauseClass;
use crate::event::{CausePayload, StackTraceDecision};
use crate::supervision::SupervisionFailureKind;

/// Every payload, and whether its own class is a `NoStackTrace`.
const PAYLOADS: [(CausePayload, Option<&str>, bool); 5] = [
  (CausePayload::ActorKilled, Some("ActorKilledException"), true),
  (CausePayload::DeathPact, Some("DeathPactException"), true),
  (CausePayload::AskTimeout, Some("AskTimeoutException"), true),
  (CausePayload::ApplicationNoStackTrace, None, true),
  (CausePayload::Other, None, false),
];

#[test]
fn a_kind_that_pekko_raises_as_one_exception_decides_whatever_the_value_is() {
  for (kind, name, no_stack_trace) in [
    (SupervisionFailureKind::Initialization, "ActorInitializationException", false),
    (SupervisionFailureKind::PostRestart, "PostRestartException", false),
    (SupervisionFailureKind::Killed, "ActorKilledException", true),
    (SupervisionFailureKind::DeathPact, "DeathPactException", true),
  ] {
    for (payload, ..) in PAYLOADS {
      assert_eq!(CauseClass::of_failure(kind, payload).map(CauseClass::name), Some(name));
      assert_eq!(StackTraceDecision::leaves_out(kind, payload), no_stack_trace, "{name}");
    }
  }
}

#[test]
fn the_value_decides_for_a_failure_that_the_actor_raised_itself() {
  for kind in [SupervisionFailureKind::MessageHandling, SupervisionFailureKind::NonException] {
    for (payload, name, no_stack_trace) in PAYLOADS {
      assert_eq!(CauseClass::of_failure(kind, payload).map(CauseClass::name), name);
      assert_eq!(StackTraceDecision::leaves_out(kind, payload), no_stack_trace, "{name:?}");
    }
  }
}

#[test]
fn the_name_of_a_class_decides_as_the_class_does() {
  for class in CauseClass::ALL {
    assert_eq!(
      StackTraceDecision::is_no_stack_trace(class.name().as_bytes()),
      class.is_no_stack_trace(),
      "{}",
      class.name()
    );
  }
}

#[test]
fn all_holds_each_class_that_a_failure_can_have_once() {
  let count = |name: &str| CauseClass::ALL.into_iter().filter(|class| class.name() == name).count();
  for class in CauseClass::ALL {
    assert_eq!(count(class.name()), 1, "{}", class.name());
  }
  for kind in [
    SupervisionFailureKind::Initialization,
    SupervisionFailureKind::PostRestart,
    SupervisionFailureKind::Killed,
    SupervisionFailureKind::DeathPact,
    SupervisionFailureKind::MessageHandling,
    SupervisionFailureKind::NonException,
  ] {
    for (payload, ..) in PAYLOADS {
      if let Some(class) = CauseClass::of_failure(kind, payload) {
        assert_eq!(count(class.name()), 1, "{}", class.name());
      }
    }
  }
}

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

use alloc::{format, string::ToString};

use super::StackTraceDecision;
use crate::event::CausePayload;
use crate::supervision::SupervisionFailureKind;

const NO_STACK_TRACE: [&str; 5] =
  ["NoCause", "ActorKilledException", "ActorKilledError", "DeathPactException", "AskTimeoutException"];

fn is_no_stack_trace(cause: &str) -> bool {
  StackTraceDecision::is_no_stack_trace(cause.as_bytes())
}

#[test]
fn the_class_decides_whatever_its_module_and_the_text_after_it() {
  for class in NO_STACK_TRACE {
    for cause in [
      class.to_string(),
      format!("some::path::{class}"),
      format!("{class}: text"),
      format!("{class}::"),
      format!("{class}(\"text\")"),
      format!("m::{class} {{ field: 1 }}"),
    ] {
      assert!(is_no_stack_trace(&cause), "{cause}");
    }
  }
}

#[test]
fn every_other_cause_has_a_stack_trace() {
  for class in NO_STACK_TRACE {
    for cause in [
      format!("My{class}"),
      format!("{class}2"),
      format!("{class}\u{e9}"),
      format!("{class}::Inner"),
      format!("Boom({class})"),
      format!(" {class}"),
      class.to_lowercase(),
      class[1..].to_string(),
    ] {
      assert!(!is_no_stack_trace(&cause), "{cause}");
    }
  }
  for cause in ["", ":", "::", "Boom", "&str", "alloc::string::String"] {
    assert!(!is_no_stack_trace(cause), "{cause}");
  }
}

#[test]
fn a_recorded_type_name_decides_whatever_the_kind_and_the_value_are() {
  for kind in [
    SupervisionFailureKind::Initialization,
    SupervisionFailureKind::Killed,
    SupervisionFailureKind::DeathPact,
    SupervisionFailureKind::MessageHandling,
    SupervisionFailureKind::PostRestart,
    SupervisionFailureKind::NonException,
  ] {
    for payload in [CausePayload::ActorKilled, CausePayload::DeathPact, CausePayload::AskTimeout, CausePayload::Other] {
      assert!(!StackTraceDecision::leaves_out(Some(b"my::Boom"), kind, payload));
      assert!(!StackTraceDecision::leaves_out(Some(b""), kind, payload));
      assert!(StackTraceDecision::leaves_out(Some(b"my::AskTimeoutException"), kind, payload));
    }
  }
}

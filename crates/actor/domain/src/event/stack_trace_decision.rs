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

//! The causes whose stack trace a log event leaves out (`event/Logging.scala:1165-1174`).

use super::{CauseClass, CausePayload};
use crate::supervision::SupervisionFailureKind;

#[cfg(test)]
#[path = "stack_trace_decision_test.rs"]
mod tests;

/// Decides whether a cause is a `NoStackTrace` in Pekko, whose stack trace
/// `Logging.stackTraceFor` does not print (`event/Logging.scala:1167`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StackTraceDecision;

impl StackTraceDecision {
  /// Returns whether a log event leaves out the stack trace of a failure of
  /// `kind` whose value is `payload`.
  ///
  /// The [`CauseClass`] decides. A failure whose class is not known is one that
  /// the actor raised itself, and it has a stack trace unless its value is a
  /// `NoStackTrace` of the application. A wrapper that Pekko raises around such a
  /// value has a class of its own, and a stack trace.
  pub const fn leaves_out(kind: SupervisionFailureKind, payload: CausePayload) -> bool {
    match CauseClass::of_failure(kind, payload) {
      | Some(class) => class.is_no_stack_trace(),
      | None => matches!(payload, CausePayload::ApplicationNoStackTrace),
    }
  }

  /// Returns whether `name` is exactly the simple name of a `NoStackTrace` of
  /// Pekko: `ActorKilledException` (`actor/Actor.scala:177`),
  /// `DeathPactException` (`actor/Actor.scala:282-284`) or
  /// `AskTimeoutException` (`pattern/AskSupport.scala:39`).
  ///
  /// `NoCause` is none of them: Pekko tells the object `Error.NoCause` by
  /// identity before it looks at the class (`event/Logging.scala:1166`), so a
  /// cause of that name is another class.
  ///
  /// A name with a path is the name of a Rust type, which this does not know,
  /// also when its last segment is one of these.
  pub fn is_no_stack_trace(name: &[u8]) -> bool {
    Self::equal(name, b"ActorKilledException")
      || Self::equal(name, b"DeathPactException")
      || Self::equal(name, b"AskTimeoutException")
  }

  /// Returns whether `name` and `other` are the same bytes.
  fn equal(name: &[u8], other: &[u8]) -> bool {
    if name.len() != other.len() {
      return false;
    }
    let mut index = 0;
    while index < other.len() {
      if name[index] != other[index] {
        return false;
      }
      index += 1;
    }
    true
  }
}

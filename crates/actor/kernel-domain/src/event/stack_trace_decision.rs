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

/// Decides from the text that names a cause whether it is a `NoStackTrace` in
/// Pekko, whose stack trace `Logging.stackTraceFor` does not print
/// (`event/Logging.scala:1167`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StackTraceDecision;

impl StackTraceDecision {
  /// Returns whether a log event leaves out the stack trace of a failure of
  /// `kind` whose value is `payload` and whose recorded type name is
  /// `type_name`.
  ///
  /// A recorded name decides alone, by [`is_no_stack_trace`](Self::is_no_stack_trace).
  /// Without one the [`CauseClass`] decides, and a failure whose class is not
  /// known has a stack trace.
  pub fn leaves_out(type_name: Option<&[u8]>, kind: SupervisionFailureKind, payload: CausePayload) -> bool {
    match type_name {
      | Some(name) => Self::is_no_stack_trace(name),
      | None => match CauseClass::of_failure(kind, payload) {
        | Some(class) => class.is_no_stack_trace(),
        | None => false,
      },
    }
  }

  /// Returns whether `cause`, the type name of a cause or its `Debug` text,
  /// names a `NoStackTrace`: `Error.NoCause` (`event/Logging.scala:869`),
  /// `ActorKilledException` (`actor/Actor.scala:177`), `DeathPactException`
  /// (`actor/Actor.scala:281-284`) or `AskTimeoutException`
  /// (`pattern/AskSupport.scala:39`).
  ///
  /// The path of the type is the text up to the first byte that no Rust path
  /// has. The class is what follows the last colon in it, colons at its end
  /// left out, so the module of the type does not matter.
  pub fn is_no_stack_trace(cause: &[u8]) -> bool {
    let end = Self::without_colons(cause, Self::path_end(cause));
    let start = Self::class_start(cause, end);
    Self::names(cause, start, end, b"NoCause")
      || Self::names(cause, start, end, b"ActorKilledException")
      || Self::names(cause, start, end, b"ActorKilledError")
      || Self::names(cause, start, end, b"DeathPactException")
      || Self::names(cause, start, end, b"AskTimeoutException")
  }

  /// Returns whether `byte` can be in a path: a letter, a digit, `_`, `:`, or a
  /// part of a character that is not ASCII.
  #[expect(clippy::manual_range_contains, reason = "Aeneas extracts direct byte comparisons without RangeInclusive")]
  fn is_path_byte(byte: u8) -> bool {
    (byte >= b'a' && byte <= b'z')
      || (byte >= b'A' && byte <= b'Z')
      || (byte >= b'0' && byte <= b':')
      || byte == b'_'
      || byte >= 128
  }

  /// Returns the index of the first byte that is not in the path.
  fn path_end(cause: &[u8]) -> usize {
    let mut index = 0;
    while index < cause.len() && Self::is_path_byte(cause[index]) {
      index += 1;
    }
    index
  }

  /// Returns `end` without the colons right before it.
  fn without_colons(cause: &[u8], end: usize) -> usize {
    let mut index = end;
    while index > 0 && cause[index - 1] == b':' {
      index -= 1;
    }
    index
  }

  /// Returns the index after the last colon before `end`.
  fn class_start(cause: &[u8], end: usize) -> usize {
    let mut index = end;
    while index > 0 && cause[index - 1] != b':' {
      index -= 1;
    }
    index
  }

  /// Returns whether the bytes `start..end` are `name`.
  fn names(cause: &[u8], start: usize, end: usize, name: &[u8]) -> bool {
    if end - start != name.len() {
      return false;
    }
    let mut index = 0;
    while index < name.len() {
      if cause[start + index] != name[index] {
        return false;
      }
      index += 1;
    }
    true
  }
}

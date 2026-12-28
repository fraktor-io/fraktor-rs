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

//! Pure matching predicates for test event filters (`TestEventListener.scala:150-157,332-337`).

#[cfg(test)]
#[path = "event_filter_decision_test.rs"]
mod tests;

/// Pure decision predicates for matching a log event against an `EventFilter`
/// (`TestEventListener.scala:150-157,332-337`, #1399).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventFilterDecision;

impl EventFilterDecision {
  /// Returns whether an error event's cause satisfies the filter's cause-name
  /// restriction.
  ///
  /// A filter with no cause name, or with `Error.NoCause`, accepts any cause;
  /// otherwise the event's cause must be an instance of the filter's cause.
  pub const fn cause_name_matches(has_filter_cause: bool, filter_is_no_cause: bool, is_instance: bool) -> bool {
    !has_filter_cause || filter_is_no_cause || is_instance
  }

  /// Returns whether an error event qualifies for Pekko's fast-throw match
  /// (missing message, missing cause message, and `NoStackTrace` cause).
  pub const fn is_fast_throw(message_missing: bool, cause_message_missing: bool, is_no_stack_trace: bool) -> bool {
    message_missing && cause_message_missing && is_no_stack_trace
  }

  /// Returns whether an event's text satisfies the filter, checking the cause
  /// message in addition to the event message for error filters.
  pub const fn text_matches(is_error_filter: bool, message_matches: bool, cause_message_matches: bool) -> bool {
    message_matches || (is_error_filter && cause_message_matches)
  }

  /// Decides whether an event matches a filter given the evaluated level,
  /// error-cause, fast-throw, and source/text predicates.
  pub const fn matches_event(
    level_matches: bool,
    is_error_filter: bool,
    cause_matches: bool,
    fast_throw: bool,
    source_and_text_match: bool,
  ) -> bool {
    if !level_matches {
      return false;
    }
    if is_error_filter {
      if !cause_matches {
        return false;
      }
      if fast_throw {
        return true;
      }
    }
    source_and_text_match
  }
}

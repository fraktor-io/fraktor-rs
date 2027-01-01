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

//! The kernel asks the filter of the user before it writes a line that Pekko logs with a `LoggingAdapter` of the
//! system, and nobody else before the other lines (#4005).

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;

use super::log_lines::{
  entry, write, write_to_a_failing_subscriber, Conditions, Line, Profile, Written, LATE, OF_THE_STREAM, OF_THE_SYSTEM,
  STRAIGHT,
};

const REFUSED_BY_THE_USER: Conditions =
  Conditions { user_allows: false, stream_level: LogLevel::Debug, loggers_stopped: false };
const REFUSED_BY_THE_STREAM: Conditions =
  Conditions { user_allows: true, stream_level: LogLevel::Off, loggers_stopped: false };

/// Writes each of `cases`, and names all those that go another way than `asked` questions and `published` events.
fn assert_each(cases: &[Profile], conditions: Conditions, asked: usize, published: usize) {
  let wrong: Vec<_> = cases
    .iter()
    .map(|(line, level, source)| {
      let entries = |count| vec![entry(*level, source.text()); count];
      (line, write(*line, conditions), Written { asked: entries(asked), published: entries(published) })
    })
    .filter(|(_, found, expected)| found != expected)
    .map(|(line, found, _)| format!("{line:?}: asked {:?}, published {:?}", found.asked, found.published))
    .collect();
  assert!(wrong.is_empty(), "expected {asked} questions and {published} events, but:\n{}", wrong.join("\n"));
}

#[test]
fn a_line_that_the_filter_of_the_user_refuses_is_not_published() {
  assert_each(&OF_THE_SYSTEM, REFUSED_BY_THE_USER, 1, 0);
}

#[test]
fn a_line_that_the_filter_of_the_user_allows_is_published_at_every_level_of_the_stream() {
  assert_each(&OF_THE_SYSTEM, REFUSED_BY_THE_STREAM, 1, 1);
}

#[test]
fn the_filter_of_the_user_is_asked_after_the_default_loggers_have_stopped() {
  assert_each(&LATE, Conditions { loggers_stopped: true, ..REFUSED_BY_THE_STREAM }, 1, 1);
  assert_each(&LATE, Conditions { loggers_stopped: true, ..REFUSED_BY_THE_USER }, 1, 0);
}

#[test]
fn a_line_that_asks_the_level_of_the_stream_does_not_ask_the_filter_of_the_user() {
  assert_each(&OF_THE_STREAM, REFUSED_BY_THE_USER, 0, 1);
}

#[test]
fn a_line_that_the_level_of_the_stream_refuses_is_not_published() {
  assert_each(&OF_THE_STREAM, REFUSED_BY_THE_STREAM, 0, 0);
}

#[test]
fn a_line_that_is_published_straight_asks_nobody() {
  assert_each(&STRAIGHT, REFUSED_BY_THE_USER, 0, 1);
  assert_each(&STRAIGHT, REFUSED_BY_THE_STREAM, 0, 1);
}

/// Pekko logs the line in `aroundReceive` (`actor/Timers.scala:51-63`), so the failure is one of the actor.
#[test]
fn a_subscriber_that_fails_at_the_line_of_a_discarded_timer_fails_the_actor_alone() {
  for line in [Line::TimerRemoved, Line::TimerOfOldInstance, Line::TimerOfOldGeneration] {
    let errors = write_to_a_failing_subscriber(line);
    let of_the_subscriber = "Error from fraktor://KernelLog/user/$a: the subscriber fails";
    assert_eq!(errors.iter().filter(|error| *error == of_the_subscriber).count(), 1, "{line:?}: {errors:?}");
  }
}

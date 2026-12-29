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

use std::panic::catch_unwind;

use fraktor_actor_kernel::kernel::actor::logging;
use fraktor_testkit::event_filter::EventFilter;

const LOG_SOURCE: &str = "pekko://EventFilterPattern/user/subject";

fn warning(message: &str) -> logging::Warning {
  logging::Warning::new(LOG_SOURCE.to_string(), 3, message)
}

#[test]
fn pattern_finds_a_regular_expression_match_anywhere_in_the_message() {
  let filter = EventFilter::warning().pattern("dead.*test");

  assert!(filter.apply(&warning("Message [test] was a dead letter: test")));
  assert!(filter.apply(&warning("received dead letter from child: test")));
  assert!(!filter.apply(&warning("received a test before the dead letter")));
}

#[test]
fn pattern_reads_regular_expression_syntax_rather_than_literal_text() {
  let filter = EventFilter::info().pattern(r"from Actor\[pekko://LogDeadLetters/system/testProbe.*not delivered");

  assert!(filter.apply(&logging::Info::new(
    LOG_SOURCE.to_string(),
    3,
    "Message [&str] from Actor[pekko://LogDeadLetters/system/testProbe-1#7] to Actor[a] was not delivered."
  )));
  assert!(!filter.apply(&logging::Info::new(
    LOG_SOURCE.to_string(),
    3,
    r"from Actor\[pekko://LogDeadLetters/system/testProbe.*not delivered"
  )));
  assert!(EventFilter::warning().pattern(".*(ping|stop).*").apply(&warning("got stop")));
  assert!(!EventFilter::warning().pattern(".*(ping|stop).*").apply(&warning("got pong")));
}

#[test]
fn pattern_keeps_the_level_and_source_restrictions() {
  let filter = EventFilter::warning().with_source(LOG_SOURCE).pattern("boom");

  assert!(filter.apply(&warning("boom")));
  assert!(!filter.apply(&logging::Info::new(LOG_SOURCE.to_string(), 3, "boom")));
  assert!(!filter.apply(&logging::Warning::new("pekko://EventFilterPattern/user/other".to_string(), 3, "boom")));
}

#[test]
fn pattern_matches_an_error_message() {
  let event = logging::Error::with_cause_name("IllegalStateException", LOG_SOURCE.to_string(), 3, "OHNOES at child");

  assert!(EventFilter::typed("IllegalStateException").pattern("OH.*S").apply(&event));
  assert!(!EventFilter::typed("IllegalStateException").pattern("^child").apply(&event));
}

#[test]
fn an_invalid_pattern_is_refused_when_the_filter_is_built() {
  let outcome = catch_unwind(|| EventFilter::warning().pattern("dead[letter"));

  assert!(outcome.is_err(), "an unclosed character class must be refused like `new Regex` refuses it");
}

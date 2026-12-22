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

use super::EventFilterDecision;

#[test]
fn cause_name_matches_accepts_no_cause_and_exact_instance() {
  assert!(EventFilterDecision::cause_name_matches(false, false, false));
  assert!(EventFilterDecision::cause_name_matches(true, true, false));
  assert!(EventFilterDecision::cause_name_matches(true, false, true));
  assert!(!EventFilterDecision::cause_name_matches(true, false, false));
}

#[test]
fn fast_throw_requires_missing_messages_and_no_stack_trace() {
  assert!(EventFilterDecision::is_fast_throw(true, true, true));
  assert!(!EventFilterDecision::is_fast_throw(false, true, true));
  assert!(!EventFilterDecision::is_fast_throw(true, false, true));
  assert!(!EventFilterDecision::is_fast_throw(true, true, false));
}

#[test]
fn text_matches_checks_cause_message_only_for_errors() {
  assert!(EventFilterDecision::text_matches(false, true, false));
  assert!(!EventFilterDecision::text_matches(false, false, true));
  assert!(EventFilterDecision::text_matches(true, false, true));
  assert!(!EventFilterDecision::text_matches(true, false, false));
}

#[test]
fn matches_event_enforces_level_cause_and_fast_throw_precedence() {
  assert!(!EventFilterDecision::matches_event(false, true, true, true, true));
  assert!(!EventFilterDecision::matches_event(true, true, false, true, true));
  assert!(EventFilterDecision::matches_event(true, true, true, true, false));
  assert!(EventFilterDecision::matches_event(true, true, true, false, true));
  assert!(!EventFilterDecision::matches_event(true, true, true, false, false));
  assert!(EventFilterDecision::matches_event(true, false, false, false, true));
  assert!(!EventFilterDecision::matches_event(true, false, true, true, false));
}

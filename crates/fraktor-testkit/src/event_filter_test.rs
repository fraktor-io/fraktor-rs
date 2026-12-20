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

//! Unit tests for [`EventFilter`](super::EventFilter).

use core::any::TypeId;

use fraktor_actor_kernel::kernel::actor::logging::{empty_mdc, LogEvent, LogLevel, Mdc};

use super::EventFilter;
use crate::event_filter::CauseHierarchy;

mod event_filter_match_mbt_test;

struct EventFixture {
  level: LogLevel,
  source: &'static str,
  message: Option<&'static str>,
  cause_name: Option<&'static str>,
  cause_message: Option<&'static str>,
  cause_type: Option<TypeId>,
  mdc: Mdc,
}

impl EventFixture {
  fn new(level: LogLevel, source: &'static str, message: Option<&'static str>) -> Self {
    Self { level, source, message, cause_name: None, cause_message: None, cause_type: None, mdc: empty_mdc() }
  }

  fn with_cause(mut self, cause_name: &'static str) -> Self {
    self.cause_name = Some(cause_name);
    self
  }

  fn with_cause_message(mut self, cause_message: &'static str) -> Self {
    self.cause_message = Some(cause_message);
    self
  }

  fn with_cause_type(mut self, cause_type: TypeId) -> Self {
    self.cause_type = Some(cause_type);
    self
  }
}

impl LogEvent for EventFixture {
  fn level(&self) -> LogLevel {
    self.level
  }

  fn log_source(&self) -> &str {
    self.source
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    self.message
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause_name
  }

  fn cause_message(&self) -> Option<&str> {
    self.cause_message
  }

  fn cause_type_id(&self) -> Option<TypeId> {
    self.cause_type
  }
}

#[test]
fn apply_with_hierarchy_matches_error_cause_level_source_and_text() {
  let error = EventFixture::new(LogLevel::Error, "source-a", Some("event text"))
    .with_cause("ActorKilledException")
    .with_cause_message("cause text");

  assert!(EventFilter::error().apply(&error));
  assert!(EventFilter::error().with_source("source-a").with_message("event text").apply(&error));
  assert!(!EventFilter::info().apply(&error));
  assert!(!EventFilter::error().with_source("source-b").apply(&error));
  assert!(EventFilter::error().with_message("cause text").apply(&error));
  assert!(!EventFilter::error().with_message("other text").apply(&error));
  assert!(EventFilter::typed("ActorKilledException").apply(&error));
  assert!(!EventFilter::typed("IllegalStateException").apply(&error));

  let warning = EventFixture::new(LogLevel::Warning, "source-a", Some("event text")).with_cause_message("cause text");
  assert!(EventFilter::warning().with_message("event text").apply(&warning));
  assert!(!EventFilter::warning().with_message("cause text").apply(&warning));
}

#[test]
fn apply_with_hierarchy_matches_cause_type_and_custom_hierarchy() {
  struct Payload;

  let typed = EventFixture::new(LogLevel::Error, "source-a", Some("event text"))
    .with_cause("ActorKilledException")
    .with_cause_type(TypeId::of::<Payload>());
  assert!(EventFilter::of::<Payload>().apply(&typed));
  assert!(!EventFilter::of::<String>().apply(&typed));

  let untyped = EventFixture::new(LogLevel::Error, "source-a", Some("event text")).with_cause("ActorKilledException");
  assert!(!EventFilter::of::<Payload>().apply(&untyped));

  let mut hierarchy = CauseHierarchy::new();
  hierarchy.declare_subclass("CustomCause", "BaseCause");
  let custom = EventFixture::new(LogLevel::Error, "source-a", Some("event text")).with_cause("CustomCause");
  assert!(EventFilter::typed("BaseCause").apply_with_hierarchy(&custom, &hierarchy));
  assert!(!EventFilter::typed("Unrelated").apply_with_hierarchy(&custom, &hierarchy));
}

#[test]
fn apply_with_hierarchy_fast_throw_bypasses_source_and_text() {
  let no_stack_trace = EventFixture::new(LogLevel::Error, "source-a", None).with_cause("ActorKilledException");
  assert!(EventFilter::typed("ActorKilledException")
    .with_source("source-b")
    .with_message("unexpected")
    .apply(&no_stack_trace));

  let with_message =
    EventFixture::new(LogLevel::Error, "source-a", Some("event text")).with_cause("ActorKilledException");
  assert!(!EventFilter::typed("ActorKilledException").with_source("source-b").apply(&with_message));
  assert!(!EventFilter::typed("ActorKilledException")
    .with_source("source-a")
    .with_message("unexpected")
    .apply(&with_message));

  let regular = EventFixture::new(LogLevel::Error, "source-a", None).with_cause("IllegalStateException");
  assert!(!EventFilter::typed("IllegalStateException").with_source("source-b").apply(&regular));
}

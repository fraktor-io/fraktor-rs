// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks the log events a system publishes while a block of test code runs.
//!
//! Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.LoggingTestKit` and
//! `org.apache.pekko.actor.testkit.typed.LoggingEvent`.

use crate::logging_test_kit::cause_filter::CauseFilter;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::logging::LogLevel;
use fraktor_testkit::event_filter::CauseHierarchy;
use regex_lite::Regex;
use std::{any::TypeId, collections::BTreeMap, sync::Arc};

mod armed_expectation;
mod armed_filter;
mod cause_filter;
mod listener_state;
mod log_listener;
mod logging_event;
mod logging_test_kit_impl;

pub use logging_event::LoggingEvent;

/// The predicate of [`LoggingTestKit::with_custom`].
type CustomPredicate = Arc<dyn Fn(&LoggingEvent) -> bool + Send + Sync>;

/// Expects log events while a block of test code runs.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.LoggingTestKit` and
/// its `LoggingTestKitImpl`. A test kit is a value: each `with_*` method
/// returns a new one with one more condition, and [`expect`](Self::expect)
/// runs a block and asserts that the events the conditions accept were
/// logged as often as [`with_occurrences`](Self::with_occurrences) asks, once
/// by default.
///
/// Pekko listens to Logback, where the system's event stream ends; the port
/// listens to the system's event stream itself, which carries the classic
/// kernel events and typed `TraceLogEvent` entries published by actors'
/// loggers.
#[derive(Clone)]
pub struct LoggingTestKit {
  occurrences: usize,
  log_level: Option<LogLevel>,
  logger_name: Option<String>,
  source: Option<String>,
  message_contains: Option<String>,
  message_regex: Option<Regex>,
  cause: Option<CauseFilter>,
  hierarchy: CauseHierarchy,
  typed_causes: Vec<(TypeId, &'static str)>,
  mdc: BTreeMap<String, String>,
  check_excess: bool,
  /// The last clone of the test kit drops the function, and keeps a panic of
  /// that drop inside.
  custom: DropOneByOne<Option<CustomPredicate>>,
}

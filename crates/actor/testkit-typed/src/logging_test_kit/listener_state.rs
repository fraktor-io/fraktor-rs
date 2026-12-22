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

//! The filters armed on one system.

use std::{
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use fraktor_actor_kernel::kernel::message::Message;

use crate::logging_test_kit::{armed_filter::ArmedFilter, LoggingEvent};

/// The filters armed on one system, newest first.
///
/// Mirrors the filter list of Pekko's `TestAppender`: `addTestFilter`
/// prepends, `removeTestFilter` removes the first equal filter, and an event
/// is counted by the first filter that accepts it. Pekko keeps one appender
/// per Logback logger and an event reaches the appenders of its logger and of
/// the loggers above it, so each logger name keeps its own first match.
pub(crate) struct ListenerState {
  filters: Mutex<Vec<Arc<ArmedFilter>>>,
}

impl ListenerState {
  /// Creates the state of a listener without filters.
  pub(crate) fn new() -> Self {
    Self { filters: Mutex::new(Vec::new()) }
  }

  fn filters(&self) -> MutexGuard<'_, Vec<Arc<ArmedFilter>>> {
    self.filters.lock().unwrap_or_else(PoisonError::into_inner)
  }

  /// Arms `filter` ahead of the filters armed before it.
  ///
  /// Mirrors `TestAppender.addTestFilter` (`filters ::= filter`).
  pub(crate) fn add(&self, filter: Arc<ArmedFilter>) {
    self.filters().insert(0, filter);
  }

  /// Disarms the first armed `filter`, and returns it with whether no filter
  /// is left.
  ///
  /// Mirrors `TestAppender.removeTestFilter`. The caller drops the returned
  /// filter once it holds no lock, as its predicate may run code when it is
  /// dropped.
  pub(crate) fn remove(&self, filter: &Arc<ArmedFilter>) -> (Option<Arc<ArmedFilter>>, bool) {
    let mut filters = self.filters();
    let removed = filters.iter().position(|armed| Arc::ptr_eq(armed, filter)).map(|position| filters.remove(position));
    (removed, filters.is_empty())
  }

  /// Handles one message the listener received.
  pub(crate) fn receive(&self, message: &Message) {
    if let Some(event) = LoggingEvent::from_message(message) {
      self.offer(&event);
    }
  }

  /// Offers `event` to the armed filters, newest first; for each logger name
  /// the first filter that accepts the event counts it.
  ///
  /// Mirrors `TestAppender.filter`, which stops at the first filter that
  /// accepts an event and takes a filter that throws as not accepting it.
  /// The filters are copied out of the lock, so a predicate runs with no
  /// lock held.
  fn offer(&self, event: &LoggingEvent) {
    let filters = self.filters().clone();
    let mut counted: Vec<&str> = Vec::new();
    for filter in &filters {
      let logger_name = filter.kit().effective_logger_name();
      if counted.contains(&logger_name) || !filter.kit().listens_to(event.logger_name()) {
        continue;
      }
      if panic::catch_unwind(AssertUnwindSafe(|| filter.apply(event))).unwrap_or(false) {
        counted.push(logger_name);
      }
    }
  }
}

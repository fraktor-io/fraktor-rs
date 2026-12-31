// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! In-memory logger used by `StubbedActorContext`.

use std::{
  mem,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::logging::{ActorLogger, LogLevel};

use crate::behavior_test_kit::captured_log_event::CapturedLogEvent;

/// Captures every log entry emitted through `StubbedActorContext::log`.
///
/// Mirrors the `SubstituteLoggerFactory` event queue in
/// `StubbedActorContext.scala`.
pub(crate) struct StubbedLogger {
  entries: Arc<Mutex<DropOneByOne<Vec<CapturedLogEvent>>>>,
}

impl StubbedLogger {
  /// Creates an empty stubbed logger.
  pub(crate) fn new() -> Self {
    Self { entries: Arc::default() }
  }

  /// Returns a snapshot of all captured log events in recording order without
  /// clearing the queue.
  pub(crate) fn entries(&self) -> Vec<CapturedLogEvent> {
    let guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
    guard.to_vec()
  }

  /// Clears all captured log events.
  pub(crate) fn clear(&self) {
    let drained = {
      let mut guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
      mem::take(&mut *guard)
    };
    drop(drained);
  }
}

impl ActorLogger for StubbedLogger {
  fn log(&self, level: LogLevel, message: &str, cause: Option<FailureCause>, marker: Option<&str>) {
    let event = CapturedLogEvent::with_details(level, message, cause, marker.map(str::to_owned));
    let mut guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
    guard.push(event);
  }
}

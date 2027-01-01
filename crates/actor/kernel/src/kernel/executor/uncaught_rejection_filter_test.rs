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

//! #3990: which filter answers for a rejection that nobody has caught.

use super::*;

use crate::kernel::actor::logging::filter::{LoggingFilter, LoggingFilterSetup};
use crate::kernel::actor::logging::{ActorLogClass, LogEvent};
use crate::kernel::dispatch::pool::{Refusal, SecondRefusal};
use fraktor_actor_port::{RejectedExecution, Runnable};

/// Refuses every level.
struct Closed;

impl LoggingFilter for Closed {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }
}

/// Keeps the text of each event.
#[derive(Default)]
struct Texts(Mutex<Vec<String>>);

impl EventSink for Texts {
  fn publish(&self, event: &dyn LogEvent) {
    self.0.lock().unwrap().push(event.message().unwrap_or_default().to_string());
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Pekko's system keeps one `logFilter` for its whole life (`ActorSystem.scala:987-994`),
/// while its loggers stop with `/system` (`ActorRefProvider.scala:375`).
#[test]
fn an_uncaught_rejection_asks_the_filter_of_the_system_after_its_loggers_have_stopped() {
  let setup = ActorSystemSetup::empty().with_setup(LoggingFilterSetup::new(|_stream| Arc::new(Closed)));
  let system = ActorSystem::with_setup("UncaughtRejection", Arc::new(ChannelBoundary::new()), setup);
  let texts = Arc::new(Texts::default());
  system.set_event_sink(Arc::clone(&texts) as Arc<dyn EventSink>);
  drop(system.event_stream().stop_default_loggers());

  let (_task, refusal) = Refusal::split(RejectedExecution::new(Runnable::new(|| {})));
  system.executor_for_test().report_uncaught_rejection(SecondRefusal::new(refusal));

  assert_eq!(*texts.0.lock().unwrap(), Vec::<String>::new());
}

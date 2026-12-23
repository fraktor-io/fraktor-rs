// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, WeakActorSystem},
    logging::{Debug, Error, Info, LogEvent, LogLevel, LogMarker, Warning},
  },
  event::EventClass,
};

use super::test_time::TestTime;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CapturedLog {
  pub(crate) level: LogLevel,
  pub(crate) source: String,
  pub(crate) message: String,
  pub(crate) has_cause: bool,
  pub(crate) cause_message: Option<String>,
  pub(crate) marker: Option<LogMarker>,
}

impl CapturedLog {
  pub(crate) fn plain(level: LogLevel, source: impl Into<String>, message: impl Into<String>) -> Self {
    Self { level, source: source.into(), message: message.into(), has_cause: false, cause_message: None, marker: None }
  }

  pub(crate) fn with_marker(
    level: LogLevel,
    source: impl Into<String>,
    message: impl Into<String>,
    marker: LogMarker,
  ) -> Self {
    Self {
      level,
      source: source.into(),
      message: message.into(),
      has_cause: false,
      cause_message: None,
      marker: Some(marker),
    }
  }

  fn from_event<E: LogEvent>(level: LogLevel, ev: &E) -> Self {
    let mut entry = Self::plain(level, ev.log_source(), ev.message().unwrap_or_default());
    entry.marker = ev.marker().cloned();
    entry
  }

  fn caused_by<E: LogEvent>(mut self, ev: &E) -> Self {
    self.has_cause = ev.cause_name().is_some();
    self.cause_message = ev.cause_message().map(str::to_string);
    self
  }
}

pub(crate) struct LogProbe {
  records: Arc<Mutex<Vec<CapturedLog>>>,
  system: WeakActorSystem,
}

static PROBE_COUNTER: AtomicUsize = AtomicUsize::new(0);

impl LogProbe {
  pub(crate) fn attach(system: &mut ActorSystem) -> Self {
    let stream = system.event_stream();
    stream.set_log_level(LogLevel::Debug);
    let records = Arc::new(Mutex::new(Vec::new()));
    let sink = records.clone();
    let name = format!("logProbe-{}", PROBE_COUNTER.fetch_add(1, Ordering::Relaxed));
    let reference = system.function_ref(&name, move |_sender, message| {
      let captured = message
        .downcast_ref::<Debug>()
        .map(|ev| CapturedLog::from_event(LogLevel::Debug, ev))
        .or_else(|| message.downcast_ref::<Info>().map(|ev| CapturedLog::from_event(LogLevel::Info, ev)))
        .or_else(|| {
          message.downcast_ref::<Warning>().map(|ev| CapturedLog::from_event(LogLevel::Warning, ev).caused_by(ev))
        })
        .or_else(|| {
          message.downcast_ref::<Error>().map(|ev| CapturedLog::from_event(LogLevel::Error, ev).caused_by(ev))
        });
      if let Some(entry) = captured {
        sink.lock().expect("log probe records").push(entry);
      }
    });
    for class in
      [EventClass::of::<Debug>(), EventClass::of::<Info>(), EventClass::of::<Warning>(), EventClass::of::<Error>()]
    {
      stream.subscribe(Some(reference.clone()), class);
    }
    Self { records, system: system.downgrade() }
  }

  pub(crate) fn wait_for(&self, expected_count: usize) -> Vec<CapturedLog> {
    let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
    loop {
      self.system.run_until_idle();
      let len = self.records.lock().expect("log probe").len();
      if len >= expected_count || Instant::now() >= deadline {
        break;
      }
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
    self.records.lock().expect("log probe").clone()
  }

  pub(crate) fn clear(&self) {
    self.system.run_until_idle();
    self.records.lock().expect("log probe").clear();
  }
}

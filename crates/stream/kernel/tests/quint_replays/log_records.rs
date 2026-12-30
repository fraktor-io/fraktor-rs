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

//! What an actor system logs while a replay runs.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{Debug, Error, Info, LogEvent, LogLevel, Warning},
  },
  event::EventClass,
};

#[derive(Clone, Debug)]
pub(crate) struct Record {
  pub(crate) level: LogLevel,
  pub(crate) source: String,
  pub(crate) message: String,
  pub(crate) has_cause: bool,
}

impl Record {
  fn of<E: LogEvent>(level: LogLevel, event: &E, has_cause: bool) -> Self {
    Self {
      level,
      source: event.log_source().to_string(),
      message: event.message().unwrap_or_default().to_string(),
      has_cause,
    }
  }
}

/// The logs of a system at every level, oldest first.
pub(crate) struct LogRecords(Arc<Mutex<Vec<Record>>>);

impl LogRecords {
  pub(crate) fn attach(system: &mut ActorSystem) -> Self {
    let stream = system.event_stream();
    stream.set_log_level(LogLevel::Debug);
    let records: Arc<Mutex<Vec<Record>>> = Arc::default();
    let sink = records.clone();
    let reference = system.function_ref("logRecords", move |_sender, message| {
      let record = if let Some(event) = message.downcast_ref::<Error>() {
        Record::of(LogLevel::Error, event, event.cause_name().is_some())
      } else if let Some(event) = message.downcast_ref::<Warning>() {
        Record::of(LogLevel::Warning, event, event.cause_name().is_some())
      } else if let Some(event) = message.downcast_ref::<Info>() {
        Record::of(LogLevel::Info, event, false)
      } else if let Some(event) = message.downcast_ref::<Debug>() {
        Record::of(LogLevel::Debug, event, false)
      } else {
        return;
      };
      sink.lock().expect("records").push(record);
    });
    for class in
      [EventClass::of::<Error>(), EventClass::of::<Warning>(), EventClass::of::<Info>(), EventClass::of::<Debug>()]
    {
      stream.subscribe(Some(reference.clone()), class);
    }
    Self(records)
  }

  /// What was delivered so far; the caller runs the system until it is idle.
  pub(crate) fn all(&self) -> Vec<Record> {
    self.0.lock().expect("records").clone()
  }
}

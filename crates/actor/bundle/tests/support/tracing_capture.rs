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

use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};

use tracing_core::dispatcher::{self, Dispatch};
use tracing_core::event::Event;
use tracing_core::field::{Field, Visit};
use tracing_core::metadata::Metadata;
use tracing_core::span;
use tracing_core::subscriber::Subscriber;

use super::captured_event::CapturedEvent;

/// The process's global `tracing` subscriber, which keeps every event.
///
/// Tests of one binary run on several threads and share it, so each test picks
/// its own events, by the name of its actor system.
pub struct TracingCapture {
  events: Mutex<Vec<CapturedEvent>>,
}

impl TracingCapture {
  /// Installs the capture as the global subscriber the first time and returns it.
  pub fn install() -> &'static TracingCapture {
    static CAPTURE: OnceLock<Arc<TracingCapture>> = OnceLock::new();
    CAPTURE.get_or_init(|| {
      let capture = Arc::new(TracingCapture { events: Mutex::new(Vec::new()) });
      dispatcher::set_global_default(Dispatch::new(capture.clone())).expect("no other global subscriber");
      capture
    })
  }

  /// Returns the events for which `pick` holds, in the order they came.
  pub fn events(&self, pick: impl Fn(&CapturedEvent) -> bool) -> Vec<CapturedEvent> {
    self.events.lock().unwrap().iter().filter(|event| pick(event)).cloned().collect()
  }
}

struct Fields<'a>(&'a mut Vec<(String, String)>);

impl Visit for Fields<'_> {
  fn record_str(&mut self, field: &Field, value: &str) {
    self.0.push((field.name().to_string(), value.to_string()));
  }

  fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
    self.0.push((field.name().to_string(), format!("{value:?}")));
  }
}

impl Subscriber for TracingCapture {
  fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
    true
  }

  fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
    span::Id::from_u64(1)
  }

  fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

  fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

  fn event(&self, event: &Event<'_>) {
    let mut fields = Vec::new();
    event.record(&mut Fields(&mut fields));
    let metadata = event.metadata();
    self.events.lock().unwrap().push(CapturedEvent {
      level: *metadata.level(),
      target: metadata.target().to_string(),
      fields,
    });
  }

  fn enter(&self, _span: &span::Id) {}

  fn exit(&self, _span: &span::Id) {}
}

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

//! Checks the events `TracingLogger` sends past its callsite limit.

// `TracingLogger` leaks the `tracing` metadata of at most 1024 shapes of
// event, and sends an event of a new shape after that with the logger name and
// the other fields as text (#1219). This binary has a process of its own,
// since filling the table would change what the other tests' events look like.

mod support {
  mod captured_event;
  mod tracing_capture;

  pub(super) use captured_event::CapturedEvent;
  pub(super) use tracing_capture::TracingCapture;
}

use std::time::Duration;

use fraktor_actor::adaptor::TracingLogger;
use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher, Mdc, MdcValue};
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use support::{CapturedEvent, TracingCapture};
use tracing_core::metadata::Level;

const SOURCE: &str = "TracingLoggerCallsiteLimit";
const EVENTS: usize = 1100;

fn is_ours(event: &CapturedEvent) -> bool {
  event.field("message") == Some("shape")
}

#[test]
fn events_past_the_callsite_limit_carry_the_logger_name_and_the_fields_as_text() {
  let capture = TracingCapture::install();
  let mut spec = FraktorSpec::new("TracingLoggerCallsiteLimit");
  let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
  let stream = spec.system().event_stream();
  stream.start_default_loggers(&[logger], LogLevel::Info).expect("the loggers start");

  let mut log = LogPublisher::new(&stream, SOURCE, LogClass::new(0));
  for index in 0..EVENTS {
    let mut mdc = Mdc::new();
    mdc.insert(format!("key{index}"), MdcValue::from(index));
    log.set_mdc(Some(&mdc));
    log.log::<&str>(LogLevel::Info, "shape", &[]);
  }
  spec.await_cond(|| capture.events(is_ours).len() == EVENTS, Duration::from_secs(10));

  let events = capture.events(is_ours);
  let (fallback, shaped): (Vec<_>, Vec<_>) =
    events.iter().partition(|event| event.target == "fraktor_actor::adaptor::tracing_logger");
  assert!(shaped.len() <= 1024, "{} shapes were leaked", shaped.len());
  assert!(shaped.len() >= 1024 - 8, "the table filled up early, at {}", shaped.len());
  assert!(shaped.iter().all(|event| event.target == SOURCE));
  let last = fallback.last().expect("the events past the limit use the fallback");
  assert_eq!(last.names(), ["message", "logger", "attributes"]);
  assert_eq!(last.level, Level::INFO);
  assert_eq!(last.field("logger"), Some(SOURCE));
  let attributes = last.field("attributes").expect("the fallback has the attributes");
  assert!(attributes.contains(&format!("key{}={}", EVENTS - 1, EVENTS - 1)), "{attributes}");
  assert!(attributes.contains(&format!("pekkoSource={SOURCE}")), "{attributes}");
  spec.terminate();
}

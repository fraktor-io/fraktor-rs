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

//! Port of `stream-tests/.../scaladsl/FlowWithContextLogSpec.scala` (Pekko v2.0.0).
//!
//! [`SourceWithContext`] is a flow that reads the raw elements, so `source.asSourceWithContext(f)` is that flow behind
//! the source.

extern crate fraktor_actor;

use std::{
  fmt,
  sync::{Arc, Mutex},
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::logging::{Debug, LogEvent, LogLevel},
  event::EventClass,
};
use fraktor_stream_kernel::kernel::{
  async_time::{FlowWithContext, SourceWithContext},
  attributes::{Attributes, LogLevelsAttribute},
  dsl::{Sink, Source},
};
use fraktor_stream_testkit::testkit::StreamTestKit;

use super::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

/// `Message` (`SourceWithContextSpec.scala:28`), with the `toString` of a case class.
#[derive(Clone)]
struct Message {
  data: &'static str,
  offset: i64,
}

impl fmt::Display for Message {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Message({},{})", self.data, self.offset)
  }
}

type Messages = SourceWithContext<Message, Message, i64>;
type Logging = FlowWithContext<(Message, i64), Message, i64>;

const ONE: [Message; 1] = [Message { data: "a", offset: 1 }];
const TWO: [Message; 2] = [Message { data: "a", offset: 1 }, Message { data: "b", offset: 2 }];

/// `asSourceWithContext(m => m.offset)`.
fn with_offsets() -> Messages {
  SourceWithContext::as_source_with_context(|m: &Message| m.offset)
}

/// `Attributes.logLevels(onElement = Off, onFinish = DebugLevel, onFailure = DebugLevel)`.
fn disable_element_logging() -> Attributes {
  Attributes::log_levels(LogLevelsAttribute::OFF, LogLevel::Debug, LogLevel::Debug)
}

/// Runs `messages` through `source` into `Sink.ignore`, and expects that `LogSrc` logs exactly `expected` at the level
/// `Debug`. All stages stop (`StreamSpec.scala:46-73`).
fn expect_logs(messages: &[Message], source: Messages, expected: &[&str]) {
  let mut mat = StreamSystem::start();
  let supervisor = mat.supervisor().expect("a supervisor").actor_ref().path().to_string();
  let log_src = format!("org.apache.pekko.stream.Log({supervisor})");
  let logs: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
  let sink = logs.clone();
  let probe = mat.actors().function_ref("logProbe", move |_sender, message| {
    if let Some(event) = message.downcast_ref::<Debug>().filter(|event| event.log_source().contains("stream.Log")) {
      let text = event.message().unwrap_or_default().to_string();
      sink.lock().expect("logs").push((event.log_source().to_string(), text));
    }
  });
  let events = mat.actors().event_stream();
  events.set_log_level(LogLevel::Debug);
  events.subscribe(Some(probe), EventClass::of::<Debug>());

  StreamTestKit::assert_all_stages_stopped(&mat, || {
    let stream = Source::from_vec(messages.to_vec()).via(source.as_flow());
    drop(stream.run_with(&Sink::ignore(), &mat).expect("the stream runs"));
  });
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  while logs.lock().expect("logs").len() < expected.len() && Instant::now() < deadline {
    mat.actors().run_until_idle();
    sleep(dilated(Duration::from_millis(2)));
  }
  let expected: Vec<_> = expected.iter().map(|text| (log_src.clone(), (*text).to_string())).collect();
  assert_eq!(*logs.lock().expect("logs"), expected);
}

/// log() from FlowWithContextOps must: on FlowWithContext must: log each element
/// (`FlowWithContextLogSpec.scala:42-53`).
#[test]
fn on_flow_with_context_log_each_element() {
  let logging = Logging::identity().log("my-log");
  expect_logs(
    &TWO,
    with_offsets().via(logging),
    &["[my-log] Element: Message(a,1)", "[my-log] Element: Message(b,2)", "[my-log] Upstream finished."],
  );
}

/// log() from FlowWithContextOps must: on FlowWithContext must: allow extracting value to be logged
/// (`FlowWithContextLogSpec.scala:55-61`).
#[test]
fn on_flow_with_context_allow_extracting_value_to_be_logged() {
  let logging = Logging::identity().log_with_extract("my-log2", |m| m.data);
  expect_logs(&ONE, with_offsets().via(logging), &["[my-log2] Element: a", "[my-log2] Upstream finished."]);
}

/// log() from FlowWithContextOps must: on FlowWithContext must: allow disabling element logging
/// (`FlowWithContextLogSpec.scala:63-75`).
#[test]
fn on_flow_with_context_allow_disabling_element_logging() {
  let logging = Logging::identity().log("my-log3").with_attributes(disable_element_logging());
  expect_logs(&TWO, with_offsets().via(logging), &["[my-log3] Upstream finished."]);
}

/// log() from FlowWithContextOps must: on SourceWithContext must: log each element
/// (`FlowWithContextLogSpec.scala:81-91`).
#[test]
fn on_source_with_context_log_each_element() {
  expect_logs(
    &TWO,
    with_offsets().log("my-log4"),
    &["[my-log4] Element: Message(a,1)", "[my-log4] Element: Message(b,2)", "[my-log4] Upstream finished."],
  );
}

/// log() from FlowWithContextOps must: on SourceWithContext must: allow extracting value to be logged
/// (`FlowWithContextLogSpec.scala:93-102`).
#[test]
fn on_source_with_context_allow_extracting_value_to_be_logged() {
  let source = with_offsets().log_with_extract("my-log5", |m| m.data);
  expect_logs(&ONE, source, &["[my-log5] Element: a", "[my-log5] Upstream finished."]);
}

/// log() from FlowWithContextOps must: on SourceWithContext must: allow disabling element logging
/// (`FlowWithContextLogSpec.scala:104-117`).
#[test]
fn on_source_with_context_allow_disabling_element_logging() {
  let source = with_offsets().log("my-log6").with_attributes(disable_element_logging());
  expect_logs(&TWO, source, &["[my-log6] Upstream finished."]);
}

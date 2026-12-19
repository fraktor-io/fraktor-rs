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

use std::any::Any;
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::logging::{
  marker::LogMarkerAdapter, Debug, Error, EventSink, Info, LogClass, LogEvent, LogLevel, LogMarker, MdcValue, Warning,
};
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Dropped, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_testkit::fraktorspec::FraktorSpec;

use core::mem;
const MESSAGE_CLASS: &str = "pekkoMessageClass";

fn subscribe_to_info(spec: &FraktorSpec) {
  assert!(spec.system().event_stream().subscribe(Some(spec.test_actor()), EventClass::of::<Info>()));
}

#[track_caller]
fn assert_dead_letter_info(info: &Info, source: &str, log_class: i32, message_class: &str) {
  assert_eq!(info.level(), LogLevel::Info);
  assert_eq!(info.log_source(), source);
  assert_eq!(info.log_class(), log_class);
  assert!(info.mdc().is_empty());
  assert!(info.marker().is_some());
  assert_eq!(info.marker_name(), Some("pekkoDeadLetter"));
  assert_eq!(info.marker_property(MESSAGE_CLASS), Some(&MdcValue::from(message_class)));
  assert_eq!(info.marker_property("unknown"), None);
}

#[test]
fn default_listener_logs_dead_letters_from_delivery() {
  let mut spec = FraktorSpec::new("DeadLetterLogDelivery");
  subscribe_to_info(&spec);
  let recipient = spec.system().dead_letters();
  let sender = spec.system_mut().actor_of(Props::empty());
  recipient.tell(42_i32, sender);
  let info: Info = spec.expect_msg_type();
  assert_dead_letter_info(&info, &recipient.path().to_string(), -1, "i32");
  spec.terminate();
}

#[test]
fn default_listener_uses_the_leaf_type_and_outer_recipient_of_nested_notifications() {
  let mut spec = FraktorSpec::new("DeadLetterLogNested");
  subscribe_to_info(&spec);
  let stream = spec.system().event_stream();
  let inner_recipient = spec.system().dead_letters();
  let sender = spec.system().resolve_actor_ref(&inner_recipient.path().parent());
  let top_level = spec.system_mut().actor_of(Props::empty());
  let missing = spec.system().resolve_actor_ref(&top_level.path().with_child("missing"));

  for (recipient, class) in [(top_level.clone(), -2), (missing, 0)] {
    let dropped = Dropped::new(42_i32, "sample", Some(sender.clone()), inner_recipient.clone());
    let inner = DeadLetter::new(dropped, sender.clone(), inner_recipient.clone());
    stream.publish(DeadLetter::new(inner, sender.clone(), recipient.clone()));
    let info: Info = spec.expect_msg_type();
    assert_dead_letter_info(&info, &recipient.path().to_string(), class, "i32");
  }

  stream.publish(DeadLetter::new(42_u64, sender, top_level.clone()));
  let info: Info = spec.expect_msg_type();
  assert_dead_letter_info(&info, &top_level.path().to_string(), -2, "u64");
  spec.terminate();
}

#[test]
fn ordinary_and_security_info_keep_their_marker_contract() {
  let mut spec = FraktorSpec::new("DeadLetterLogMarkerControls");
  subscribe_to_info(&spec);
  let stream = spec.system().event_stream();

  stream.publish(Info::new("ordinary".to_string(), 17, "sample"));
  let ordinary: Info = spec.expect_msg_type();
  assert_eq!(ordinary.log_class(), 17);
  assert!(ordinary.mdc().is_empty());
  assert_eq!(ordinary.marker(), None);
  assert_eq!(ordinary.marker_name(), None);
  assert_eq!(ordinary.marker_property(MESSAGE_CLASS), None);

  LogMarkerAdapter::new(stream, "security", LogClass::new(23)).info(LogMarker::security(), "sample");
  let security: Info = spec.expect_msg_type();
  assert_eq!(security.log_class(), 23);
  assert!(security.mdc().is_empty());
  assert_eq!(security.marker(), Some(&LogMarker::security()));
  assert_eq!(security.marker_name(), Some("SECURITY"));
  assert_eq!(security.marker_property(MESSAGE_CLASS), None);
  spec.terminate();
}

#[derive(Debug, PartialEq, Eq)]
struct RecordedLogEvent {
  level: LogLevel,
  log_source: String,
  log_class: i32,
  marker_name: Option<String>,
  message_class: Option<String>,
  unknown_property: Option<String>,
}

struct RecordingEventSink {
  events: Mutex<Vec<RecordedLogEvent>>,
}

impl RecordingEventSink {
  fn new() -> Self {
    Self { events: Mutex::new(Vec::new()) }
  }

  fn take(&self) -> Vec<RecordedLogEvent> {
    mem::take(&mut *self.events.lock().unwrap())
  }
}

impl EventSink for RecordingEventSink {
  fn publish(&self, event: &dyn LogEvent) {
    self.events.lock().unwrap().push(RecordedLogEvent {
      level: event.level(),
      log_source: event.log_source().to_owned(),
      log_class: event.log_class(),
      marker_name: event.marker_name().map(str::to_owned),
      message_class: event.marker_property(MESSAGE_CLASS).and_then(|value| value.downcast_ref::<String>()).cloned(),
      unknown_property: event.marker_property("unknown").and_then(|value| value.downcast_ref::<String>()).cloned(),
    });
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

#[test]
fn event_sink_observes_dead_letter_marker_and_log_class_through_log_event() {
  let mut spec = FraktorSpec::new("DeadLetterEventSinkMetadata");
  let sink = Arc::new(RecordingEventSink::new());
  spec.system().set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);

  let dead_letters = spec.system().dead_letters();
  let sender = spec.system_mut().actor_of(Props::empty());
  dead_letters.tell(42_i32, sender.clone());
  spec.system_mut().run_until_idle();

  let top_level = spec.system_mut().actor_of(Props::empty());
  spec.system().event_stream().publish(DeadLetter::new(42_i32, sender, top_level.clone()));
  spec.system_mut().run_until_idle();

  let recorded = sink.take();
  assert_eq!(recorded.len(), 2);
  assert_eq!(
    recorded[0],
    RecordedLogEvent {
      level: LogLevel::Info,
      log_source: dead_letters.path().to_string(),
      log_class: -1,
      marker_name: Some("pekkoDeadLetter".to_owned()),
      message_class: Some("i32".to_owned()),
      unknown_property: None,
    }
  );
  assert_eq!(
    recorded[1],
    RecordedLogEvent {
      level: LogLevel::Info,
      log_source: top_level.path().to_string(),
      log_class: -2,
      marker_name: Some("pekkoDeadLetter".to_owned()),
      message_class: Some("i32".to_owned()),
      unknown_property: None,
    }
  );
  spec.terminate();
}

#[test]
fn dyn_log_event_reports_marker_consistently_for_ordinary_security_and_error_events() {
  let mut spec = FraktorSpec::new("DeadLetterDynLogEventControls");
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(spec.test_actor()), EventClass::of::<Info>()));
  assert!(stream.subscribe(Some(spec.test_actor()), EventClass::of::<Error>()));

  let ordinary_info = Info::new("ordinary".to_string(), 17, "sample");
  let ordinary_dyn: &dyn LogEvent = &ordinary_info;
  assert_eq!(ordinary_dyn.marker_name(), None);
  assert_eq!(ordinary_dyn.marker_property(MESSAGE_CLASS), None);

  let adapter = LogMarkerAdapter::new(stream, "security", LogClass::new(23));
  adapter.info(LogMarker::security(), "sample info");
  let security_info: Info = spec.expect_msg_type();
  let security_info_dyn: &dyn LogEvent = &security_info;
  assert_eq!(security_info_dyn.marker_name(), Some("SECURITY"));
  assert_eq!(security_info_dyn.marker_property(MESSAGE_CLASS), None);

  adapter.error(LogMarker::security(), "boom", "sample error");
  let security_error: Error = spec.expect_msg_type();
  let security_error_dyn: &dyn LogEvent = &security_error;
  assert_eq!(security_error_dyn.marker_name(), Some("SECURITY"));
  assert_eq!(security_error_dyn.marker_property(MESSAGE_CLASS), None);

  let plain_error = Error::new("plain-error".to_string(), 5, "sample");
  let plain_error_dyn: &dyn LogEvent = &plain_error;
  assert_eq!(plain_error_dyn.marker_name(), None);
  assert_eq!(plain_error_dyn.marker_property(MESSAGE_CLASS), None);

  let debug = Debug::new("debug".to_string(), 7, "sample");
  let debug_dyn: &dyn LogEvent = &debug;
  assert_eq!(debug_dyn.marker_name(), None);
  assert_eq!(debug_dyn.marker_property(MESSAGE_CLASS), None);

  let warning = Warning::new("warning".to_string(), 11, "sample");
  let warning_dyn: &dyn LogEvent = &warning;
  assert_eq!(warning_dyn.marker_name(), None);
  assert_eq!(warning_dyn.marker_property(MESSAGE_CLASS), None);

  spec.terminate();
}

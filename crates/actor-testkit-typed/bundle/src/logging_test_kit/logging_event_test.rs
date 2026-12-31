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

use std::{any::TypeId, collections::BTreeMap};

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{Debug, Error, Info, Warning},
    supervision::{ActorError, FailureCause},
  },
  message::Message,
};
use fraktor_actor_typed_kernel::logging::{LogLevel, TraceLogEvent};

use crate::{
  logging_test_kit::{LoggingEvent, LoggingTestKit},
  TestError,
};

const SOURCE_THREAD_KEY: &str = "sourceThread";

fn source() -> String {
  String::from("pekko://LoggingEventTest/user/subject")
}

fn cause() -> FailureCause {
  FailureCause::from(ActorError::from(TestError::new("boom")))
}

fn converted(message: Message) -> LoggingEvent {
  LoggingEvent::from_message(&message).expect("a log event")
}

fn event_on(thread_name: Option<&str>, source_thread: Option<&str>) -> LoggingEvent {
  let mdc = source_thread.map(|name| (SOURCE_THREAD_KEY.to_owned(), name.to_owned()));
  let event = LoggingEvent::new(LogLevel::Info, "logger", "message").with_mdc(BTreeMap::from_iter(mdc));
  match thread_name {
    | Some(name) => event.with_thread_name(name),
    | None => event,
  }
}

#[test]
fn an_event_with_a_cause_keeps_its_message_and_its_type() {
  for (level, message) in [
    (LogLevel::Error, Message::new(Error::with_failure_cause(&cause(), source(), 0, "failed"))),
    (LogLevel::Warn, Message::new(Warning::with_failure_cause(&cause(), source(), 0, "failed"))),
    (LogLevel::Trace, Message::new(TraceLogEvent::with_failure_cause(&cause(), source(), "failed"))),
  ] {
    let event = converted(message);

    assert_eq!(event.level(), level);
    assert_eq!(event.message(), Some("failed"), "{level:?}");
    assert_eq!(event.cause_message(), Some("boom"), "{level:?}");
    assert_eq!(event.cause_type_id(), Some(TypeId::of::<TestError>()), "{level:?}");
  }
}

#[test]
fn an_event_without_a_cause_has_no_cause_message() {
  for (level, message) in [
    (LogLevel::Error, Message::new(Error::new(source(), 0, "message"))),
    (LogLevel::Warn, Message::new(Warning::new(source(), 0, "message"))),
    (LogLevel::Info, Message::new(Info::new(source(), 0, "message"))),
    (LogLevel::Debug, Message::new(Debug::new(source(), 0, "message"))),
    (LogLevel::Trace, Message::new(TraceLogEvent::new(source(), "message"))),
  ] {
    let event = converted(message);

    assert_eq!(event.level(), level);
    assert_eq!((event.cause_name(), event.cause_message()), (None, None), "{level:?}");
  }
}

#[test]
fn a_cause_given_by_its_type_or_name_replaces_the_message_of_the_old_one() {
  let event = converted(Message::new(Error::with_failure_cause(&cause(), source(), 0, "failed")));

  assert_eq!(event.clone().with_cause::<TestError>().cause_message(), None);
  assert_eq!(event.with_cause_named("AnotherError").cause_message(), None);
}

#[test]
fn a_custom_predicate_tells_a_missing_source_thread_apart() {
  let kit = LoggingTestKit::info("message").with_custom(|event| {
    event
      .thread_name()
      .is_some_and(|name| !name.is_empty() && event.mdc().get(SOURCE_THREAD_KEY).map(String::as_str) == Some(name))
  });

  for (thread_name, source_thread, matches) in [
    (Some("worker-1"), Some("worker-1"), true),
    (Some("worker-1"), Some("worker-2"), false),
    (Some("worker-1"), None, false),
    (None, Some("worker-1"), false),
    (None, None, false),
    (Some(""), Some(""), false),
  ] {
    assert_eq!(kit.matches(&event_on(thread_name, source_thread)), matches, "{thread_name:?}, {source_thread:?}");
  }
}

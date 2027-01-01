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

use std::{
  any::TypeId,
  collections::BTreeMap,
  fmt,
  panic::panic_any,
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{Debug, Error, Info, LogClass, LogEvent, LogPublisher, Mdc, MdcValue, Warning},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::logging::{LogLevel, TraceLogEvent};

use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec};

use crate::{
  actor_test_kit::ActorTestKit,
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

/// An application's own cause whose `Debug` text is that of `Error.NoCause`.
#[derive(Debug)]
struct NoCause;

impl fmt::Display for NoCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("disk full")
  }
}

// Slf4jLogger.scala:96-104 leaves out `Error.NoCause` by identity, so a cause
// that only has its name is kept (#3939).
#[test]
fn a_real_cause_called_no_cause_is_kept_from_the_log_of_an_actor_system() {
  let kit = ActorTestKit::new("LoggingEventRealNoCause");
  let stream = kit.system().classic().event_stream();
  let log = LogPublisher::new(&stream, "RealNoCause", LogClass::new(0));

  LoggingTestKit::error("failed")
    .with_cause::<NoCause>()
    .with_custom(|event| event.cause_name() == Some("NoCause") && event.cause_message() == Some("disk full"))
    .expect(kit.system(), || log.error::<_, &str>(Arc::new(NoCause), "failed", &[]));
}

#[test]
fn a_cause_called_no_cause_is_kept_whichever_constructor_made_the_error() {
  for error in [Error::with_cause(NoCause, source(), 0, "failed"), Error::with_cause_name("NoCause", source(), 0, "x")]
  {
    assert_eq!(converted(Message::new(error)).cause_name(), Some("NoCause"));
  }
}

/// Fails with a value that tells neither its type nor a message, and hands on
/// what its restart was given.
struct FailsWithoutAName(mpsc::Sender<FailureCause>);

impl Actor for FailsWithoutAName {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    panic_any(7_u8);
  }

  fn post_restart(&mut self, _: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    self.0.send(reason.clone()).expect("the test waits for the reason");
    Ok(())
  }
}

// Every `Throwable` has a class, so a cause without a name is kept as well.
#[test]
fn a_cause_that_tells_neither_its_type_nor_a_message_is_kept() {
  let mut spec = FraktorSpec::new("LoggingEventNamelessCause");
  let (sender, reasons) = mpsc::channel();
  let actor = spec.system_mut().actor_of(Props::new(move || FailsWithoutAName(sender.clone())));
  actor.tell(Message::new(()), actor.no_sender());
  let mut reason = None;
  spec.await_cond(
    || {
      reason = reasons.try_recv().ok();
      reason.is_some()
    },
    Duration::from_secs(5),
  );
  spec.terminate();
  let reason = reason.expect("the actor restarts");
  assert_eq!((reason.cause_type(), reason.message()), (None, None));

  let error = Error::with_failure_cause(&reason, source(), 0, "failed");
  assert!(EventFilter::typed("Throwable").apply(&error));
  assert!(!EventFilter::typed("NoStackTrace").apply(&error));
  for message in [
    Message::new(error),
    Message::new(Warning::with_failure_cause(&reason, source(), 0, "failed")),
    Message::new(TraceLogEvent::with_failure_cause(&reason, source(), "failed")),
  ] {
    let event = converted(message);
    assert_eq!((event.cause_name(), event.cause_message()), (Some("Throwable"), None), "{:?}", event.level());
    assert_eq!(event.cause_type_id(), reason.type_id(), "{:?}", event.level());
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
/// `TestAppender` reads the MDC that `Slf4jLogger` has filled with the
/// `String.valueOf` of each value (TestAppender.scala:96-98,
/// Slf4jLogger.scala:153), so a `null` is the text `null` and a string is itself.
#[test]
fn a_converted_event_has_the_text_of_each_value_of_the_diagnostic_context() {
  for (value, text) in [
    (MdcValue::new(None::<String>), "null"),
    (MdcValue::new(None::<&'static str>), "null"),
    (MdcValue::new(Some("Custom MDC Values".to_owned())), "Custom MDC Values"),
    (MdcValue::new(Some("Custom MDC Values")), "Custom MDC Values"),
    (MdcValue::new("Custom MDC Values"), "Custom MDC Values"),
    (MdcValue::from("Custom MDC Values"), "Custom MDC Values"),
    (MdcValue::from(3671_i32), "3671"),
  ] {
    let mdc = Mdc::from([("ticketDesc".to_owned(), value)]);
    for message in [
      Message::new(Info::new(source(), 0, "message").with_diagnostics(mdc.clone(), None)),
      Message::new(TraceLogEvent::new(source(), "message").with_diagnostics(mdc, None)),
    ] {
      let event = converted(message);

      assert_eq!(event.mdc().get("ticketDesc").map(String::as_str), Some(text), "{:?}", event.level());
    }
  }
}

// `TestException` mixes in `NoStackTrace` (TestException.scala:21). The filter asks the event, as
// `StdOutLogger` does, so a failure that lost the mark is no `NoStackTrace` for either of them.
#[test]
fn a_filter_calls_a_test_error_a_no_stack_trace_exactly_when_the_loggers_do() {
  for (error, is_no_stack_trace) in
    [(ActorError::no_stack_trace(TestError::new("boom")), true), (ActorError::from(TestError::new("boom")), false)]
  {
    let cause = FailureCause::from(error);
    let error = Error::with_failure_cause(&cause, source(), 0, "failed");
    assert_eq!(error.cause_stack_trace().is_none(), is_no_stack_trace);
    for (level, message) in [
      (LogLevel::Error, Message::new(error)),
      (LogLevel::Warn, Message::new(Warning::with_failure_cause(&cause, source(), 0, "failed"))),
      (LogLevel::Trace, Message::new(TraceLogEvent::with_failure_cause(&cause, source(), "failed"))),
    ] {
      let event = converted(message);
      let accepts = |class: &str| LoggingTestKit::empty().with_cause_named(class).matches(&event);
      assert_eq!(accepts("NoStackTrace"), is_no_stack_trace, "{level:?}");
      assert!(accepts("RuntimeException") && !accepts("IllegalStateException"), "{level:?}");
    }
  }
}

#[test]
fn an_event_without_a_throwable_has_no_cause_without_a_stack_trace() {
  for message in [Message::new(Error::new(source(), 0, "failed")), Message::new(Warning::new(source(), 0, "failed"))] {
    assert!(!LoggingTestKit::empty().with_cause_named("NoStackTrace").matches(&converted(message)));
  }
}

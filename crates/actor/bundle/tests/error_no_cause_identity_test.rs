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

//! `Logging.Error.NoCause` is one object (Logging.scala:869) that Pekko
//! compares by identity (Logging.scala:1165-1167, Slf4jLogger.scala:96-104),
//! so a real cause that is only called `NoCause` is reported as any other
//! (#3939).

use std::{
  cell::RefCell,
  fmt,
  panic::panic_any,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{
      empty_mdc, marker::LogMarkerAdapter, std_out::StdOutLogger, Error, LogClass, LogEvent, LogMarker, LogPublisher,
      Warning,
    },
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

const SOURCE: &str = "ErrorNoCauseIdentity";
const MESSAGE: &str = "failed";

/// An application's own cause whose `Debug` text is `NoCause`.
#[derive(Debug)]
struct NoCause;

impl fmt::Display for NoCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("disk full")
  }
}

#[derive(Default)]
struct Capture(RefCell<Vec<String>>);

impl StdOutLogger for Capture {
  fn println(&self, line: &str) {
    self.0.borrow_mut().push(line.to_owned());
  }
}

fn printed(event: &dyn LogEvent) -> String {
  let logger = Capture::default();
  logger.print(event);
  logger.0.into_inner().concat()
}

/// Every public way to log an error with the cause [`NoCause`], with the cause
/// as `StdOutLogger` writes it.
fn errors_with_a_cause_called_no_cause() -> Vec<(&'static str, Error, &'static str)> {
  let mut spec = FraktorSpec::new(SOURCE);
  let seen: Arc<Mutex<Vec<Error>>> = Arc::default();
  let sink = Arc::clone(&seen);
  let listener = spec.system_mut().function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(event) = message.downcast_ref::<Error>().filter(|event| event.log_source() == SOURCE) {
      sink.lock().unwrap().push(event.clone());
    }
  });
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(listener), EventClass::of::<Error>()));

  LogPublisher::new(&stream, SOURCE, LogClass::new(0)).error::<_, &str>(Arc::new(NoCause), MESSAGE, &[]);
  LogMarkerAdapter::new(stream, SOURCE, LogClass::new(0)).error(LogMarker::new("audit"), NoCause, MESSAGE);
  spec.terminate();

  let mut published = seen.lock().unwrap().drain(..).collect::<Vec<_>>().into_iter();
  let mut next = || published.next().expect("the stream delivers each error as it is published");
  vec![
    ("LogPublisher::error", next(), "NoCause: disk full"),
    ("LogMarkerAdapter::error", next(), "NoCause: disk full"),
    ("Error::with_cause", Error::with_cause(NoCause, SOURCE.to_owned(), 0, MESSAGE), "NoCause"),
    ("Error::with_cause_name", Error::with_cause_name("NoCause", SOURCE.to_owned(), 0, MESSAGE), "NoCause"),
  ]
}

#[test]
fn a_real_cause_called_no_cause_is_a_throwable() {
  for (made_by, event, _) in errors_with_a_cause_called_no_cause() {
    assert_eq!(event.cause_name(), Some("NoCause"), "{made_by}");
    assert!(event.has_throwable(), "{made_by}");
  }
  let warning = Warning::with_cause(NoCause, SOURCE.to_owned(), 0, MESSAGE, empty_mdc());
  assert!(warning.has_throwable());
}

// Logging.scala:1165-1174: `case other` prints the class and the stack trace.
#[test]
fn std_out_logger_prints_a_real_cause_called_no_cause_with_its_stack_trace() {
  for (made_by, event, cause) in errors_with_a_cause_called_no_cause() {
    let text = printed(&event);
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines[0].ends_with(" failed"), "{made_by}: {text}");
    assert_eq!(lines.get(1), Some(&cause), "{made_by}: {text}");
    assert!(event.cause_stack_trace().is_some() && lines.len() > 2, "{made_by}: {text}");
  }
}

// Logging.scala:863 and :1167: an error without a cause has `NoCause`, which prints nothing.
#[test]
fn an_error_without_a_cause_has_no_throwable_and_prints_none() {
  let event = Error::new(SOURCE.to_owned(), 0, MESSAGE);

  assert!(!event.has_throwable());
  assert_eq!((event.cause_name(), event.cause_message()), (None, None));
  assert!(event.cause_stack_trace().is_none());
  let text = printed(&event);
  assert!(text.ends_with(" failed") && text.lines().count() == 1, "{text}");
}

/// Fails with a value that tells neither its type nor a message, and logs what
/// its restart was given.
struct FailsWithoutAName(Arc<Mutex<Option<Error>>>);

impl Actor for FailsWithoutAName {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    panic_any(7_u8);
  }

  fn post_restart(&mut self, _: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    assert_eq!((reason.cause_type(), reason.message()), (None, None));
    *self.0.lock().unwrap() = Some(Error::with_failure_cause(reason, SOURCE.to_owned(), 0, MESSAGE));
    Ok(())
  }
}

// Every `Throwable` has a class, so a cause without a name is reported as well.
#[test]
fn a_cause_that_tells_neither_its_type_nor_a_message_is_a_throwable() {
  let mut spec = FraktorSpec::new(SOURCE);
  let logged: Arc<Mutex<Option<Error>>> = Arc::default();
  let sink = Arc::clone(&logged);
  let actor = spec.system_mut().actor_of(Props::new(move || FailsWithoutAName(Arc::clone(&sink))));
  actor.tell(Message::new(()), actor.no_sender());
  spec.await_cond(|| logged.lock().unwrap().is_some(), Duration::from_secs(5));
  spec.terminate();

  let event = logged.lock().unwrap().take().expect("the restart logs its reason");
  assert!(event.has_throwable());
  assert_eq!((event.cause_name(), event.cause_message()), (Some("Throwable"), None));
  let text = printed(&event);
  assert_eq!(text.lines().nth(1), Some("Throwable"), "{text}");
}

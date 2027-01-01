// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The contract of `LoggingTestKit` beyond the original's specs: the events
//! it reads from the event stream, the order of nested `expect`s, the
//! failures of `expect`, and the end of its listener (#1395).
//!
//! Mirrors `LoggingTestKitImpl.expect` and `TestAppender` of Pekko v2.0.0
//! (`actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal`).

use std::{
  any::Any,
  collections::BTreeMap,
  io,
  panic::{self, panic_any, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Error, Info, LogEvent, LogLevel as KernelLogLevel, LogMarker, Mdc, MdcValue, Warning},
  },
  event::{EventClass, EventStream},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
  logging::{LogLevel, LogOptions, TraceLogEvent},
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  logging_test_kit::{LoggingEvent, LoggingTestKit},
  TestError, TestKitSettings,
};

/// Short waits, so the cases that time out end quickly.
use fraktor_actor_kernel::kernel::actor::logging::downcast_log_event;
use fraktor_actor_kernel::kernel::actor::logging::LogClass;
use fraktor_actor_kernel::kernel::actor::logging::LogPublisher;
use std::any;
fn short() -> TestKitSettings {
  TestKitSettings::with_time_factor(0.1)
}

fn info(kit: &ActorTestKit, text: &str) {
  kit.system().classic().event_stream().publish(Info::new(String::from("src"), 0, text));
}

fn panic_text(failure: &Box<dyn Any + Send>) -> String {
  failure
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| failure.downcast_ref::<&str>().map(|text| (*text).to_owned()))
    .unwrap_or_default()
}

fn failure_of(code: impl FnOnce()) -> String {
  match panic::catch_unwind(AssertUnwindSafe(code)) {
    | Ok(()) => panic!("expect must fail"),
    | Err(failure) => panic_text(&failure),
  }
}

#[test]
fn expects_one_matching_event_by_default() {
  let mut kit = ActorTestKit::new("LoggingTestKitDefault");
  assert_eq!(LoggingTestKit::empty().occurrences(), 1);
  assert!(LoggingTestKit::empty().check_excess());
  let answer = LoggingTestKit::info("hello-typed").expect(kit.system(), || {
    info(&kit, "hello-typed world");
    42
  });
  assert_eq!(answer, 42, "expect returns what the block returned");
  kit.shutdown_test_kit();
}

#[test]
fn fails_with_the_missing_count_when_an_expected_event_does_not_arrive() {
  let mut kit = ActorTestKit::new("LoggingTestKitMissing");
  let message = failure_of(|| {
    LoggingTestKit::error("never-logged").with_occurrences(2).expect_with_settings(kit.system(), short(), || {
      kit.system().classic().event_stream().publish(Error::new(String::from("src"), 0, "never-logged once"));
    });
  });
  assert!(message.starts_with("Timeout (300ms) waiting for 1 messages on LoggingTestKit"), "{message}");
  kit.shutdown_test_kit();
}

#[test]
fn fails_on_an_excess_event_by_default_and_not_without_check_excess() {
  let mut kit = ActorTestKit::new("LoggingTestKitExcess");
  let message = failure_of(|| {
    LoggingTestKit::info("dup").expect(kit.system(), || {
      info(&kit, "dup 1");
      info(&kit, "dup 2");
    });
  });
  assert!(message.starts_with("Received 1 excess messages on LoggingTestKit"), "{message}");
  LoggingTestKit::info("dup").with_check_excess(false).expect(kit.system(), || {
    info(&kit, "dup 1");
    info(&kit, "dup 2");
  });
  kit.shutdown_test_kit();
}

#[test]
fn unlimited_occurrences_check_no_count() {
  let mut kit = ActorTestKit::new("LoggingTestKitUnlimited");
  let unlimited = LoggingTestKit::info("any").with_occurrences(LoggingTestKit::UNLIMITED_OCCURRENCES);
  unlimited.expect(kit.system(), || {});
  unlimited.expect(kit.system(), || {
    info(&kit, "any 1");
    info(&kit, "any 2");
  });
  kit.shutdown_test_kit();
}

#[test]
fn the_newest_nested_expect_counts_an_event_first() {
  let mut kit = ActorTestKit::new("LoggingTestKitNested");
  let message = failure_of(|| {
    LoggingTestKit::info("shared").expect_with_settings(kit.system(), short(), || {
      LoggingTestKit::info("shared").expect(kit.system(), || info(&kit, "shared"));
    });
  });
  assert!(message.starts_with("Timeout (300ms) waiting for 1 messages"), "the outer expect saw no event: {message}");
  LoggingTestKit::info("outer").expect(kit.system(), || {
    LoggingTestKit::info("inner").expect(kit.system(), || {
      info(&kit, "outer");
      info(&kit, "inner");
    });
  });
  kit.shutdown_test_kit();
}

#[test]
fn expects_on_different_loggers_each_count_an_event() {
  let mut kit = ActorTestKit::new("LoggingTestKitLoggers");
  LoggingTestKit::info("shared").expect(kit.system(), || {
    LoggingTestKit::info("shared").with_logger_name("src").expect(kit.system(), || info(&kit, "shared"));
  });
  kit.shutdown_test_kit();
}

#[test]
fn a_logger_name_takes_the_loggers_below_it() {
  let filter = LoggingTestKit::empty().with_logger_name("a::b");
  let counted = |name: &str| {
    let kit = ActorTestKit::new("LoggingTestKitLoggerNames");
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&seen);
    filter
      .clone()
      .with_custom(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
        true
      })
      .with_occurrences(LoggingTestKit::UNLIMITED_OCCURRENCES)
      .expect(kit.system(), || {
        kit.system().classic().event_stream().publish(Info::new(name.to_owned(), 0, "x"));
      });
    seen.load(Ordering::SeqCst)
  };
  assert_eq!(counted("a::b"), 1);
  assert_eq!(counted("a::b::C"), 1);
  assert_eq!(counted("a::b.c"), 1);
  assert_eq!(counted("a::bc"), 0);
  assert_eq!(counted("a"), 0);
}

#[test]
fn stops_listening_when_the_block_panics() {
  let mut kit = ActorTestKit::new("LoggingTestKitPanic");
  let seen = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&seen);
  let message = failure_of(|| {
    LoggingTestKit::custom(move |_| {
      counter.fetch_add(1, Ordering::SeqCst);
      true
    })
    .expect(kit.system(), || panic!("the block fails"));
  });
  assert_eq!(message, "the block fails", "expect resumes the panic of its block");
  info(&kit, "after");
  kit.system().classic().event_stream().publish(Warning::new(String::from("src"), 0, "after"));
  LoggingTestKit::info("again").expect(kit.system(), || info(&kit, "again"));
  assert_eq!(seen.load(Ordering::SeqCst), 0, "a removed filter sees no event");
  kit.shutdown_test_kit();
}

#[test]
fn a_panicking_predicate_does_not_match() {
  let mut kit = ActorTestKit::new("LoggingTestKitThrowingFilter");
  LoggingTestKit::custom(|_| panic!("the predicate fails")).with_occurrences(0).expect(kit.system(), || {
    info(&kit, "x");
  });
  kit.shutdown_test_kit();
}

#[test]
fn reads_the_failure_of_a_typed_actor() {
  let mut kit = ActorTestKit::new("LoggingTestKitFailure");
  let actor = kit.spawn(Behaviors::receive_message(|_: ()| -> Behavior<()> { panic_any(TestError::new("boom")) }));
  let path = actor.path().to_string();
  LoggingTestKit::error_cause::<TestError>().with_source(path).expect(kit.system(), || actor.tell(()));
  kit.shutdown_test_kit();
}

#[test]
fn converts_a_kernel_event_as_slf4j_logger_does() {
  let event = LoggingEvent::from_log_event(&Warning::new(String::from("pekko://Sys/user/a"), 0, "careful"));
  assert_eq!(event.level(), LogLevel::Warn);
  assert_eq!(event.message(), Some("careful"));
  assert_eq!(event.logger_name(), "pekko://Sys/user/a", "a source without a class names the logger");
  assert_eq!(event.source(), "pekko://Sys/user/a");
  assert_eq!(event.mdc().get("pekkoSource").map(String::as_str), Some("pekko://Sys/user/a"));
  assert_eq!(event.cause_name(), None);
}

#[test]
fn the_default_settings_wait_the_filter_leeway() {
  assert_eq!(TestKitSettings::with_time_factor(1.0).filter_leeway(), Duration::from_secs(3));
}

#[test]
fn a_cause_name_matches_its_subclasses() {
  let mut kit = ActorTestKit::new("LoggingTestKitHierarchy");
  // The kernel names a failed creation ActorInitializationException, a
  // PekkoException.
  LoggingTestKit::error_cause_named("PekkoException").expect(kit.system(), || {
    let actor = kit.spawn(Behaviors::setup(|_: &mut dyn ActorContext<()>| -> Behavior<()> { panic!("simulated") }));
    kit.create_test_probe::<()>().expect_terminated(&actor);
  });
  let mine = LoggingEvent::new(LogLevel::Error, "x", "boom").with_cause_named("MyError");
  assert!(!LoggingTestKit::error_cause_named("RuntimeException").matches(&mine));
  assert!(LoggingTestKit::error_cause_named("RuntimeException")
    .with_cause_subclass("MyError", "RuntimeException")
    .matches(&mine));
  let test_error = LoggingEvent::new(LogLevel::Error, "x", "boom").with_cause_named(any::type_name::<TestError>());
  assert!(
    LoggingTestKit::error_cause_named("RuntimeException").matches(&test_error),
    "TestError is a RuntimeException"
  );
  assert!(!LoggingTestKit::error_cause_named("RuntimeException").matches(&LoggingEvent::new(
    LogLevel::Error,
    "x",
    "boom"
  )));
  kit.shutdown_test_kit();
}

#[test]
fn an_ended_expect_keeps_nothing_it_was_given() {
  let mut kit = ActorTestKit::new("LoggingTestKitLeak");
  let token = Arc::new(());
  let weak = Arc::downgrade(&token);
  LoggingTestKit::custom(move |_| {
    let _held = &token;
    true
  })
  .expect(kit.system(), || info(&kit, "x"));
  assert!(weak.upgrade().is_none(), "the filter, its predicate and the listener are released");
  kit.shutdown_test_kit();
}

/// Publishes an info event when it is dropped.
struct PublishOnDrop(EventStream);

impl Drop for PublishOnDrop {
  fn drop(&mut self) {
    self.0.publish(Info::new(String::from("src"), 0, "dropped"));
  }
}

#[test]
fn a_predicate_dropped_when_its_expect_ends_may_log() {
  let mut kit = ActorTestKit::new("LoggingTestKitDropReentry");
  LoggingTestKit::info("dropped").expect(kit.system(), || {
    let on_drop = PublishOnDrop(kit.system().classic().event_stream());
    LoggingTestKit::custom(move |event| {
      let _held = &on_drop;
      event.message() == Some("inner")
    })
    .expect(kit.system(), || info(&kit, "inner"));
  });
  kit.shutdown_test_kit();
}

#[test]
fn dead_letters_match_the_logging_of_dead_letters() {
  let mut kit = ActorTestKit::new("LoggingTestKitDeadLetters");
  let actor = kit.spawn(Behaviors::receive_message(|_: String| -> Behavior<String> { Behaviors::stopped() }));
  actor.tell(String::from("stop"));
  kit.create_test_probe::<()>().expect_terminated(&actor);
  LoggingTestKit::dead_letters().expect(kit.system(), || actor.tell(String::from("late")));
  kit.shutdown_test_kit();
}

#[test]
fn dead_letter_info_names_the_typed_command() {
  enum Command {
    Ping,
  }

  let mut kit = ActorTestKit::new("TypedDeadLetterCommand");
  let actor = kit.spawn(Behaviors::ignore::<Command>());
  kit.stop(&actor);

  let classic = kit.system().classic().downgrade();
  let stream = kit.system().classic().event_stream();
  let source = actor.path().to_string();
  let (send, receive) = mpsc::channel();
  let subscriber = classic.function_ref("dead-letter-info", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(info) = message.downcast_ref::<Info>().filter(|info| info.log_source() == source) {
      send.send(info.clone()).expect("dead letter log receiver is alive");
    }
  });
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Info>()));

  actor.tell(Command::Ping);
  classic.run_until_idle();
  let info = receive.try_recv().expect("dead letter listener must publish an Info for the stopped actor");
  stream.unsubscribe_all(Some(subscriber));
  kit.shutdown_test_kit();

  let message_class = any::type_name::<Command>();
  assert!(
    info.message().is_some_and(|text| text.starts_with(&format!("Message [{message_class}]"))),
    "{}",
    info.message().expect("the event carries a message")
  );
  assert_eq!(info.marker_name(), Some("pekkoDeadLetter"));
  assert_eq!(info.marker_property("pekkoMessageClass"), Some(&MdcValue::from(message_class)));
}

#[test]
fn dead_letter_info_names_the_typed_command_for_self_ref_behind_interceptor() {
  enum Command {
    Ping,
  }

  let mut kit = ActorTestKit::new("TypedDeadLetterInterceptedSelfRef");
  let probe = kit.create_test_probe();
  let probe_ref = probe.actor_ref().clone();
  let behavior = Behaviors::supervise(Behaviors::setup(move |ctx| {
    probe_ref.tell(ctx.self_ref());
    Behaviors::ignore::<Command>()
  }))
  .on_failure::<io::Error>(SupervisorStrategy::restart());
  let actor = kit.spawn(behavior);
  let self_ref = probe.receive_message();
  kit.stop(&actor);

  let classic = kit.system().classic().downgrade();
  let stream = kit.system().classic().event_stream();
  let source = self_ref.path().to_string();
  let (send, receive) = mpsc::channel();
  let subscriber = classic.function_ref("dead-letter-info", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(info) = message.downcast_ref::<Info>().filter(|info| info.log_source() == source) {
      send.send(info.clone()).expect("dead letter log receiver is alive");
    }
  });
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Info>()));

  self_ref.tell(Command::Ping);
  classic.run_until_idle();
  let info = receive.try_recv().expect("dead letter listener must publish an Info for the stopped actor");
  stream.unsubscribe_all(Some(subscriber));
  kit.shutdown_test_kit();

  let message_class = any::type_name::<Command>();
  assert!(
    info.message().is_some_and(|text| text.starts_with(&format!("Message [{message_class}]"))),
    "{}",
    info.message().expect("the event carries a message")
  );
  assert_eq!(info.marker_name(), Some("pekkoDeadLetter"));
  assert_eq!(info.marker_property("pekkoMessageClass"), Some(&MdcValue::from(message_class)));
}

#[derive(Debug)]
struct MyFailure;

#[test]
fn a_type_matches_its_direct_cause_whatever_subclasses_a_test_declares() {
  // Only the kernel's wrapper names exclude a cause value; declaring the
  // cause's type a subclass of ActorInitializationException does not (#1397).
  let mine = LoggingEvent::new(LogLevel::Error, "x", "boom").with_cause::<MyFailure>();
  assert!(LoggingTestKit::error_cause::<MyFailure>()
    .with_cause_type_subclass::<MyFailure>("ActorInitializationException")
    .matches(&mine));
}

#[test]
fn a_cause_name_matches_a_logged_cause_value_of_a_subclass_type() {
  let mut kit = ActorTestKit::new("LoggingTestKitTypedSubclass");
  let log = LogPublisher::new(&kit.system().classic().event_stream(), "src", LogClass::new(0));
  let no_args: &[&str] = &[];
  LoggingTestKit::error_cause_named("RuntimeException").expect(kit.system(), || {
    log.error(Arc::new(TestError::new("boom")), "err", no_args);
  });
  let mine = LoggingEvent::new(LogLevel::Error, "x", "boom").with_cause::<MyFailure>();
  assert!(!LoggingTestKit::error_cause_named("IllegalStateException").matches(&mine));
  assert!(LoggingTestKit::error_cause_named("RuntimeException")
    .with_cause_type_subclass::<MyFailure>("IllegalStateException")
    .matches(&mine));
  kit.shutdown_test_kit();
}

#[test]
fn a_warning_cause_matches_by_its_type() {
  let mut kit = ActorTestKit::new("LoggingTestKitWarningCause");
  let stream = kit.system().classic().event_stream();
  LoggingTestKit::warn_cause::<TestError>().expect(kit.system(), || {
    stream.publish(Warning::with_cause(TestError::new("boom"), String::from("src"), 0, "careful", Default::default()));
    stream.publish(Warning::with_cause(MyFailure, String::from("src"), 0, "careful", Default::default()));
    stream.publish(Warning::new(String::from("src"), 0, "careful"));
  });
  kit.shutdown_test_kit();
}

#[test]
fn converts_the_thread_name_and_the_time_of_a_kernel_event() {
  let warning = Warning::new(String::from("src"), 0, "careful");
  let event = LoggingEvent::from_log_event(&warning);
  assert_eq!(event.thread_name(), fraktor_actor_kernel::kernel::actor::logging::LogEvent::thread_name(&warning));
  assert_eq!(event.time_stamp(), fraktor_actor_kernel::kernel::actor::logging::LogEvent::timestamp(&warning));
  assert!(event.time_stamp().is_some(), "the std host has a wall clock");
}

#[test]
fn trace_matches_typed_trace_events_and_rejects_other_levels() {
  let mut kit = ActorTestKit::new("LoggingTestKitTrace");
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);

  let actor = kit.spawn_named(
    Behaviors::receive(|ctx, msg: String| {
      ctx.log().debug(&msg);
      ctx.log().info(&msg);
      ctx.log().trace(&msg);
      Behaviors::same()
    }),
    "trace-actor",
  );
  let path = actor.path().to_string();

  LoggingTestKit::trace("hello-trace").with_source(&path).expect(kit.system(), || {
    actor.tell("hello-trace".to_owned());
  });

  // Classic Debug/Info events with the same text must not satisfy `trace`.
  let message = failure_of(|| {
    LoggingTestKit::trace("only-info").expect_with_settings(kit.system(), short(), || {
      info(&kit, "only-info");
    });
  });
  assert!(message.starts_with("Timeout (300ms) waiting for 1 messages on LoggingTestKit"), "{message}");

  let direct = TraceLogEvent::new(String::from("pekko://Sys/user/t"), "direct-trace");
  let converted = LoggingEvent::from_trace_log_event(&direct);
  assert_eq!(converted.level(), LogLevel::Trace);
  assert_eq!(converted.message(), Some("direct-trace"));
  assert_eq!(converted.source(), "pekko://Sys/user/t");
  assert!(LoggingTestKit::trace("direct-trace").matches(&converted));

  let trace_filter = LoggingTestKit::trace("a trace");
  assert!(trace_filter.matches(&LoggingEvent::new(LogLevel::Trace, "src", "this is a trace")));
  assert!(!trace_filter.matches(&LoggingEvent::new(LogLevel::Trace, "src", "other message")));
  assert!(!trace_filter.matches(&LoggingEvent::new(LogLevel::Debug, "src", "this is a trace")));
  assert!(!trace_filter.matches(&LoggingEvent::new(LogLevel::Info, "src", "this is a trace")));
  assert!(!trace_filter.matches(&LoggingEvent::new(LogLevel::Warn, "src", "this is a trace")));
  assert!(!trace_filter.matches(&LoggingEvent::new(LogLevel::Error, "src", "this is a trace")));

  kit.shutdown_test_kit();
}

#[test]
fn actor_system_log_returns_same_logger_for_log_options_equality() {
  let mut kit = ActorTestKit::new("ActorSystemLogIdentity");
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);

  let first = LogOptions::new().with_logger(kit.system().log());
  let second = LogOptions::new().with_logger(kit.system().log());
  assert_eq!(first, second);

  let actor = kit.spawn(Behaviors::log_messages_with_options(
    first,
    Behaviors::log_messages_with_options(second, Behaviors::ignore::<String>()),
  ));
  LoggingTestKit::debug(format!("actor [{}] received message: once", actor.path())).with_occurrences(1).expect(
    kit.system(),
    || {
      actor.tell(String::from("once"));
    },
  );

  kit.shutdown_test_kit();
}

/// The events of this test, each with its message and the name of its throwable as Pekko hands them
/// to SLF4J (Slf4jLogger.scala:94-128). The test of `TracingLogger` has the same ones.
fn slf4j_cases(source: &str) -> Vec<(Message, Option<&'static str>, Option<&'static str>)> {
  let source = || source.to_owned();
  let entries =
    |keys: &[&str], value: &str| -> Mdc { keys.iter().map(|key| ((*key).to_owned(), MdcValue::from(value))).collect() };
  let properties = entries(&["pekkoSource", "sourceThread", "pekkoTimestamp", "tenant", "user"], "marker");
  let marker = LogMarker::with_properties("marker", properties);
  let context = entries(&["sourceThread", "user"], "context");
  vec![
    (Message::new(Info::new(source(), 0, "")), Some(""), None),
    (Message::new(Info::new(source(), 0, "").without_message()), Some("null"), None),
    (Message::new(Error::new(source(), 0, "").without_message()), None, None),
    (Message::new(Error::with_cause_name("NoCause", source(), 0, "failed")), Some("failed"), Some("NoCause")),
    (
      Message::new(Error::with_cause_name("AskTimeoutException", source(), 0, "").without_message()),
      None,
      Some("AskTimeoutException"),
    ),
    (
      Message::new(Info::new(source(), 0, "marked").with_marker(marker.clone()).with_diagnostics(context, None)),
      Some("marked"),
      None,
    ),
    (
      Message::new(Warning::new(source(), 0, "named").with_marker(marker).with_logger_name("named".to_owned())),
      Some("named"),
      None,
    ),
  ]
}

/// The MDC of an event of `slf4j_cases`: the source, then the context of the event. The properties of
/// the marker and the time of the event are entries of `Slf4jLogger` alone
/// (ActorMdc.scala:33-45, Slf4jLogger.scala:135-153).
fn typed_mdc(source: &str, message: Option<&str>) -> BTreeMap<String, String> {
  let context: &[(&str, &str)] =
    if message == Some("marked") { &[("sourceThread", "context"), ("user", "context")] } else { &[] };
  let entries = [&[("pekkoSource", source)], context].concat();
  entries.into_iter().map(|(key, value)| (key.to_owned(), value.to_owned())).collect()
}

#[test]
fn each_event_has_what_slf4j_logger_hands_on_and_the_mdc_of_a_typed_actor() {
  const SOURCE: &str = "LoggingEventSlf4jCases";
  for (index, (message, text, throwable)) in slf4j_cases(SOURCE).into_iter().enumerate() {
    let event = downcast_log_event(&message).expect("a log event");
    let converted = LoggingEvent::from_log_event(event);

    assert_eq!(converted.logger_name(), event.logger_name().unwrap_or(SOURCE), "case {index}");
    assert_eq!(converted.message(), text, "case {index}");
    assert_eq!(converted.cause_name(), throwable, "case {index}");
    assert_eq!(converted.source(), SOURCE, "case {index}");
    assert_eq!(converted.marker(), event.marker_name(), "case {index}");
    assert_eq!(converted.mdc(), &typed_mdc(SOURCE, text), "case {index}");
  }
}

#[test]
fn a_trace_event_has_the_mdc_of_a_typed_actor() {
  let property = |key: &str| (key.to_owned(), MdcValue::from("marker"));
  let marker = LogMarker::with_properties("marker", Mdc::from(["pekkoSource", "tenant", "user"].map(property)));
  let context = Mdc::from(["sourceThread", "user"].map(|key| (key.to_owned(), MdcValue::from("context"))));
  let event = LoggingEvent::from_trace_log_event(
    &TraceLogEvent::new("source".to_owned(), "traced").with_marker(marker).with_diagnostics(context, None),
  );

  assert_eq!(event.marker(), Some("marker"));
  assert_eq!(event.mdc(), &typed_mdc("source", Some("marked")));
}

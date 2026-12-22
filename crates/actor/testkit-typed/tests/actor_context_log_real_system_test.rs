// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Regression tests for issue #2037: in a real typed `ActorSystem`, a
//! behavior's `context.log()` must emit log events to the system's event
//! stream so subscribers and `LoggingTestKit` receive them, preserving level
//! filtering, custom logger names, markers, causes, and MDC metadata.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{
      filter::{LoggingFilter, LoggingFilterSetup},
      ActorLogClass, Debug, Error, Info, LogEvent, LogLevel as KernelLogLevel, Warning,
    },
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause},
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behaviors, Signal},
  logging::{LogLevel as TypedLogLevel, TraceLogEvent},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestException};

#[derive(Clone)]
struct LogAndReply {
  message: String,
  reply_to: ActorRef<String>,
}

#[test]
fn typed_context_log_reaches_event_stream_subscriber() {
  let mut kit = ActorTestKit::new("TypedContextLogEventStream");
  let received: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&received);

  let weak = kit.system().classic().downgrade();
  let subscriber = weak.function_ref("log-subscriber", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(info) = message.downcast_ref::<Info>() {
      captured
        .lock()
        .unwrap()
        .push((info.log_source().to_owned(), info.message().expect("the event carries a message").to_owned()));
    }
  });
  let event_stream = kit.system().classic().event_stream();
  event_stream.subscribe(Some(subscriber.clone()), EventClass::of::<Info>());

  let actor = kit.spawn_named(
    Behaviors::receive(|ctx, cmd: LogAndReply| {
      ctx.log().info(&cmd.message);
      cmd.reply_to.tell("logged".to_owned());
      Behaviors::same()
    }),
    "logger-actor",
  );

  let probe = kit.create_test_probe::<String>();
  actor.tell(LogAndReply { message: "hello from typed actor".to_owned(), reply_to: probe.actor_ref().clone() });
  assert_eq!(probe.expect_message("logged".to_owned()), "logged");

  let events = received.lock().unwrap().clone();
  event_stream.unsubscribe_all(Some(subscriber));
  kit.shutdown_test_kit();

  assert!(
    events.iter().any(|(_, text)| text == "hello from typed actor"),
    "expected Info event with message \"hello from typed actor\" on event stream, got {events:?}"
  );
}

#[test]
fn typed_context_log_is_observed_by_logging_test_kit() {
  let mut kit = ActorTestKit::new("TypedContextLogLoggingTestKit");
  let actor = kit.spawn_named(
    Behaviors::receive(|ctx, text: String| {
      ctx.log().info(&text);
      Behaviors::same()
    }),
    "stopping-actor",
  );

  LoggingTestKit::info("stopping").expect(kit.system(), || {
    actor.tell("stopping".to_owned());
  });

  kit.shutdown_test_kit();
}

#[test]
fn typed_context_log_supports_all_levels_markers_causes_and_mdc() {
  let mut kit = ActorTestKit::new("TypedContextLogAllFeatures");
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);

  let actor = kit.spawn_named(
    Behaviors::receive(|ctx, kind: String| {
      match kind.as_str() {
        | "error-cause" => {
          ctx.log().error_with_cause("err-msg", FailureCause::from(ActorError::from(TestException::new("e"))));
        },
        | "warn-cause" => {
          ctx.log().warn_with_cause("warn-msg", FailureCause::from(ActorError::from(TestException::new("w"))));
        },
        | "warn-marker" => ctx.log().log_with_marker(TypedLogLevel::Warn, "M_WARN", "warn-marked"),
        | "debug-marker" => ctx.log().log_with_marker(TypedLogLevel::Debug, "M_DBG", "dbg-marked"),
        | "trace-marker" => ctx.log().log_with_marker(TypedLogLevel::Trace, "M_TRC", "trc-marked"),
        | "trace-cause" => {
          ctx.log().log(
            TypedLogLevel::Trace,
            "trc-cause-msg",
            Some(FailureCause::from(ActorError::from(TestException::new("t")))),
            None,
          );
        },
        | _ => ctx.log().info(&kind),
      }
      Behaviors::same()
    }),
    "featured-actor",
  );

  let actor_path = actor.path().to_string();
  let mut expected_mdc = BTreeMap::new();
  expected_mdc.insert("pekkoSource".to_owned(), actor_path);
  expected_mdc.insert("sourceActorSystem".to_owned(), "TypedContextLogAllFeatures".to_owned());
  expected_mdc.insert("pekkoAddress".to_owned(), "fraktor://TypedContextLogAllFeatures".to_owned());

  LoggingTestKit::info("mdc-check").with_mdc(expected_mdc).expect(kit.system(), || {
    actor.tell("mdc-check".to_owned());
  });

  LoggingTestKit::error("err-msg").with_cause::<TestException>().expect(kit.system(), || {
    actor.tell("error-cause".to_owned());
  });

  LoggingTestKit::warn("warn-msg").with_cause::<TestException>().expect(kit.system(), || {
    actor.tell("warn-cause".to_owned());
  });

  LoggingTestKit::warn("warn-marked").with_custom(|event| event.marker() == Some("M_WARN")).expect(
    kit.system(),
    || {
      actor.tell("warn-marker".to_owned());
    },
  );

  LoggingTestKit::debug("dbg-marked").with_custom(|event| event.marker() == Some("M_DBG")).expect(kit.system(), || {
    actor.tell("debug-marker".to_owned());
  });

  LoggingTestKit::trace("trc-marked").with_custom(|event| event.marker() == Some("M_TRC")).expect(kit.system(), || {
    actor.tell("trace-marker".to_owned());
  });

  LoggingTestKit::trace("trc-cause-msg").with_cause::<TestException>().expect(kit.system(), || {
    actor.tell("trace-cause".to_owned());
  });

  kit.shutdown_test_kit();
}

#[test]
fn typed_context_set_logger_name_persists_across_messages_and_post_stop() {
  let mut kit = ActorTestKit::new("TypedContextSetLoggerName");
  let actor = kit.spawn_named(
    Behaviors::setup(|ctx| {
      ctx.set_logger_name("custom.typed.logger");
      Behaviors::receive_with_signal(
        |ctx, cmd: String| {
          if cmd == "stop" {
            Behaviors::stopped()
          } else {
            ctx.log().info(&cmd);
            Behaviors::same()
          }
        },
        |ctx, signal| {
          if matches!(signal, Signal::PostStop) {
            ctx.log().info("post-stop-custom");
          }
          Behaviors::same()
        },
      )
    }),
    "named-logger-actor",
  );
  let actor_path = actor.path().to_string();

  LoggingTestKit::info("during-message").with_logger_name("custom.typed.logger").with_source(&actor_path).expect(
    kit.system(),
    || {
      actor.tell("during-message".to_owned());
    },
  );

  LoggingTestKit::info("post-stop-custom").with_logger_name("custom.typed.logger").with_source(&actor_path).expect(
    kit.system(),
    || {
      actor.tell("stop".to_owned());
    },
  );

  kit.shutdown_test_kit();
}

#[test]
fn typed_context_log_respects_event_stream_log_level_and_is_enabled() {
  let mut kit = ActorTestKit::new("TypedContextLogFilter");
  let received: Arc<Mutex<Vec<(TypedLogLevel, String)>>> = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&received);
  let weak = kit.system().classic().downgrade();
  let subscriber = weak.function_ref("filter-sub", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(e) = message.downcast_ref::<Error>() {
      captured
        .lock()
        .unwrap()
        .push((TypedLogLevel::Error, e.message().expect("the event carries a message").to_owned()));
    } else if let Some(e) = message.downcast_ref::<Warning>() {
      captured
        .lock()
        .unwrap()
        .push((TypedLogLevel::Warn, e.message().expect("the event carries a message").to_owned()));
    } else if let Some(e) = message.downcast_ref::<Info>() {
      captured
        .lock()
        .unwrap()
        .push((TypedLogLevel::Info, e.message().expect("the event carries a message").to_owned()));
    } else if let Some(e) = message.downcast_ref::<Debug>() {
      captured
        .lock()
        .unwrap()
        .push((TypedLogLevel::Debug, e.message().expect("the event carries a message").to_owned()));
    } else if let Some(e) = message.downcast_ref::<TraceLogEvent>() {
      captured.lock().unwrap().push((TypedLogLevel::Trace, e.message().to_owned()));
    }
  });
  let event_stream = kit.system().classic().event_stream();
  for class in [
    EventClass::of::<Error>(),
    EventClass::of::<Warning>(),
    EventClass::of::<Info>(),
    EventClass::of::<Debug>(),
    EventClass::of::<TraceLogEvent>(),
  ] {
    event_stream.subscribe(Some(subscriber.clone()), class);
  }

  let actor = kit.spawn_named(
    Behaviors::receive(|ctx, reply_to: ActorRef<(bool, bool, bool)>| {
      let flags = (
        ctx.log().is_enabled(TypedLogLevel::Info),
        ctx.log().is_enabled(TypedLogLevel::Debug),
        ctx.log().is_enabled(TypedLogLevel::Trace),
      );
      ctx.log().info("info-event");
      ctx.log().debug("debug-event");
      ctx.log().trace("trace-event");
      reply_to.tell(flags);
      Behaviors::same()
    }),
    "filter-actor",
  );

  let probe = kit.create_test_probe::<(bool, bool, bool)>();
  actor.tell(probe.actor_ref().clone());
  assert_eq!(probe.expect_message((true, false, false)), (true, false, false));

  event_stream.set_log_level(KernelLogLevel::Warning);
  actor.tell(probe.actor_ref().clone());
  assert_eq!(probe.expect_message((false, false, false)), (false, false, false));

  event_stream.set_log_level(KernelLogLevel::Debug);
  actor.tell(probe.actor_ref().clone());
  assert_eq!(probe.expect_message((true, true, true)), (true, true, true));

  let events = received.lock().unwrap().clone();
  event_stream.unsubscribe_all(Some(subscriber));
  kit.shutdown_test_kit();

  assert_eq!(
    events.iter().filter(|(_, msg)| msg == "info-event").count(),
    2,
    "info should be published under Info and Debug, suppressed under Warning: {events:?}"
  );
  assert_eq!(
    events.iter().filter(|(_, msg)| msg == "debug-event").count(),
    1,
    "debug should be published only under Debug: {events:?}"
  );
  assert_eq!(
    events.iter().filter(|(lvl, msg)| *lvl == TypedLogLevel::Trace && msg == "trace-event").count(),
    1,
    "trace should be published only under Debug via TraceLogEvent: {events:?}"
  );
}

#[test]
fn typed_child_actor_context_log_reaches_logging_test_kit() {
  let mut kit = ActorTestKit::new("TypedChildContextLog");
  let probe = kit.create_test_probe::<String>();
  let reply_to = probe.actor_ref().clone();

  let parent = kit.spawn_named(
    Behaviors::setup(move |ctx| {
      let child = ctx.spawn(
        Behaviors::receive(|child_ctx, msg: String| {
          child_ctx.log().info(&msg);
          Behaviors::same()
        }),
        "child-logger",
      );
      reply_to.tell(child.path().to_string());
      Behaviors::receive(move |_ctx, msg: String| {
        child.tell(msg);
        Behaviors::same()
      })
    }),
    "parent-logger",
  );

  let child_path = probe.receive_message();
  LoggingTestKit::info("from-child").with_source(&child_path).expect(kit.system(), || {
    parent.tell("from-child".to_owned());
  });

  kit.shutdown_test_kit();
}

type MdcTriple = (Option<String>, Option<String>, Option<String>);
type CauseEntry = (KernelLogLevel, Option<String>);

#[test]
fn typed_context_log_populates_mdc_pekko_source_and_string_cause_messages() {
  let mut kit = ActorTestKit::new("TypedContextLogMdcAndCauseText");
  let captured_mdc: Arc<Mutex<Vec<MdcTriple>>> = Arc::new(Mutex::new(Vec::new()));
  let captured_causes: Arc<Mutex<Vec<CauseEntry>>> = Arc::new(Mutex::new(Vec::new()));
  let mdc_out = Arc::clone(&captured_mdc);
  let cause_out = Arc::clone(&captured_causes);

  let weak = kit.system().classic().downgrade();
  let subscriber = weak.function_ref("mdc-cause-sub", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(info) = message.downcast_ref::<Info>() {
      let mdc = info.mdc();
      mdc_out.lock().unwrap().push((
        mdc.get("pekkoSource").and_then(|v| v.downcast_ref::<String>().cloned()),
        mdc.get("sourceActorSystem").and_then(|v| v.downcast_ref::<String>().cloned()),
        mdc.get("pekkoAddress").and_then(|v| v.downcast_ref::<String>().cloned()),
      ));
    } else if let Some(err) = message.downcast_ref::<Error>() {
      cause_out.lock().unwrap().push((err.level(), err.cause_message().map(str::to_owned)));
    } else if let Some(warn) = message.downcast_ref::<Warning>() {
      cause_out.lock().unwrap().push((warn.level(), warn.cause_message().map(str::to_owned)));
    }
  });
  let event_stream = kit.system().classic().event_stream();
  for class in [EventClass::of::<Info>(), EventClass::of::<Error>(), EventClass::of::<Warning>()] {
    event_stream.subscribe(Some(subscriber.clone()), class);
  }

  let actor = kit.spawn_named(
    Behaviors::receive(|ctx, reply_to: ActorRef<String>| {
      ctx.log().info("mdc-direct");
      ctx.log().error_with_cause("err-str", FailureCause::from(ActorError::custom("err-failure-text")));
      ctx.log().warn_with_cause("warn-str", FailureCause::from(ActorError::custom("warn-failure-text")));
      reply_to.tell("done".to_owned());
      Behaviors::same()
    }),
    "mdc-actor",
  );
  let actor_path = actor.path().to_string();
  let probe = kit.create_test_probe::<String>();
  actor.tell(probe.actor_ref().clone());
  assert_eq!(probe.expect_message("done".to_owned()), "done");

  let mdcs = captured_mdc.lock().unwrap().clone();
  let causes = captured_causes.lock().unwrap().clone();
  event_stream.unsubscribe_all(Some(subscriber));
  kit.shutdown_test_kit();

  assert!(
    mdcs.iter().any(|(src, sys, addr)| {
      src.as_deref() == Some(actor_path.as_str())
        && sys.as_deref() == Some("TypedContextLogMdcAndCauseText")
        && addr.as_deref() == Some("fraktor://TypedContextLogMdcAndCauseText")
    }),
    "expected pekkoSource/sourceActorSystem/pekkoAddress in event.mdc(), got {mdcs:?}"
  );
  assert!(
    causes.contains(&(KernelLogLevel::Error, Some("err-failure-text".to_owned()))),
    "expected Error cause_message, got {causes:?}"
  );
  assert!(
    causes.contains(&(KernelLogLevel::Warning, Some("warn-failure-text".to_owned()))),
    "expected Warning cause_message, got {causes:?}"
  );
}

struct RequireActorLogClassFilter;

impl LoggingFilter for RequireActorLogClassFilter {
  fn is_error_enabled(&self, log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    log_class.is_some()
  }

  fn is_warning_enabled(&self, log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    log_class.is_some()
  }

  fn is_info_enabled(&self, log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    log_class.is_some()
  }

  fn is_debug_enabled(&self, log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    log_class.is_some()
  }
}

#[test]
fn typed_context_log_passes_actor_log_class_to_logging_filter() {
  let setup =
    ActorSystemSetup::empty().with_setup(LoggingFilterSetup::new(|_stream| Arc::new(RequireActorLogClassFilter)));
  let system = ActorSystem::with_setup(
    Behaviors::receive(|ctx, text: String| {
      ctx.log().info(&text);
      Behaviors::same()
    }),
    "TypedContextActorLogClassFilter",
    Arc::new(ChannelBoundary::new()),
    setup,
  );

  LoggingTestKit::info("class-checked").expect(&system, || {
    system.tell("class-checked".to_owned());
  });

  let _terminated = system.terminate();
}

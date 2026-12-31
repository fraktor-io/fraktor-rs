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

//! Ported from Pekko's `ActorLoggingSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorLoggingSpec.scala`).

use std::{
  any::{type_name, TypeId},
  collections::{BTreeMap, BTreeSet},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::address::AddressDisplay;
use fraktor_actor_kernel::kernel::actor::logging::LogClass;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel as KernelLogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LogPublisher;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_typed_kernel::{
  adapter::PropsAdapter,
  behavior::{Behavior, Behaviors},
  logging::{ActorLogger, LogLevel, LoggerOps},
  props::{ActorTags, Props},
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  logging_test_kit::{LoggingEvent, LoggingTestKit},
  TestError,
};

const PEKKO_ADDRESS_KEY: &str = "pekkoAddress";
const PEKKO_SOURCE_KEY: &str = "pekkoSource";
const PEKKO_TAGS_KEY: &str = "pekkoTags";
const SOURCE_ACTOR_SYSTEM_KEY: &str = "sourceActorSystem";
const SOURCE_THREAD_KEY: &str = "sourceThread";

struct AnotherLoggerClass;

struct ProtocolMessage {
  transaction_id: u64,
}

mod where_the_behavior_is_defined {
  use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

  pub fn behavior() -> Behavior<String> {
    Behaviors::setup(|ctx| {
      ctx.set_logger_name(module_path!());
      ctx.log().info("Starting up");
      Behaviors::stopped()
    })
  }
}

struct BehaviorWhereTheLoggerIsUsed;

impl BehaviorWhereTheLoggerIsUsed {
  fn behavior() -> Behavior<String> {
    Behaviors::setup(|ctx| {
      ctx.set_logger_name(type_name::<Self>());
      ctx.log().info("Starting up");
      Behaviors::receive(|_ctx, _msg| Behaviors::same())
    })
  }
}

fn debug_kit() -> ActorTestKit {
  let kit = ActorTestKit::new("ActorLoggingSpec");
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);
  kit
}

fn mdc(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
  entries.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect()
}

fn test_cause() -> FailureCause {
  FailureCause::from(ActorError::from(TestError::new("böö")))
}

/// Mirrors `event.throwable == Option(cause)` (ActorLoggingSpec.scala:196).
/// `TestException` is a case class (TestException.scala:21), so Pekko compares
/// its class and its message.
fn has_test_cause(event: &LoggingEvent) -> bool {
  event.cause_name() == Some(type_name::<TestError>())
    && event.cause_type_id() == Some(TypeId::of::<TestError>())
    && event.cause_message() == Some("böö")
}

/// Mirrors `event.mdc.get(ActorMdc.SourceThreadKey).contains(event.threadName)`
/// (ActorLoggingSpec.scala:396). The thread name of a Pekko event is always
/// present, so an event without one does not match.
fn has_source_thread(event: &LoggingEvent) -> bool {
  event
    .thread_name()
    .is_some_and(|name| !name.is_empty() && event.mdc().get(SOURCE_THREAD_KEY).map(String::as_str) == Some(name))
}

#[test]
fn logging_in_an_actor_must_be_conveniently_available_from_the_context() {
  let mut kit = debug_kit();
  let behavior: Behavior<String> = Behaviors::setup(|ctx| {
    ctx.log().info("Started");
    Behaviors::receive(|ctx, message| {
      ctx.log().info_n("got message {}", &[&message]);
      Behaviors::same()
    })
  });

  let actor = LoggingTestKit::info("Started").expect(kit.system(), || kit.spawn_named(behavior, "the-actor"));

  LoggingTestKit::info("got message Hello").expect(kit.system(), || {
    actor.tell(String::from("Hello"));
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_in_an_actor_must_log_with_custom_logger_class() {
  let mut kit = debug_kit();
  let logger_name = type_name::<AnotherLoggerClass>();
  let behavior: Behavior<String> = Behaviors::setup(move |ctx| {
    ctx.set_logger_name(logger_name);
    ctx.log().info("Started");
    Behaviors::receive(|ctx, message| {
      ctx.log().info_n("got message {}", &[&message]);
      Behaviors::same()
    })
  });

  let actor = LoggingTestKit::info("Started")
    .with_logger_name(logger_name)
    .expect(kit.system(), || kit.spawn_named(behavior, "the-other-actor"));

  let count = Arc::new(AtomicUsize::new(0));
  let seen = Arc::clone(&count);
  let other_publisher = LogPublisher::new(&kit.system().classic().event_stream(), "ActorLoggingSpec", LogClass::new(0));

  let no_args: &[&str] = &[];
  LoggingTestKit::custom(move |event| {
    seen.fetch_add(1, Ordering::Relaxed);
    event.message() == Some("got message Hello") && event.logger_name() == logger_name
  })
  .with_logger_name(logger_name)
  .with_occurrences(2)
  .expect(kit.system(), || {
    actor.tell(String::from("Hello"));
    other_publisher.log(KernelLogLevel::Debug, "Hello from other logger", no_args);
    actor.tell(String::from("Hello"));
  });
  assert_eq!(count.load(Ordering::Relaxed), 2);

  kit.shutdown_test_kit();
}

#[test]
fn logging_in_an_actor_must_pass_markers_to_the_log() {
  let mut kit = debug_kit();

  LoggingTestKit::custom(|event| event.marker() == Some("marker")).with_occurrences(5).expect(kit.system(), || {
    kit.spawn(Behaviors::setup::<(), _>(|ctx| {
      ctx.log().log(LogLevel::Debug, "whatever", None, Some("marker"));
      ctx.log().log(LogLevel::Info, "whatever", None, Some("marker"));
      ctx.log().log(LogLevel::Warn, "whatever", None, Some("marker"));
      ctx.log().log(LogLevel::Error, "whatever", None, Some("marker"));
      ctx.log().log(LogLevel::Error, "whatever", Some(test_cause()), Some("marker"));
      Behaviors::stopped()
    }));
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_in_an_actor_must_pass_cause_with_warn() {
  let mut kit = debug_kit();

  LoggingTestKit::custom(has_test_cause).with_occurrences(2).expect(kit.system(), || {
    kit.spawn(Behaviors::setup::<(), _>(|ctx| {
      ctx.log().warn_with_cause("whatever", test_cause());
      ctx.log().log(LogLevel::Warn, "whatever", Some(test_cause()), Some("marker"));
      Behaviors::stopped()
    }));
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_in_an_actor_must_provide_a_whole_bunch_of_logging_overloads() {
  let mut kit = debug_kit();

  LoggingTestKit::custom(|_| true).with_occurrences(36).expect(kit.system(), || {
    kit.spawn(Behaviors::setup::<String, _>(|ctx| {
      let log = ctx.log();
      log.debug("message");
      log.debug_n("{}", &[&"arg1"]);
      log.debug2("{} {}", "arg1", "arg2");
      log.debug_n("{} {} {}", &[&"arg1", &"arg2", &"arg3"]);
      log.log_with_marker(LogLevel::Debug, "marker", "message");
      log.log_with_marker(LogLevel::Debug, "marker", "arg1");
      log.log_with_marker(LogLevel::Debug, "marker", "arg1 arg2");
      log.log_with_marker(LogLevel::Debug, "marker", "arg1 arg2 arg3");

      log.info("message");
      log.info_n("{}", &[&"arg1"]);
      log.info2("{} {}", "arg1", "arg2");
      log.info_n("{} {} {}", &[&"arg1", &"arg2", &"arg3"]);
      log.log_with_marker(LogLevel::Info, "marker", "message");
      log.log_with_marker(LogLevel::Info, "marker", "arg1");
      log.log_with_marker(LogLevel::Info, "marker", "arg1 arg2");
      log.log_with_marker(LogLevel::Info, "marker", "arg1 arg2 arg3");

      log.warn("message");
      log.warn_n("{}", &[&"arg1"]);
      log.warn2("{} {}", "arg1", "arg2");
      log.warn_n("{} {} {}", &[&"arg1", &"arg2", &"arg3"]);
      log.log_with_marker(LogLevel::Warn, "marker", "message");
      log.log_with_marker(LogLevel::Warn, "marker", "arg1");
      log.log_with_marker(LogLevel::Warn, "marker", "arg1 arg2");
      log.log_with_marker(LogLevel::Warn, "marker", "arg1 arg2 arg3");
      log.warn_with_cause("message", test_cause());

      log.error("message");
      log.error_n("{}", &[&"arg1"]);
      log.error2("{} {}", "arg1", "arg2");
      log.error_n("{} {} {}", &[&"arg1", &"arg2", &"arg3"]);
      log.error_n("{} {} {}", &[&"arg1", &"arg2", &3]);
      log.log_with_marker(LogLevel::Error, "marker", "message");
      log.log_with_marker(LogLevel::Error, "marker", "arg1");
      log.log_with_marker(LogLevel::Error, "marker", "arg1 arg2");
      log.log_with_marker(LogLevel::Error, "marker", "arg1 arg2 arg3");
      log.log_with_marker(LogLevel::Error, "marker", "arg1 arg2 3");
      log.error_with_cause("message", test_cause());

      Behaviors::stopped()
    }));
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_in_an_actor_must_use_classic_event_stream_logger_automatically() {
  let mut kit = debug_kit();

  LoggingTestKit::info("via Slf4jLogger").expect(kit.system(), || {
    let logger = kit.system().log();
    let log: &dyn ActorLogger = &*logger;
    log.info("via Slf4jLogger");
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_in_an_actor_must_pass_tags_from_props_to_mdc() {
  let mut kit = debug_kit();
  let behavior: Behavior<String> = Behaviors::setup(|ctx| {
    ctx.log().info("Starting up");
    Behaviors::receive(|ctx, msg| {
      ctx.log().info_n("Got message {}", &[&msg]);
      Behaviors::same()
    })
  });
  let tags = ActorTags::new(BTreeSet::from([String::from("tag1"), String::from("tag2")]));
  let expected_mdc = mdc(&[(PEKKO_TAGS_KEY, "tag1,tag2")]);

  let actor = LoggingTestKit::info("Starting up")
    .with_mdc(expected_mdc.clone())
    .expect(kit.system(), || kit.spawn_with_props(behavior, Props::from(tags)));

  LoggingTestKit::info("Got message").with_mdc(expected_mdc).expect(kit.system(), || {
    actor.tell(String::from("ping"));
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_with_mdc_for_a_typed_actor_must_provide_the_mdc_values_in_the_log() {
  let mut kit = debug_kit();
  let behavior = Behaviors::with_mdc(
    mdc(&[("static", "1")]),
    |message: &ProtocolMessage| {
      if message.transaction_id == 1 {
        mdc(&[("txId", &message.transaction_id.to_string()), ("first", "true")])
      } else {
        mdc(&[("txId", &message.transaction_id.to_string())])
      }
    },
    Behaviors::setup(|ctx| {
      ctx.log().info("Starting");
      Behaviors::receive(|ctx, _msg: ProtocolMessage| {
        ctx.log().info("Got message!");
        Behaviors::same()
      })
    }),
  );

  let actor = LoggingTestKit::info("Starting")
    .with_custom(|event| {
      event.mdc().keys().all(|entry| {
        entry.starts_with("pekko")
          || entry == SOURCE_ACTOR_SYSTEM_KEY
          || entry == SOURCE_THREAD_KEY
          || entry == "static"
      }) && event.mdc().get("static").map(String::as_str) == Some("1")
    })
    .expect(kit.system(), || kit.spawn(behavior));

  LoggingTestKit::info("Got message!").with_mdc(mdc(&[("static", "1"), ("txId", "1"), ("first", "true")])).expect(
    kit.system(),
    || {
      actor.tell(ProtocolMessage { transaction_id: 1 });
    },
  );

  LoggingTestKit::info("Got message!")
    .with_mdc(mdc(&[("static", "1"), ("txId", "2")]))
    .with_custom(|event| !event.mdc().contains_key("first"))
    .expect(kit.system(), || {
      actor.tell(ProtocolMessage { transaction_id: 2 });
    });

  kit.shutdown_test_kit();
}

#[test]
fn logging_with_mdc_for_a_typed_actor_must_include_the_source_thread_attribute_in_the_mdc() {
  let mut kit = debug_kit();
  let behavior: Behavior<String> = Behaviors::setup(|ctx| {
    ctx.log().info("with-source-thread");
    Behaviors::empty()
  });

  let expected = LoggingTestKit::info("with-source-thread").with_custom(has_source_thread);
  let without_thread = LoggingEvent::new(LogLevel::Info, "logger", "with-source-thread");
  assert!(!expected.matches(&without_thread), "an event that names no thread must not match");

  expected.expect(kit.system(), || {
    kit.spawn(behavior);
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_with_mdc_for_a_typed_actor_must_use_the_outermost_initial_mdc() {
  let mut kit = debug_kit();
  let behavior = Behaviors::with_mdc(
    mdc(&[("outermost", "true")]),
    |_: &String| BTreeMap::new(),
    Behaviors::with_mdc(
      mdc(&[("innermost", "true")]),
      |_: &String| BTreeMap::new(),
      Behaviors::receive(|ctx, message: String| {
        ctx.log().info(&message);
        Behaviors::same()
      }),
    ),
  );

  let actor = kit.spawn(behavior);
  LoggingTestKit::info("message")
    .with_mdc(mdc(&[("outermost", "true")]))
    .with_custom(|event| !event.mdc().contains_key("innermost"))
    .expect(kit.system(), || {
      actor.tell(String::from("message"));
    });

  kit.shutdown_test_kit();
}

#[test]
fn logging_with_mdc_for_a_typed_actor_must_keep_being_applied_when_behavior_changes_to_other_behavior() {
  fn make_behavior() -> Behavior<String> {
    Behaviors::receive(|ctx, message: String| {
      if message == "new-behavior" {
        make_behavior()
      } else {
        ctx.log().info(&message);
        Behaviors::same()
      }
    })
  }

  let mut kit = debug_kit();
  let actor = kit.spawn(Behaviors::with_mdc(mdc(&[("hasMdc", "true")]), |_: &String| BTreeMap::new(), make_behavior()));

  LoggingTestKit::info("message").with_mdc(mdc(&[("hasMdc", "true")])).expect(kit.system(), || {
    actor.tell(String::from("message"));
  });

  actor.tell(String::from("new-behavior"));

  LoggingTestKit::info("message").with_mdc(mdc(&[("hasMdc", "true")])).expect(kit.system(), || {
    actor.tell(String::from("message"));
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_with_mdc_for_a_typed_actor_must_replace_when_behavior_changes_to_other_behavior_wrapped_in_with_mdc() {
  fn make_behavior(version: Arc<AtomicUsize>) -> Behavior<String> {
    let next = version.fetch_add(1, Ordering::Relaxed) + 1;
    Behaviors::with_mdc(
      mdc(&[("mdc-version", &next.to_string())]),
      |_: &String| BTreeMap::new(),
      Behaviors::receive(move |ctx, message: String| {
        if message == "new-mdc" {
          make_behavior(Arc::clone(&version))
        } else {
          ctx.log().info(&message);
          Behaviors::same()
        }
      }),
    )
  }

  let mut kit = debug_kit();
  let actor = kit.spawn(make_behavior(Arc::new(AtomicUsize::new(0))));

  LoggingTestKit::info("message").with_mdc(mdc(&[("mdc-version", "1")])).expect(kit.system(), || {
    actor.tell(String::from("message"));
  });

  actor.tell(String::from("new-mdc"));

  LoggingTestKit::info("message").with_mdc(mdc(&[("mdc-version", "2")])).expect(kit.system(), || {
    actor.tell(String::from("message"));
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_with_mdc_for_a_typed_actor_must_provide_a_with_mdc_decorator() {
  let mut kit = debug_kit();
  let behavior = Behaviors::with_mdc(
    mdc(&[("mdc", "outer")]),
    |_: &ProtocolMessage| BTreeMap::new(),
    Behaviors::setup(|_ctx| {
      Behaviors::receive(|ctx, _msg: ProtocolMessage| {
        ctx.log().info("first");
        ctx.log().set_mdc(&mdc(&[("mdc", "inner-outer")]));
        ctx.log().info("second");
        Behaviors::same()
      })
    }),
  );

  let actor = kit.spawn(behavior);
  LoggingTestKit::info("first").with_mdc(mdc(&[("mdc", "outer")])).expect(kit.system(), || {
    LoggingTestKit::info("second").with_mdc(mdc(&[("mdc", "inner-outer")])).expect(kit.system(), || {
      actor.tell(ProtocolMessage { transaction_id: 1 });
    });
  });

  kit.shutdown_test_kit();
}

#[test]
fn logging_with_mdc_for_a_typed_actor_must_always_include_some_mdc_values_in_the_log() {
  let mut kit = debug_kit();
  let actor_path: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
  let recorded_path = Arc::clone(&actor_path);
  let behavior: Behavior<ProtocolMessage> = Behaviors::setup(move |ctx| {
    if let Ok(mut guard) = recorded_path.lock() {
      *guard = Some(ctx.self_ref().path().to_string());
    }
    ctx.log().info("Starting");
    Behaviors::receive(|ctx, _msg| {
      ctx.log().info("Got message!");
      Behaviors::same()
    })
  });

  let expected_address = AddressDisplay::new(kit.system().path().root().address()).to_string();
  let expected_system = kit.system().name().to_owned();
  let check_path = Arc::clone(&actor_path);
  let check_mdc = move |event: &LoggingEvent| {
    let path = check_path.lock().ok().and_then(|guard| guard.clone());
    event.mdc().get(PEKKO_ADDRESS_KEY).map(String::as_str) == Some(expected_address.as_str())
      && event.mdc().get(PEKKO_SOURCE_KEY).map(String::as_str) == path.as_deref()
      && event.mdc().get(SOURCE_ACTOR_SYSTEM_KEY).map(String::as_str) == Some(expected_system.as_str())
  };

  let actor =
    LoggingTestKit::info("Starting").with_custom(check_mdc.clone()).expect(kit.system(), || kit.spawn(behavior));

  LoggingTestKit::info("Got message!").with_custom(check_mdc).with_occurrences(10).expect(kit.system(), || {
    for n in 1..=10 {
      actor.tell(ProtocolMessage { transaction_id: n });
    }
  });

  kit.shutdown_test_kit();
}

#[test]
fn alternative_default_logger_name_identifies_behavior_actor_type() {
  let mut kit = debug_kit();

  LoggingTestKit::custom(|event| event.message() == Some("Started") && event.logger_name().contains("ActorAdapter"))
    .expect(kit.system(), || {
      kit.spawn_named(
        Behaviors::setup::<String, _>(|ctx| {
          ctx.log().info("Started");
          Behaviors::stopped()
        }),
        "the-actor-with-default-logger",
      );
    });

  kit.shutdown_test_kit();
}

#[test]
fn alternative_explicit_module_logger_name_identifies_definition_module() {
  let mut kit = debug_kit();
  let expected = format!("{}::where_the_behavior_is_defined", module_path!());

  LoggingTestKit::custom(move |event| event.logger_name() == expected).expect(kit.system(), || {
    kit.spawn_named(where_the_behavior_is_defined::behavior(), "the-actor-with-module");
  });

  kit.shutdown_test_kit();
}

#[test]
fn alternative_explicit_struct_logger_name_identifies_behavior_struct() {
  let mut kit = debug_kit();
  let expected = type_name::<BehaviorWhereTheLoggerIsUsed>();

  LoggingTestKit::custom(move |event| event.logger_name() == expected).expect(kit.system(), || {
    kit.spawn_named(BehaviorWhereTheLoggerIsUsed::behavior(), "the-actor-with-struct");
  });

  kit.shutdown_test_kit();
}

#[test]
fn alternative_typed_system_uses_default_logging_settings_and_filter() {
  let mut kit = ActorTestKit::new("TypedDefaultLoggingSettings");
  let filter = kit.system().classic().event_stream().logging_filter();

  assert!(filter.is_info_enabled(None, "ActorLoggingSpec"));
  assert!(!filter.is_debug_enabled(None, "ActorLoggingSpec"));

  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);
  assert!(kit.system().classic().event_stream().logging_filter().is_debug_enabled(None, "ActorLoggingSpec"));

  kit.shutdown_test_kit();
}

#[test]
fn alternative_classic_system_uses_default_logging_settings_and_filter() {
  let mut kit = ActorTestKit::new("ClassicDefaultLoggingSettings");
  let classic_filter = kit.system().classic().event_stream().logging_filter();

  assert!(classic_filter.is_error_enabled(None, "ClassicActorSystem"));
  assert!(classic_filter.is_warning_enabled(None, "ClassicActorSystem"));
  assert!(classic_filter.is_info_enabled(None, "ClassicActorSystem"));
  assert!(!classic_filter.is_debug_enabled(None, "ClassicActorSystem"));

  kit.shutdown_test_kit();
}

#[test]
fn alternative_custom_logging_settings_override_default_log_level() {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(KernelLogLevel::Warning));
  let mut kit = ActorTestKit::with_setup("CustomLoggingSettings", setup);
  let filter = kit.system().classic().event_stream().logging_filter();

  assert!(filter.is_warning_enabled(None, "ActorLoggingSpec"));
  assert!(!filter.is_info_enabled(None, "ActorLoggingSpec"));
  assert!(!filter.is_debug_enabled(None, "ActorLoggingSpec"));

  kit.shutdown_test_kit();
}

#[test]
fn logging_in_an_actor_uses_final_classic_props_tags_override() {
  let mut kit = debug_kit();
  let behavior: Behavior<String> = Behaviors::setup(|ctx| {
    ctx.log().info("Starting up with overridden tags");
    Behaviors::stopped()
  });
  let initial = Props::from(ActorTags::create("initial"));
  let classic_props = PropsAdapter::props(behavior, &initial)
    .with_tags(BTreeSet::from([String::from("override-a"), String::from("override-b")]));
  let user_guardian = kit.system().classic().resolve_actor_ref(&kit.system().path().root().with_child("user"));

  LoggingTestKit::info("Starting up with overridden tags")
    .with_mdc(mdc(&[(PEKKO_TAGS_KEY, "override-a,override-b")]))
    .expect(kit.system(), || {
      kit.system().classic().downgrade().spawn_child(
        &user_guardian,
        classic_props,
        Some("classic-tagged"),
        SupervisorStrategy::default_strategy(),
      );
    });

  kit.shutdown_test_kit();
}

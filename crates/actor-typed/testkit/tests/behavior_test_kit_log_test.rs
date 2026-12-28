// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Contract tests for `ActorContext::log`, `set_logger_name`, and
//! `BehaviorTestKit`'s `CapturedLogEvent` collection (#1336).

use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_typed_kernel::{
  behavior::{Behaviors, Signal},
  context::ActorContext,
  logging::LogLevel,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, CapturedLogEvent},
  logging_test_kit::LoggingTestKit,
};

use std::sync::Arc;
use std::sync::Mutex;
#[test]
fn captures_all_log_levels_cause_and_marker_in_order() {
  let cause = FailureCause::from(ActorError::custom("boom"));
  let cause_for_actor = cause.clone();
  let behavior = Behaviors::receive(move |context, (): ()| {
    context.set_logger_name("custom.logger");
    assert!(context.log().is_enabled(LogLevel::Trace));
    context.log().error("e");
    context.log().error_with_cause("ec", cause_for_actor.clone());
    context.log().warn("w");
    context.log().warn_with_cause("wc", cause_for_actor.clone());
    context.log().info("i");
    context.log().debug("d");
    context.log().trace("t");
    context.log().log_with_marker(LogLevel::Info, "AUDIT", "m");
    Behaviors::same()
  });

  let mut testkit = BehaviorTestKit::new(behavior);
  testkit.run(());

  let expected = vec![
    CapturedLogEvent::new(LogLevel::Error, "e"),
    CapturedLogEvent::with_details(LogLevel::Error, "ec", Some(cause.clone()), None),
    CapturedLogEvent::new(LogLevel::Warn, "w"),
    CapturedLogEvent::with_details(LogLevel::Warn, "wc", Some(cause), None),
    CapturedLogEvent::new(LogLevel::Info, "i"),
    CapturedLogEvent::new(LogLevel::Debug, "d"),
    CapturedLogEvent::new(LogLevel::Trace, "t"),
    CapturedLogEvent::with_details(LogLevel::Info, "m", None, Some("AUDIT".to_owned())),
  ];
  assert_eq!(testkit.log_entries(), expected);
  // log_entries is non-destructive.
  assert_eq!(testkit.log_entries(), expected);
  assert_eq!(testkit.log_entries()[1].level(), LogLevel::Error);
  assert_eq!(testkit.log_entries()[1].message(), "ec");
  assert!(testkit.log_entries()[1].cause().is_some());
  assert_eq!(testkit.log_entries()[7].marker(), Some("AUDIT"));
}

#[test]
fn allows_logging_during_setup_and_post_stop_on_failure() {
  let behavior = Behaviors::setup(|context| {
    context.log().info("starting");
    Behaviors::receive_with_signal(
      |context, fail: bool| {
        if fail {
          context.log().warn("about to panic");
          panic!("intentional failure");
        }
        Behaviors::same()
      },
      |context, signal| match signal {
        | Signal::PostStop => {
          context.log().debug("stopped after failure");
          Behaviors::same()
        },
        | _ => Behaviors::unhandled(),
      },
    )
  });

  let mut testkit = BehaviorTestKit::new(behavior);
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, "starting")]);

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.run(true);
  }));
  assert!(outcome.is_err());

  assert_eq!(
    testkit.log_entries(),
    vec![
      CapturedLogEvent::new(LogLevel::Info, "starting"),
      CapturedLogEvent::new(LogLevel::Warn, "about to panic"),
      CapturedLogEvent::new(LogLevel::Debug, "stopped after failure"),
    ]
  );
}

#[test]
fn rejects_log_and_set_logger_name_outside_actor_thread() {
  let mut testkit = BehaviorTestKit::new(Behaviors::ignore::<()>());

  let log_result = panic::catch_unwind(AssertUnwindSafe(|| {
    let _logger = testkit.context_mut().log();
  }));
  assert!(log_result.is_err(), "calling context.log() outside run/signal must panic");

  let set_name_result = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.context_mut().set_logger_name("outside");
  }));
  assert!(set_name_result.is_err(), "calling context.set_logger_name() outside run/signal must panic");
}

#[test]
fn actor_context_adapter_log_publishes_in_running_system() {
  let mut kit = ActorTestKit::new("BehaviorTestKitLogTest");
  let probe = kit.create_test_probe::<&'static str>();
  let reply_to = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::receive(move |context, message: &'static str| {
    context.set_logger_name("kernel.typed.actor");
    assert!(context.log().is_enabled(LogLevel::Error));
    assert!(!context.log().is_enabled(LogLevel::Debug));
    context.log().info(message);
    reply_to.tell(message);
    Behaviors::same()
  }));

  LoggingTestKit::info("ok").with_logger_name("kernel.typed.actor").expect(kit.system(), || {
    actor.tell("ok");
    probe.expect_message("ok");
  });
  kit.shutdown_test_kit();
}

// A child of the stubbed context starts on its own actor thread, so its
// setup may log, and the lines are read through the child's test kit.
#[test]
fn a_spawned_child_may_log_while_it_starts() {
  let child = Behaviors::setup(|context: &mut dyn ActorContext<()>| {
    context.set_logger_name("child.logger");
    context.log().info("child");
    Behaviors::empty::<()>()
  });
  let spawned = Arc::new(Mutex::new(None));
  let spawned_in_parent = Arc::clone(&spawned);
  let parent = Behaviors::receive(move |context, (): ()| {
    let child_ref = context.spawn(child.clone(), "child");
    *spawned_in_parent.lock().unwrap() = Some(child_ref);
    Behaviors::same()
  });
  let mut testkit = BehaviorTestKit::new(parent);
  testkit.run(());
  let child_ref = spawned.lock().unwrap().take().expect("the parent spawned the child");
  let kit = testkit.child_test_kit(&child_ref);
  assert_eq!(kit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, "child")]);
}

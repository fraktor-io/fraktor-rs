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

//! RED regression tests for #1588: actor log publishing must swallow panics from
//! synchronous `EventStream` subscribers (`function_ref`) wherever Pekko v2.0.0
//! routes through `ActorCell.publish` (`actor/ActorCell.scala:747-750`) or
//! `SupervisorStrategy.publish` (`actor/FaultHandling.scala:424-427`).

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, FailureCause, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TIMEOUT: Duration = Duration::from_secs(1);

fn test_system(name: &str) -> ActorSystem {
  let system = ActorSystem::with_setup_and_failure_catcher(
    name,
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty(),
    Arc::new(UnwindCatcher),
  );
  system.event_stream().set_log_level(LogLevel::Debug);
  system
}

fn subscribe_panicking_error(system: &mut ActorSystem, name: &str, needle: &'static str) {
  let subscriber = system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message
        .downcast_ref::<LogError>()
        .is_some_and(|event| event.message().is_some_and(|text| text.contains(needle))),
      "synchronous Error subscriber fails on {needle}"
    );
  });
  assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<LogError>()));
}

fn subscribe_panicking_warning(system: &mut ActorSystem, name: &str, needle: &'static str) {
  let subscriber = system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message.downcast_ref::<Warning>().is_some_and(|event| event.message().is_some_and(|text| text.contains(needle))),
      "synchronous Warning subscriber fails on {needle}"
    );
  });
  assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<Warning>()));
}

struct ChildHost {
  child: Option<ActorRef>,
  strategy: SupervisorStrategy,
  child_props: Option<Props>,
}

impl Actor for ChildHost {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(props) = self.child_props.take() {
      self.child = Some(context.actor_of(props, "child").expect("spawn child"));
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = context.sender().clone();
    if message.downcast_ref::<&str>() == Some(&"child") {
      if let Some(child) = self.child.clone() {
        context.tell(&sender, child);
      }
    } else if message.downcast_ref::<&str>() == Some(&"ping") {
      context.tell(&sender, "pong");
    };
    Ok(())
  }
}

struct FailingChild {
  count: u32,
  fail_pre_restart: bool,
  fail_post_restart: bool,
  fail_post_stop: bool,
}

impl Actor for FailingChild {
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    assert!(!self.fail_pre_restart, "pre_restart_boom");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    assert!(!self.fail_post_restart, "post_restart_boom");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    assert!(!self.fail_post_stop, "post_stop_boom");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = context.sender().clone();
    match message.downcast_ref::<&str>() {
      | Some(&"inc") => self.count += 1,
      | Some(&"get") => context.tell(&sender, if self.count == 1 { "count=1" } else { "count=other" }),
      | Some(&"ping") => context.tell(&sender, "pong"),
      | Some(&"boom") => panic!("child_boom"),
      | _ => {},
    };
    Ok(())
  }
}

fn spawn_supervised_child(
  system: &mut ActorSystem,
  probe: &mut TestProbe,
  strategy: SupervisorStrategy,
  child_props: Props,
) -> (ActorRef, ActorRef) {
  let parent = system.actor_of(Props::new(move || ChildHost {
    child: None,
    strategy: strategy.clone(),
    child_props: Some(child_props.clone()),
  }));
  parent.tell("child", probe.ref_handle());
  let child = probe.expect_msg_type::<ActorRef>();
  (parent, child)
}

/// Gap 1: Pekko `SupervisorStrategy.logFailure` (`actor/FaultHandling.scala:417-418, 425-427`)
/// publishes `Restart` / `Stop` `Error` events via `SupervisorStrategy.publish`, which swallows
/// `NonFatal` subscriber exceptions.
#[test]
fn supervision_error_log_subscriber_panic_does_not_abort_restart() {
  let mut system = test_system("supervisionErrorSubscriberPanic");
  subscribe_panicking_error(&mut system, "panickingSupervisionError", "child_boom");

  let mut probe = TestProbe::new(&mut system);
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Restart);
  let child_props =
    Props::new(|| FailingChild { count: 0, fail_pre_restart: false, fail_post_restart: false, fail_post_stop: false });
  let (_parent, child) = spawn_supervised_child(&mut system, &mut probe, strategy, child_props);

  child.tell("boom", probe.ref_handle());
  child.tell("ping", probe.ref_handle());
  probe.expect_msg_within(TIMEOUT, &"pong");
}

/// Gap 2: Pekko `SupervisorStrategy.logFailure` (`actor/FaultHandling.scala:419-420, 425-427`)
/// publishes `Resume` `Warning` events via `SupervisorStrategy.publish`, which swallows
/// `NonFatal` subscriber exceptions.
#[test]
fn supervision_resume_warning_log_subscriber_panic_does_not_abort_resume() {
  let mut system = test_system("supervisionWarningSubscriberPanic");
  subscribe_panicking_warning(&mut system, "panickingSupervisionWarning", "child_boom");

  let mut probe = TestProbe::new(&mut system);
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Resume);
  let child_props =
    Props::new(|| FailingChild { count: 0, fail_pre_restart: false, fail_post_restart: false, fail_post_stop: false });
  let (_parent, child) = spawn_supervised_child(&mut system, &mut probe, strategy, child_props);

  child.tell("inc", probe.ref_handle());
  child.tell("boom", probe.ref_handle());
  child.tell("get", probe.ref_handle());
  probe.expect_msg_within(TIMEOUT, &"count=1");
}

/// Gap 3: Pekko `faultRecreate` (`dungeon/FaultHandling.scala:105-108` -> `ActorCell.publish`
/// `actor/ActorCell.scala:747-750`) swallows subscriber exceptions when publishing a
/// `PreRestartException` `Error`.
#[test]
fn pre_restart_error_log_subscriber_panic_does_not_abort_restart() {
  let mut system = test_system("preRestartErrorSubscriberPanic");
  subscribe_panicking_error(&mut system, "panickingPreRestartError", "pre_restart_boom");

  let mut probe = TestProbe::new(&mut system);
  let strategy = SupervisorStrategy::one_for_one(3).with_logging_enabled(false).with_decider(|_, _| Directive::Restart);
  let child_props =
    Props::new(|| FailingChild { count: 0, fail_pre_restart: true, fail_post_restart: false, fail_post_stop: false });
  let (_parent, child) = spawn_supervised_child(&mut system, &mut probe, strategy, child_props);

  child.tell("boom", probe.ref_handle());
  child.tell("ping", probe.ref_handle());
  probe.expect_msg_within(TIMEOUT, &"pong");
}

/// Gap 4: Pekko `finishTerminate` (`dungeon/FaultHandling.scala:254-257` -> `ActorCell.publish`
/// `actor/ActorCell.scala:747-750`) swallows subscriber exceptions when publishing a `postStop`
/// `Error`, so termination and `Terminated` delivery still complete.
#[test]
fn post_stop_error_log_subscriber_panic_does_not_abort_termination() {
  let mut system = test_system("postStopErrorSubscriberPanic");
  subscribe_panicking_error(&mut system, "panickingPostStopError", "post_stop_boom");

  let mut probe = TestProbe::new(&mut system);
  let child = system.actor_of(Props::new(|| FailingChild {
    count: 0,
    fail_pre_restart: false,
    fail_post_restart: false,
    fail_post_stop: true,
  }));
  probe.watch(&child);

  system.stop(&child);
  let terminated = probe.expect_msg_terminated_within(TIMEOUT);
  assert_eq!(terminated.target(), &child);
}

/// Gap 5: Pekko `handleChildTerminated` (`dungeon/FaultHandling.scala:335-339` ->
/// `ActorCell.publish` `actor/ActorCell.scala:747-750`) swallows subscriber exceptions when
/// publishing `"handleChildTerminated failed"`, then proceeds to `handleInvokeFailure`.
#[test]
fn handle_child_terminated_error_log_subscriber_panic_does_not_abort_parent_failure_handling() {
  let mut system = test_system("childTerminatedErrorSubscriberPanic");
  subscribe_panicking_error(&mut system, "panickingChildTerminatedError", "handleChildTerminated failed");

  let mut probe = TestProbe::new(&mut system);
  let strategy =
    SupervisorStrategy::one_for_one(3).with_child_terminated(|_, _, _| panic!("child_terminated_hook_boom"));
  let child_props =
    Props::new(|| FailingChild { count: 0, fail_pre_restart: false, fail_post_restart: false, fail_post_stop: false });
  let (parent, child) = spawn_supervised_child(&mut system, &mut probe, strategy, child_props);

  system.stop(&child);
  parent.tell("ping", probe.ref_handle());
  probe.expect_msg_within(TIMEOUT, &"pong");
}

/// Gap 6: Pekko `SupervisorStrategy.logFailure` (`actor/FaultHandling.scala:417-418, 425-427`)
/// publishes `PostRestartException` `Error` events via `SupervisorStrategy.publish`, which
/// swallows subscriber exceptions so the supervision directive (`Stop`) still completes.
#[test]
fn post_restart_error_log_subscriber_panic_does_not_abort_supervision() {
  let mut system = test_system("postRestartErrorSubscriberPanic");
  subscribe_panicking_error(&mut system, "panickingPostRestartError", "post_restart_boom");

  let mut probe = TestProbe::new(&mut system);
  let strategy = SupervisorStrategy::one_for_one(1).with_decider(|_, _| Directive::Restart);
  let child_props =
    Props::new(|| FailingChild { count: 0, fail_pre_restart: false, fail_post_restart: true, fail_post_stop: false });
  let (_parent, child) = spawn_supervised_child(&mut system, &mut probe, strategy, child_props);
  probe.watch(&child);

  child.tell("boom", probe.ref_handle());
  let terminated = probe.expect_msg_terminated_within(TIMEOUT);
  assert_eq!(terminated.target(), &child);
}

/// Pekko's root guardian strategy logs `guardian failed, shutting down system`
/// through its `LoggingAdapter` and then the `Stop` through `logFailure`, which
/// publishes through `SupervisorStrategy.publish` and swallows subscriber
/// exceptions (`actor/ActorRefProvider.scala:525-529`,
/// `actor/FaultHandling.scala:404-427`). A user guardian whose
/// `handleChildTerminated` hook fails therefore still shuts the system down
/// when a synchronous subscriber fails on the guardian's `Error`.
#[test]
fn user_guardian_failure_log_subscriber_panic_does_not_abort_shutdown() {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(|| {
    SupervisorStrategy::default_strategy().with_child_terminated(|_, _, _| panic!("user_hook_boom"))
  }));
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "userGuardianErrorSubscriberPanic",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
  system.event_stream().set_log_level(LogLevel::Debug);
  let user = system.dead_letters().path().parent().with_child("user").to_string();
  let subscriber = system.function_ref("panickingGuardianError", move |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message.downcast_ref::<LogError>().is_some_and(|event| event.log_source() == user),
      "synchronous Error subscriber fails on the user guardian"
    );
  });
  assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<LogError>()));
  let child = system.actor_of(Props::new(|| FailingChild {
    count: 0,
    fail_pre_restart: false,
    fail_post_restart: false,
    fail_post_stop: false,
  }));

  system.stop(&child);
  system.run_until_idle();

  assert!(system.is_terminated(), "the system did not end after /user failed");
}

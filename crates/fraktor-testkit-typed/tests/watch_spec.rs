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

//! Ported from Pekko's `WatchSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala`).
//!
//! The original wraps each watcher in `Behaviors.supervise(..)
//! .onFailure[Throwable](SupervisorStrategy.stop)`, which is what a typed
//! parent does to a failing child anyway; the port spawns the watcher as it
//! is, and the test kit's guardian stops it when it fails.
//!
//! `CustomTerminationMessage` and `CustomTerminationMessage2` are two values
//! of one enum here, so a second `watch_with` that compared the messages by
//! type alone would take them for the same message (#1468); Pekko compares
//! them with `!=` (`DeathWatch.scala:126-131`).
//!
//! The three "fail when" cases expect the text of the original's
//! `IllegalStateException` in the log through `LoggingTestKit`, and check
//! that the watcher stops, as the original's `expectStopped()` does. The text
//! names the registered and the new message by the type of the actor's
//! messages, as `toString` names a case object (#1574).
//!
//! All twelve cases of `WatchSpec` are ported here.

use core::{any::type_name, convert::Infallible};
use std::{panic::panic_any, sync::Arc};

use fraktor_actor_kernel::kernel::actor::{setup::ActorSystemSetup, supervision::FailureDescriptions};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ChildFailed, DeathPactException, Signal, SupervisorStrategy, Terminated},
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestException,
};

const SYSTEM_NAME: &str = "WatchSpec";

const NOT_OVERWRITTEN: &str = "termination message was not overwritten";

#[derive(Clone, Copy, Debug, PartialEq)]
struct Stop;

fn terminator_behavior() -> Behavior<Stop> {
  Behaviors::receive(|_, Stop| Behaviors::stopped())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum CustomTerminationMessage {
  CustomTerminationMessage,
  CustomTerminationMessage2,
}

#[derive(Clone, Debug, PartialEq)]
enum Message {
  Custom(CustomTerminationMessage),
  StartWatching(ActorRef<Stop>),
  StartWatchingWith(ActorRef<Stop>, CustomTerminationMessage),
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Done;

/// The original's `WatchSetup`, with `receivedTerminationSignal` as a probe.
struct WatchSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watch_probe: TestProbe<Done>,
  received_termination_signal: TestProbe<ActorRef<Infallible>>,
  watcher: ActorRef<ActorRef<Stop>>,
}

impl WatchSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let watch_probe = kit.create_test_probe::<Done>();
    let received_termination_signal = kit.create_test_probe::<ActorRef<Infallible>>();
    let done = watch_probe.actor_ref().clone();
    let signalled = received_termination_signal.actor_ref().clone();
    let watcher = kit.spawn(Behaviors::receive_with_signal(
      move |context, watchee: ActorRef<Stop>| {
        context.watch(&watchee);
        done.tell(Done);
        Behaviors::same()
      },
      move |_, signal| match signal {
        | Signal::Terminated(terminated) => {
          signalled.tell(terminated.actor_ref().clone());
          Behaviors::stopped()
        },
        | _ => Behaviors::unhandled(),
      },
    ));
    Self { kit, terminator, watch_probe, received_termination_signal, watcher }
  }
}

/// The original's `WatchWithSetup`, with `receivedTerminationSignal` as a
/// probe.
struct WatchWithSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watch_probe: TestProbe<Done>,
  received_termination_signal: TestProbe<Message>,
  watcher: ActorRef<Message>,
}

impl WatchWithSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let watch_probe = kit.create_test_probe::<Done>();
    let received_termination_signal = kit.create_test_probe::<Message>();
    let done = watch_probe.actor_ref().clone();
    let signalled = received_termination_signal.actor_ref().clone();
    let watcher = kit.spawn(Behaviors::receive(move |context, message: Message| match message {
      | Message::StartWatchingWith(watchee, message) => {
        context.watch_with(&watchee, Message::Custom(message));
        done.tell(Done);
        Behaviors::same()
      },
      | message => {
        signalled.tell(message);
        Behaviors::stopped()
      },
    }));
    Self { kit, terminator, watch_probe, received_termination_signal, watcher }
  }
}

/// The watcher of the "redefinition" cases: it unwatches before each
/// `watch_with`, and `with_watch` adds the plain `StartWatching` of "allow
/// watch message definition after watch using unwatch".
fn unwatching_watcher(kit: &ActorTestKit, done: ActorRef<Done>, signalled: ActorRef<Message>) -> ActorRef<Message> {
  kit.spawn(Behaviors::receive(move |context, message: Message| match message {
    | Message::StartWatching(watchee) => {
      context.watch(&watchee);
      Behaviors::same()
    },
    | Message::StartWatchingWith(watchee, message) => {
      context.unwatch(&watchee);
      context.watch_with(&watchee, Message::Custom(message));
      done.tell(Done);
      Behaviors::same()
    },
    | message => {
      signalled.tell(message);
      Behaviors::stopped()
    },
  }))
}

/// The original's `ErrorTestSetup`.
struct ErrorTestSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watcher: ActorRef<Message>,
  stop_probe: TestProbe<Done>,
}

impl ErrorTestSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let stop_probe = kit.create_test_probe::<Done>();
    let watcher = kit.spawn(Behaviors::receive_with_signal(
      |context, message: Message| match message {
        | Message::StartWatchingWith(watchee, message) => {
          context.watch_with(&watchee, Message::Custom(message));
          Behaviors::same()
        },
        | Message::StartWatching(watchee) => {
          context.watch(&watchee);
          Behaviors::same()
        },
        | Message::Custom(_) => Behaviors::stopped(),
      },
      |_, signal| match signal {
        | Signal::PostStop => Behaviors::stopped(),
        | _ => Behaviors::unhandled(),
      },
    ));
    Self { kit, terminator, watcher, stop_probe }
  }

  fn expect_stopped(&self) {
    self.stop_probe.expect_terminated(&self.watcher);
  }

  /// Expects the failure whose text renders the registered and the new
  /// message as `from` and `to`, while `code` runs.
  fn expect_not_overwritten(&self, from: &str, to: &str, code: impl FnOnce()) {
    let expected = format!("{NOT_OVERWRITTEN} from [{from}] to [{to}]");
    LoggingTestKit::error(expected).expect(self.kit.system(), code);
  }
}

fn some_message() -> String {
  format!("Some({})", type_name::<Message>())
}

use CustomTerminationMessage::{CustomTerminationMessage as Custom1, CustomTerminationMessage2 as Custom2};

// "get notified of graceful actor termination"
#[test]
fn get_notified_of_graceful_actor_termination() {
  let setup = WatchSetup::new();
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(Done);
  setup.terminator.tell(Stop);
  let termination = setup.received_termination_signal.receive_message();
  assert_eq!(termination, setup.terminator);
  drop(setup.kit);
}

#[derive(Clone, Debug, PartialEq)]
enum ChildFailureObservation {
  ChildHasFailed(ChildFailed),
  HasTerminated(Terminated),
}

fn spawn_parent_watching_child(
  kit: &ActorTestKit,
  parent_name: &str,
  child_behavior: Behavior<String>,
  observed: ActorRef<ChildFailureObservation>,
) -> ActorRef<String> {
  kit.spawn_named(
    Behaviors::setup::<String, _>(move |context| {
      let child = context.spawn(child_behavior.clone(), "child");
      context.watch(&child);
      let observed = observed.clone();
      Behaviors::receive_with_signal(
        move |_, message: String| {
          child.tell(message);
          Behaviors::same()
        },
        move |_, signal| match signal {
          | Signal::ChildFailed(failed) => {
            observed.tell(ChildFailureObservation::ChildHasFailed(failed.clone()));
            Behaviors::same()
          },
          | Signal::Terminated(terminated) => {
            observed.tell(ChildFailureObservation::HasTerminated(terminated.clone()));
            Behaviors::same()
          },
          | _ => Behaviors::unhandled(),
        },
      )
    }),
    parent_name,
  )
}

fn child_failure_kit() -> ActorTestKit {
  let descriptions = FailureDescriptions::empty().with::<Arc<TestException>>();
  ActorTestKit::with_setup(SYSTEM_NAME, ActorSystemSetup::empty().with_setup(descriptions))
}

fn assert_child_failed_boom(observation: ChildFailureObservation, expected: &Arc<TestException>) {
  match observation {
    | ChildFailureObservation::ChildHasFailed(failed) => {
      let cause = failed.cause();
      assert_eq!(cause.message(), Some("boom"));
      assert_eq!(cause.with_ref::<Arc<TestException>, _>(|actual| Arc::ptr_eq(actual, expected)).unwrap(), Some(true));
    },
    | ChildFailureObservation::HasTerminated(terminated) => {
      panic!("expected ChildFailed, got plain Terminated({terminated:?})")
    },
  }
}

// "notify a parent of child termination because of failure"
#[test]
fn notify_a_parent_of_child_termination_because_of_failure() {
  let kit = child_failure_kit();
  let probe = kit.create_test_probe::<ChildFailureObservation>();
  let expected = Arc::new(TestException::new("boom"));
  let thrown = Arc::clone(&expected);
  let child = Behaviors::receive::<String, _>(move |_, _| panic_any(Arc::clone(&thrown)));
  let parent = spawn_parent_watching_child(&kit, "supervised-child-parent", child, probe.actor_ref().clone());
  LoggingTestKit::error_cause::<Arc<TestException>>().expect(kit.system(), || parent.tell(String::from("boom")));
  assert_child_failed_boom(probe.receive_message(), &expected);
}

// "notify a parent of child termination because of failure with a supervisor"
#[test]
fn notify_a_parent_of_child_termination_because_of_failure_with_a_supervisor() {
  let kit = child_failure_kit();
  let probe = kit.create_test_probe::<ChildFailureObservation>();
  let expected = Arc::new(TestException::new("boom"));
  let thrown = Arc::clone(&expected);
  let child = Behaviors::supervise(Behaviors::receive::<String, _>(move |_, _| {
    panic_any(Arc::clone(&thrown));
  }))
  .on_failure_any(SupervisorStrategy::stop());
  let parent = spawn_parent_watching_child(&kit, "parent", child, probe.actor_ref().clone());
  LoggingTestKit::error_cause::<Arc<TestException>>().expect(kit.system(), || parent.tell(String::from("boom")));
  assert_child_failed_boom(probe.receive_message(), &expected);
}

// "fail the actor itself with DeathPact if it does not accept Terminated"
#[test]
fn fail_the_actor_itself_with_death_pact_if_it_does_not_accept_terminated() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Terminated>();
  let observed = probe.actor_ref().clone();
  let grosso_bosso = kit.spawn_named(
    Behaviors::setup::<String, _>(move |context| {
      let middle_management = context.spawn(
        Behaviors::setup::<String, _>(|context| {
          let joe = context.spawn(Behaviors::receive::<String, _>(|_, _| panic_any(TestException::new("boom"))), "joe");
          context.watch(&joe);
          Behaviors::receive(move |_, message: String| {
            joe.tell(message);
            Behaviors::same()
          })
        }),
        "middle-management",
      );
      context.watch(&middle_management);
      let observed = observed.clone();
      Behaviors::receive_with_signal(
        move |_, message: String| {
          middle_management.tell(message);
          Behaviors::same()
        },
        move |_, signal| match signal.terminated() {
          | Some(terminated) => {
            observed.tell(terminated.clone());
            Behaviors::stopped()
          },
          | None => Behaviors::unhandled(),
        },
      )
    }),
    "grosso-bosso",
  );
  LoggingTestKit::error_cause::<TestException>().expect(kit.system(), || {
    LoggingTestKit::error_cause::<DeathPactException>()
      .expect(kit.system(), || grosso_bosso.tell(String::from("boom")));
  });
  let _failed = probe.receive_message();
}

// "allow idempotent invocations of watch"
#[test]
fn allow_idempotent_invocations_of_watch() {
  let setup = WatchSetup::new();
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(Done);
  // shouldn't fail when watched twice
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(Done);
  setup.terminator.tell(Stop);
  let termination = setup.received_termination_signal.receive_message();
  assert_eq!(termination, setup.terminator);
  drop(setup.kit);
}

// "get notified of actor termination with a custom message"
#[test]
fn get_notified_of_actor_termination_with_a_custom_message() {
  let setup = WatchWithSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(Done);
  setup.terminator.tell(Stop);
  setup.received_termination_signal.expect_message(Message::Custom(Custom1));
  drop(setup.kit);
}

// "allow idempotent invocations of watchWith with matching msgs"
#[test]
fn allow_idempotent_invocations_of_watch_with_with_matching_msgs() {
  let setup = WatchWithSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(Done);
  // shouldn't fail when watchWith'd twice
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(Done);
  setup.terminator.tell(Stop);
  setup.received_termination_signal.expect_message(Message::Custom(Custom1));
  drop(setup.kit);
}

// "allow watch message definition after watch using unwatch"
#[test]
fn allow_watch_message_definition_after_watch_using_unwatch() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let terminator = kit.spawn(terminator_behavior());
  let received_termination_signal = kit.create_test_probe::<Message>();
  let watch_probe = kit.create_test_probe::<Done>();
  let watcher =
    unwatching_watcher(&kit, watch_probe.actor_ref().clone(), received_termination_signal.actor_ref().clone());

  watcher.tell(Message::StartWatching(terminator.clone()));
  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom1));
  watch_probe.expect_message(Done);
  terminator.tell(Stop);
  received_termination_signal.expect_message(Message::Custom(Custom1));
}

// "allow watch message redefinition using unwatch"
#[test]
fn allow_watch_message_redefinition_using_unwatch() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let terminator = kit.spawn(terminator_behavior());
  let received_termination_signal = kit.create_test_probe::<Message>();
  let watch_probe = kit.create_test_probe::<Done>();
  let watcher =
    unwatching_watcher(&kit, watch_probe.actor_ref().clone(), received_termination_signal.actor_ref().clone());

  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom1));
  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom2));
  watch_probe.expect_message(Done);
  watch_probe.expect_message(Done);
  terminator.tell(Stop);
  received_termination_signal.expect_message(Message::Custom(Custom2));
}

// "fail when watch is used after watchWith on same subject"
#[test]
fn fail_when_watch_is_used_after_watch_with_on_same_subject() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.expect_not_overwritten(&some_message(), "None", || {
    setup.watcher.tell(Message::StartWatching(setup.terminator.clone()));
  });
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}

// "fail when watchWitch is used after watchWith with different termination
// message"
#[test]
fn fail_when_watch_with_is_used_after_watch_with_with_different_termination_message() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.expect_not_overwritten(&some_message(), &some_message(), || {
    setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom2));
  });
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}

// "fail when watchWith is used after watch on same subject"
#[test]
fn fail_when_watch_with_is_used_after_watch_on_same_subject() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatching(setup.terminator.clone()));
  setup.expect_not_overwritten("None", &some_message(), || {
    setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  });
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}

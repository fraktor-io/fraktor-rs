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

//! `EventSourcedBehaviorWatchSpec.scala:44-225` over the journal of the persistence test kit.

use std::panic::panic_any;

use fraktor_actor_kernel::kernel::actor::{setup::ActorSystemSetup, supervision::ActorError};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ChildFailed, DeathPactError, Signal, Terminated},
};
use fraktor_persistence_testkit::kit::PersistenceTestKitPlugin;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestError};

#[derive(Clone, Debug)]
enum Command {
  Fail,
  Stop,
}

/// What a parent reports to the probe.
#[derive(Debug)]
enum Report {
  Child(ActorRef<Command>),
  HasTerminated(Terminated),
  ChildHasFailed(ChildFailed),
}

type SignalHandler = fn(&ActorRef<Report>, &EffectorSignal) -> bool;

fn test_kit() -> ActorTestKit {
  let setup = ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup());
  ActorTestKit::with_setup("EventSourcedBehaviorWatchSpec", setup)
}

fn cause() -> TestError {
  TestError::new("Dodge this.")
}

fn child() -> Behavior<Command> {
  Behaviors::receive_message(|command| match command {
    | Command::Fail => panic_any(cause()),
    | Command::Stop => Behaviors::stopped(),
  })
}

/// Watches a child, and passes every command on to it. `on_signal` returns whether it is defined for a
/// signal, as the partial function of `receiveSignal` is or is not.
fn parent(probe: ActorRef<Report>, on_signal: Option<SignalHandler>) -> Behavior<Command> {
  Behaviors::setup(move |context| {
    let child = context.spawn_anonymous(child());
    probe.tell(Report::Child(child.clone()));
    context.watch(&child);
    let behavior = EventSourcedBehavior::new(
      "1",
      String::new(),
      move |_: &String, command: &Command| {
        child.tell(command.clone());
        Effect::<String, String>::none()
      },
      |state: String, event: &String| state + event,
    );
    match on_signal {
      | Some(on_signal) => {
        let probe = probe.clone();
        behavior.receive_signal(move |_, signal, _| Ok::<_, ActorError>(on_signal(&probe, signal)))
      },
      | None => behavior,
    }
    .into_behavior()
  })
}

fn expect_death_pact(on_signal: Option<SignalHandler>) {
  let kit = test_kit();
  let probe = kit.create_test_probe::<Report>();
  let parent = kit.spawn(parent(probe.actor_ref().clone(), on_signal));
  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    LoggingTestKit::error_cause::<DeathPactError>().expect(kit.system(), || parent.tell(Command::Fail));
  });
  kit.create_test_probe::<()>().expect_terminated(&parent);
}

/// `EventSourcedBehaviorWatchSpec.scala:95-118`.
#[test]
fn throw_a_death_pact_error_from_parent_when_not_handling_the_child_terminated_signal() {
  expect_death_pact(None);
}

/// `EventSourcedBehaviorWatchSpec.scala:120-157`. Lines 127-134 build a behavior that is never spawned,
/// so Pekko never runs the two assertions in it, and they have no counterpart here.
#[test]
fn behave_as_expected_if_a_users_signal_handler_is_side_effecting() {
  expect_death_pact(Some(|_, signal| {
    matches!(signal, EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted))
  }));
}

/// `EventSourcedBehaviorWatchSpec.scala:159-189`. The child of Pekko also calls `stop` on the context of
/// its parent (line 166), which a context allows only to its own actor (`ActorContextAdapter.scala:85-86`).
/// Rust does not let the child borrow that context, so the child here only returns `stopped`.
#[test]
fn receive_a_terminated_when_handling_the_signal() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<Report>();
  let on_signal: SignalHandler = |probe, signal| {
    let EffectorSignal::Actor(signal) = signal else { return false };
    let Some(terminated) = signal.terminated() else { return false };
    probe.tell(Report::HasTerminated(terminated.clone()));
    true
  };
  let parent = kit.spawn(parent(probe.actor_ref().clone(), Some(on_signal)));
  let Report::Child(child) = probe.receive_message() else { panic!("expected the child") };

  parent.tell(Command::Stop);
  match probe.receive_message() {
    | Report::HasTerminated(terminated) => assert_eq!(terminated.actor_ref(), &child),
    | report => panic!("expected HasTerminated, found {report:?}"),
  }
}

/// `EventSourcedBehaviorWatchSpec.scala:191-222`.
#[test]
fn receive_a_child_failed_when_handling_the_signal() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<Report>();
  let on_signal: SignalHandler = |probe, signal| {
    let EffectorSignal::Actor(Signal::ChildFailed(failed)) = signal else { return false };
    probe.tell(Report::ChildHasFailed(failed.clone()));
    true
  };
  let parent = kit.spawn(parent(probe.actor_ref().clone(), Some(on_signal)));
  let Report::Child(child) = probe.receive_message() else { panic!("expected the child") };

  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || parent.tell(Command::Fail));
  match probe.receive_message() {
    | Report::ChildHasFailed(failed) => {
      assert_eq!(failed.actor_ref(), &child);
      let same_cause = failed.cause().with_ref(|actual: &TestError| *actual == cause());
      assert_eq!(same_cause.expect("the cause is not borrowed"), Some(true));
    },
    | report => panic!("expected ChildHasFailed, found {report:?}"),
  }
}

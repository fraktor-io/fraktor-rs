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

//! `EventSourcedBehaviorFailureSpec.scala:93-334` over the chaos journal.

mod event_sourced_behavior {
  mod chaos_journal;

  pub(crate) use chaos_journal::chaos_test_kit;
}

use std::{panic::panic_any, time::Duration};

use event_sourced_behavior::chaos_test_kit;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{BackoffSupervisorStrategy, Behaviors, Signal, SupervisorStrategy},
};
use fraktor_persistence_port::journal::JournalError;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
  EventRejectedError, JournalFailureError,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError,
};

type Failing = EventSourcedBehavior<String, String, String>;
type Handled = Result<bool, ActorError>;

fn test_kit() -> ActorTestKit {
  chaos_test_kit("EventSourcedBehaviorFailureSpec")
}

fn failing_persistent_actor(id: &str, probe: &TestProbe<String>) -> Failing {
  failing_persistent_actor_with(id, probe, |_| Ok(false))
}

/// `EventSourcedBehaviorFailureSpec.scala:100-129`. `additional` sees each signal first.
fn failing_persistent_actor_with(
  id: &str,
  probe: &TestProbe<String>,
  additional: impl Fn(&EffectorSignal) -> Handled + Send + Sync + 'static,
) -> Failing {
  let commands = probe.actor_ref().clone();
  let events = probe.actor_ref().clone();
  let signals = probe.actor_ref().clone();
  EventSourcedBehavior::new(
    id,
    String::new(),
    move |_, command: &String| {
      if command == "wrong" {
        panic_any(TestError::new("wrong command"));
      }
      commands.tell("persisting".to_owned());
      let probe = commands.clone();
      let fails = command == "wrong-callback";
      Effect::persist(command.clone()).then_run(move |_| {
        probe.tell("persisted".to_owned());
        if fails {
          panic_any(TestError::new("wrong command"));
        }
      })
    },
    move |state: String, event: &String| {
      if event == "wrong-event" {
        // The error keeps its text for the signal that reports it.
        panic_any(ActorError::from(TestError::new("wrong event")));
      }
      events.tell(event.clone());
      state + event
    },
  )
  .receive_signal(move |_, signal, _| {
    if additional(signal)? {
      return Ok(true);
    }
    signals.tell(match signal {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => "starting".to_owned(),
      | EffectorSignal::Actor(Signal::PostStop) => "stopped".to_owned(),
      | EffectorSignal::Actor(Signal::PreRestart) => "restarting".to_owned(),
      | _ => return Ok(false),
    });
    Ok(true)
  })
}

/// Hands the cause of a failed recovery to `probe`.
fn report_recovery_failure(probe: ActorRef<ActorError>) -> impl Fn(&EffectorSignal) -> Handled + Send + Sync + 'static {
  move |signal| {
    let EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) = signal else { return Ok(false) };
    probe.tell(cause.clone());
    Ok(true)
  }
}

fn quiet_backoff(max_millis: u64) -> BackoffSupervisorStrategy {
  SupervisorStrategy::restart_with_backoff(Duration::from_millis(1), Duration::from_millis(max_millis), 0.1)
    .with_logging_enabled(false)
}

fn expect_all(probe: &TestProbe<String>, expected: &[&str]) {
  for message in expected {
    probe.expect_message((*message).to_owned());
  }
}

/// `EventSourcedBehaviorFailureSpec.scala:133-146`. The cause is the error of the journal itself, whose
/// text starts with its kind.
#[test]
fn signal_recovery_failure_when_replay_fails() {
  let kit = test_kit();
  LoggingTestKit::error_cause::<JournalFailureError>().expect(kit.system(), || {
    let probe = kit.create_test_probe();
    let causes = kit.create_test_probe::<ActorError>();
    let report = report_recovery_failure(causes.actor_ref().clone());
    kit.spawn(failing_persistent_actor_with("fail-recovery", &probe, report).into_behavior());

    let failure = JournalError::IoFailure("Nope".into());
    assert_eq!(causes.receive_message().to_string(), failure.to_string());
    expect_all(&probe, &["stopped"]);
  });
}

/// `EventSourcedBehaviorFailureSpec.scala:148-160`. The journal does not know this id, so that recovery
/// succeeds, as in the original.
#[test]
fn handle_exceptions_from_recovery_failed_signal_handler() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let throws = |signal: &EffectorSignal| match signal {
    | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => {
      Err(TestError::new("recovery call back failure").into())
    },
    | _ => Ok(false),
  };
  let actor = kit.spawn(failing_persistent_actor_with("fail-recovery-twice", &probe, throws).into_behavior());
  actor.tell("one".to_owned());
  expect_all(&probe, &["starting", "persisting", "one", "persisted"]);
}

/// `EventSourcedBehaviorFailureSpec.scala:162-185`.
#[test]
fn signal_recovery_failure_when_event_handler_throws_during_replay() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let causes = kit.create_test_probe::<ActorError>();
  let actor = kit.spawn(failing_persistent_actor("wrong-event-1", &probe).into_behavior());
  actor.tell("malicious".to_owned());
  expect_all(&probe, &["starting", "persisting", "malicious", "persisted"]);

  LoggingTestKit::error_cause::<JournalFailureError>().expect(kit.system(), || {
    // The journal stored another event, which the event handler refuses.
    let report = report_recovery_failure(causes.actor_ref().clone());
    kit.spawn(failing_persistent_actor_with("wrong-event-1", &probe, report).into_behavior());

    let cause = causes.receive_message();
    assert_eq!(cause.downcast_ref::<TestError>().map(TestError::message), Some("wrong event"));
    expect_all(&probe, &["stopped"]);
  });
}

/// `EventSourcedBehaviorFailureSpec.scala:187-205`. The failure of a recovery stops the actor inside the
/// behavior (`EventSourcedBehaviorImpl.scala:120,253`), so that the outer supervisor never sees it.
#[test]
fn fail_recovery_if_exception_from_recovery_completed_signal_handler() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  LoggingTestKit::error_cause::<JournalFailureError>().expect(kit.system(), || {
    let starting = probe.actor_ref().clone();
    let throws = move |signal: &EffectorSignal| match signal {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
        starting.tell("starting".to_owned());
        Err(TestError::new("recovery call back failure").into())
      },
      | _ => Ok(false),
    };
    let behavior = failing_persistent_actor_with("recovery-ok", &probe, throws).into_behavior();
    kit.spawn(Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::restart()));
    expect_all(&probe, &["starting", "stopped"]);
  });
}

/// `EventSourcedBehaviorFailureSpec.scala:207-232`.
#[test]
fn restart_with_backoff() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let behavior = failing_persistent_actor("fail-first-2", &probe).on_persist_failure(quiet_backoff(10));
  let actor = kit.spawn(behavior.into_behavior());
  expect_all(&probe, &["starting"]);
  for fails in ["one", "two"] {
    actor.tell(fails.to_owned());
    expect_all(&probe, &["persisting", fails, "restarting", "starting"]);
  }
  actor.tell("three".to_owned());
  expect_all(&probe, &["persisting", "three", "persisted"]);
  // No restart follows.
  probe.expect_no_message();
}

/// `EventSourcedBehaviorFailureSpec.scala:234-243`.
#[test]
fn restart_with_backoff_for_recovery() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let behavior = failing_persistent_actor("fail-recovery-once", &probe).on_persist_failure(quiet_backoff(10));
  kit.spawn(behavior.into_behavior());
  // The first recovery fails, and the second one completes.
  expect_all(&probe, &["restarting", "starting"]);
  probe.expect_no_message();
}

/// `EventSourcedBehaviorFailureSpec.scala:245-266`.
#[test]
fn handles_rejections() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let behavior = failing_persistent_actor("reject-first", &probe).into_behavior();
  let actor = kit.spawn(Behaviors::supervise(behavior).on_failure::<EventRejectedError>(quiet_backoff(5)));
  expect_all(&probe, &["starting"]);
  actor.tell("one".to_owned());
  expect_all(&probe, &["persisting", "one", "restarting", "starting"]);
  actor.tell("two".to_owned());
  expect_all(&probe, &["persisting", "two", "persisted"]);
  // No restart follows.
  probe.expect_no_message();
}

/// `EventSourcedBehaviorFailureSpec.scala:268-277`.
#[test]
fn stop_if_command_handler_throws() {
  let kit = test_kit();
  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    let probe = kit.create_test_probe();
    let actor = kit.spawn(failing_persistent_actor("wrong-command-1", &probe).into_behavior());
    expect_all(&probe, &["starting"]);
    actor.tell("wrong".to_owned());
    expect_all(&probe, &["stopped"]);
  });
}

/// `EventSourcedBehaviorFailureSpec.scala:279-290`.
#[test]
fn restart_supervisor_strategy_if_command_handler_throws() {
  let kit = test_kit();
  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    let probe = kit.create_test_probe();
    let behavior = failing_persistent_actor("wrong-command-2", &probe).into_behavior();
    let actor = kit.spawn(Behaviors::supervise(behavior).on_failure::<TestError>(SupervisorStrategy::restart()));
    expect_all(&probe, &["starting"]);
    actor.tell("wrong".to_owned());
    expect_all(&probe, &["restarting"]);
  });
}

/// `EventSourcedBehaviorFailureSpec.scala:292-304`.
#[test]
fn stop_if_side_effect_callback_throws() {
  let kit = test_kit();
  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    let probe = kit.create_test_probe();
    let actor = kit.spawn(failing_persistent_actor("wrong-command-3", &probe).into_behavior());
    expect_all(&probe, &["starting"]);
    actor.tell("wrong-callback".to_owned());
    expect_all(&probe, &["persisting", "wrong-callback", "persisted", "stopped"]);
  });
}

/// `EventSourcedBehaviorFailureSpec.scala:321-333`.
#[test]
fn not_accept_wrong_event_before_persisting_it() {
  let kit = test_kit();
  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    let probe = kit.create_test_probe();
    let actor = kit.spawn(failing_persistent_actor("wrong-event-2", &probe).into_behavior());
    expect_all(&probe, &["starting"]);
    // The event handler refuses this event, so that "persisted" never comes.
    actor.tell("wrong-event".to_owned());
    expect_all(&probe, &["persisting", "stopped"]);
  });
}

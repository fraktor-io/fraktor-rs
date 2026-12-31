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

//! A behavior is sent `PreRestart` before its supervisor logs why it restarts (#3961).
//!
//! `RestartSupervisor.handleException` signals first, and `prepareRestart`
//! logs after it (`Supervision.scala:337-355,357-361`). Pekko's
//! `SupervisionSpec` has no case for the order.

use std::{
  panic::panic_any,
  sync::{mpsc, Arc},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{
      filter::{LoggingFilter, LoggingFilterSetup},
      ActorLogClass, Error, LogEvent, Warning,
    },
    setup::ActorSystemSetup,
    supervision::ActorError,
  },
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  logging::LogLevel,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestError};

const SHORT: Duration = Duration::from_millis(1);
const LONG: Duration = Duration::from_secs(3600);

/// Where the failure of the behavior comes from.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Input {
  Message,
  /// A message adapter that panics, which the behavior hears of as a signal.
  Signal,
  /// A message that the behavior takes from its stash.
  Unstashed,
}

const INPUTS: [Input; 3] = [Input::Message, Input::Signal, Input::Unstashed];

/// Whether handling `PreRestart` panics.
#[derive(Clone, Copy, PartialEq)]
enum PreRestart {
  Returns,
  Panics,
}

type Events = mpsc::Sender<String>;

fn tell(events: &Events, event: &str) {
  // Nobody listens any more as the system of a finished test closes.
  drop(events.send(event.to_owned()));
}

fn on_signal(events: &Events, pre_restart: PreRestart, signal: &Signal) -> Result<Behavior<Input>, ActorError> {
  match signal {
    | Signal::MessageAdaptionFailure(failure) => return Err(failure.exception().clone()),
    | Signal::PostStop => tell(events, "PostStop"),
    | Signal::PreRestart => {
      tell(events, "PreRestart");
      if pre_restart == PreRestart::Panics {
        panic_any(TestError::new("no cleanup"));
      }
    },
    | _ => {},
  }
  Ok(Behaviors::same())
}

/// Takes the message that a stash hands out, and fails.
fn failing(events: Events, pre_restart: PreRestart) -> Behavior<Input> {
  Behaviors::try_receive_with_signal(
    |_ctx, _message| Err(ActorError::from(TestError::new("boom"))),
    move |_ctx, signal| on_signal(&events, pre_restart, signal),
  )
}

fn behavior(events: Events, pre_restart: PreRestart) -> Behavior<Input> {
  Behaviors::with_stash(1, move |stash| {
    let events = events.clone();
    Behaviors::setup(move |ctx: &mut dyn ActorContext<Input>| {
      tell(&events, "started");
      let adapter = ctx.message_adapter(|_: u8| -> Input { panic_any(TestError::new("boom")) });
      let (stash, events, own) = (stash.clone(), events.clone(), events.clone());
      Behaviors::try_receive_with_signal(
        move |ctx: &mut dyn ActorContext<Input>, message| match message {
          | Input::Message => Err(ActorError::from(TestError::new("boom"))),
          | Input::Signal => {
            adapter.tell(0);
            Ok(Behaviors::same())
          },
          | Input::Unstashed => {
            stash.stash(message);
            stash.try_unstash_all(ctx, failing(events.clone(), pre_restart))
          },
        },
        move |_ctx, signal| on_signal(&own, pre_restart, signal),
      )
    })
  })
}

/// A logging filter that panics at every warning.
struct BrittleFilter(Events);

impl LoggingFilter for BrittleFilter {
  fn is_error_enabled(&self, _class: Option<ActorLogClass>, _source: &str) -> bool {
    true
  }

  fn is_warning_enabled(&self, _class: Option<ActorLogClass>, _source: &str) -> bool {
    tell(&self.0, "the logger panics");
    panic_any(TestError::new("no log"))
  }

  fn is_info_enabled(&self, _class: Option<ActorLogClass>, _source: &str) -> bool {
    false
  }

  fn is_debug_enabled(&self, _class: Option<ActorLogClass>, _source: &str) -> bool {
    false
  }
}

/// A restart at once and one after a backoff, which both log a warning.
fn strategies() -> [(&'static str, SupervisorStrategy); 2] {
  let backoff = SupervisorStrategy::restart_with_backoff(SHORT, SHORT, 0.0).with_reset_backoff_after(LONG);
  [
    (
      "Supervisor RestartSupervisor saw failure: boom",
      SupervisorStrategy::restart().with_log_level(LogLevel::Warn).into(),
    ),
    ("Supervisor RestartSupervisor saw failure [1]: boom", backoff.with_log_level(LogLevel::Warn).into()),
  ]
}

/// What the behavior, its supervisor and the logger do in turn when `input`
/// fails, from the start of the behavior to `last`.
///
/// The listener of the event stream runs on the thread that logs, as the
/// behavior and the filter do, so all of them write in order.
fn events_until(
  last: &str,
  setup: impl FnOnce(&Events) -> ActorSystemSetup,
  (input, pre_restart): (Input, PreRestart),
  strategy: SupervisorStrategy,
) -> Vec<String> {
  let (sender, events) = mpsc::channel();
  let kit = ActorTestKit::with_setup("restart-signal-log-order", setup(&sender));
  let classic = kit.system().classic();
  let seen = sender.clone();
  let listener = classic.downgrade().function_ref("events", move |_, message| {
    let error = message.downcast_ref::<Error>().and_then(LogEvent::message);
    let text = error.or_else(|| message.downcast_ref::<Warning>().and_then(LogEvent::message));
    if let Some(text) = text.filter(|text| text.contains("saw failure") || text.contains("during PreRestart")) {
      tell(&seen, text);
    }
  });
  for class in [EventClass::of::<Error>(), EventClass::of::<Warning>()] {
    assert!(classic.event_stream().subscribe(Some(listener.clone()), class));
  }
  let actor = kit.spawn(behavior(sender, pre_restart).on_failure_any(strategy));
  actor.tell(input);
  let system = classic.downgrade();
  let deadline = Instant::now() + kit.test_kit_settings().dilated(Duration::from_secs(10));
  let mut seen = Vec::new();
  while seen.len() < 2 || seen.last().is_some_and(|event| event != last) {
    assert!(Instant::now() < deadline, "no `{last}` after {seen:?}");
    // The kit runs its actors on the thread that waits for them.
    system.run_until_idle();
    seen.extend(events.recv_timeout(SHORT).ok());
  }
  seen
}

#[test]
fn pre_restart_comes_before_the_log_of_the_failure() {
  for input in INPUTS {
    for (failure, strategy) in strategies() {
      let events = events_until("started", |_| ActorSystemSetup::empty(), (input, PreRestart::Returns), strategy);
      assert_eq!(events, ["started", "PreRestart", failure, "started"], "{input:?}");
    }
  }
}

/// Without an unstashed message: the supervisor then stands above the behavior it signals, and
/// handles the failure during `PreRestart` as a failure of its own.
#[test]
fn a_failure_during_pre_restart_is_logged_before_the_failure_that_led_to_it() {
  for input in [Input::Message, Input::Signal] {
    for (failure, strategy) in strategies() {
      let events = events_until("started", |_| ActorSystemSetup::empty(), (input, PreRestart::Panics), strategy);
      assert_eq!(events, ["started", "PreRestart", "failure during PreRestart", failure, "started"], "{input:?}");
    }
  }
}

/// The panic of the logger leaves the supervisor, as an exception of the logger
/// leaves `handleException`, and the actor stops.
#[test]
fn a_logger_that_panics_does_not_cost_the_behavior_its_pre_restart() {
  let brittle = |events: &Events| {
    let events = events.clone();
    ActorSystemSetup::empty()
      .with_setup(LoggingFilterSetup::new(move |_stream| Arc::new(BrittleFilter(events.clone()))))
  };
  for input in INPUTS {
    for (_, strategy) in strategies() {
      let events = events_until("PostStop", brittle, (input, PreRestart::Returns), strategy);
      assert_eq!(events, ["started", "PreRestart", "the logger panics", "PostStop"], "{input:?}");
    }
  }
}

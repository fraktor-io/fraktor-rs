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

//! A behavior that fails at an unstashed message, and then at `PreRestart` as
//! well, is restarted once (#3973).
//!
//! `RestartSupervisor` signals `PreRestart` past itself
//! (`Supervision.scala:320-333`), to a behavior that has no supervisor around
//! it (`StashBufferImpl.scala:204-212`), and only logs what the signal throws
//! (`Supervision.scala:348-352`). Pekko's `SupervisionSpec` and `StashSpec`
//! have no case for it.

use std::{panic::panic_any, sync::mpsc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{Error, LogEvent, Warning},
    supervision::ActorError,
  },
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  logging::LogLevel,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestError};

pub(crate) const BACKOFF: Duration = Duration::from_millis(100);
const LONG: Duration = Duration::from_secs(3600);

/// A message of another type than that of the behavior.
#[derive(Clone)]
pub(crate) struct Text(pub(crate) &'static str);

pub(crate) type Events = mpsc::Sender<String>;

pub(crate) fn tell(events: &Events, event: &str) {
  // Nobody listens any more as the system of a finished test closes.
  drop(events.send(event.to_owned()));
}

pub(crate) fn restart() -> SupervisorStrategy {
  SupervisorStrategy::restart().with_log_level(LogLevel::Warn).into()
}

/// Lets the behavior restart `limit` times.
pub(crate) fn limited(limit: u32) -> SupervisorStrategy {
  SupervisorStrategy::restart().with_limit(limit, LONG).with_log_level(LogLevel::Warn).into()
}

/// Its log shows the number of the failure, which counts the restarts.
pub(crate) fn backoff() -> SupervisorStrategy {
  let strategy = SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0).with_reset_backoff_after(LONG);
  strategy.with_log_level(LogLevel::Warn).into()
}

/// Fails at every message, and panics at `PreRestart`.
fn failing(events: Events) -> Behavior<&'static str> {
  Behaviors::try_receive_with_signal(
    |_ctx, message: &'static str| Err(ActorError::from(TestError::new(message))),
    move |_ctx, signal: &Signal| {
      if *signal == Signal::PreRestart {
        tell(&events, "PreRestart");
        panic_any(TestError::new("no cleanup"));
      }
      Ok(Behaviors::same())
    },
  )
}

/// Stashes each message but `ping`, and hands it to `inner`.
pub(crate) fn unstashing_into(events: Events, inner: Behavior<&'static str>) -> Behavior<&'static str> {
  Behaviors::with_stash(1, move |stash| {
    tell(&events, "started");
    let (events, inner) = (events.clone(), inner.clone());
    Behaviors::try_receive(move |ctx: &mut dyn ActorContext<&'static str>, message| {
      if message == "ping" {
        tell(&events, "pong");
        return Ok(Behaviors::same());
      }
      stash.stash(message);
      stash.try_unstash_all(ctx, inner.clone())
    })
  })
}

/// An actor, and what it, its supervisors and the logger do in turn.
pub(crate) struct Running<T: 'static> {
  _kit: ActorTestKit,
  time: ManualTime,
  actor: ActorRef<T>,
  events: mpsc::Receiver<String>,
}

impl<T: Clone + Send + 'static> Running<T> {
  pub(crate) fn start(name: &str, behavior: impl FnOnce(Events) -> Behavior<T>) -> Self {
    let (sender, events) = mpsc::channel();
    let kit = ActorTestKit::with_setup(name, ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let classic = kit.system().classic();
    let seen = sender.clone();
    let listener = classic.downgrade().function_ref("failures", move |_, message| {
      let error = message.downcast_ref::<Error>().and_then(LogEvent::message);
      let text = error.or_else(|| message.downcast_ref::<Warning>().and_then(LogEvent::message));
      if let Some(text) = text.filter(|text| text.contains("saw failure") || text.contains("during PreRestart")) {
        tell(&seen, text);
      }
    });
    for class in [EventClass::of::<Error>(), EventClass::of::<Warning>()] {
      assert!(classic.event_stream().subscribe(Some(listener.clone()), class), "the system publishes its log");
    }
    let actor = kit.spawn(behavior(sender));
    let running = Self { _kit: kit, time, actor, events };
    assert_eq!(running.after(Duration::ZERO), ["started"], "{name}");
    running
  }

  /// What happens while the clock moves by `amount`, in the order of the text.
  ///
  /// The order of the signal and the logs belongs to #3961.
  pub(crate) fn after(&self, amount: Duration) -> Vec<String> {
    self.time.time_passes(amount);
    self.time.time_passes(Duration::ZERO);
    let mut events: Vec<_> = self.events.try_iter().collect();
    events.sort();
    events
  }

  pub(crate) fn after_message(&self, message: T) -> Vec<String> {
    self.actor.tell(message);
    self.after(Duration::ZERO)
  }
}

#[test]
fn a_restart_after_a_failed_unstash_signals_and_starts_once_when_pre_restart_panics() {
  let running = Running::start("unstash-pre-restart-restart", |events| {
    unstashing_into(events.clone(), failing(events)).on_failure::<TestError>(restart())
  });
  assert_eq!(
    running.after_message("boom"),
    ["PreRestart", "Supervisor RestartSupervisor saw failure: boom", "failure during PreRestart", "started"]
  );
  assert_eq!(running.after_message("ping"), ["pong"]);
}

#[test]
fn a_backoff_after_a_failed_unstash_signals_and_starts_once_when_pre_restart_panics() {
  let running = Running::start("unstash-pre-restart-backoff", |events| {
    unstashing_into(events.clone(), failing(events)).on_failure::<TestError>(backoff())
  });
  for count in 1..=2 {
    let failure = format!("Supervisor RestartSupervisor saw failure [{count}]: boom");
    assert_eq!(running.after_message("boom"), ["PreRestart", failure.as_str(), "failure during PreRestart"]);
    assert_eq!(running.after(BACKOFF), ["started"], "failure {count}");
  }
  assert_eq!(running.after_message("ping"), ["pong"]);
}

#[test]
fn a_failed_unstash_uses_one_restart_of_the_limit_when_pre_restart_panics() {
  for limit in [1, 2] {
    let running = Running::start(&format!("unstash-pre-restart-limit-{limit}"), |events| {
      unstashing_into(events.clone(), failing(events)).on_failure::<TestError>(limited(limit))
    });
    for restart in 1..=limit {
      let starts = running.after_message("boom").into_iter().filter(|event| event == "started").count();
      assert_eq!(starts, 1, "restart {restart} of {limit}");
    }
    // `Supervision.scala:341` throws the failure past the limit on, so the actor stops.
    assert_eq!(running.after_message("boom"), Vec::<String>::new(), "the limit of {limit} is used up");
    assert_eq!(running.after_message("ping"), Vec::<String>::new(), "the actor has stopped");
  }
}

/// The failure of a behavior that is supervised inside an unstash has no layer
/// of that unstash yet, so the supervisor signals the behavior below itself
/// (`Supervision.scala:326-333`).
#[test]
fn a_supervisor_inside_an_unstash_signals_past_itself() {
  let running = Running::start("unstash-pre-restart-inside", |events| {
    unstashing_into(events.clone(), failing(events).on_failure::<TestError>(restart()))
  });
  assert_eq!(
    running.after_message("boom"),
    ["PreRestart", "Supervisor RestartSupervisor saw failure: boom", "failure during PreRestart"]
  );
}

/// An interceptor that changes the message type lies between the supervisor and
/// the behavior that failed.
#[test]
fn a_supervisor_signals_past_itself_across_message_types() {
  let running = Running::start("unstash-pre-restart-types", |events| {
    let inner = unstashing_into(events.clone(), failing(events));
    let transformed = inner.transform_messages(|message: Text| Some(message.0));
    Behaviors::supervise(transformed).on_failure::<TestError>(restart())
  });
  assert_eq!(
    running.after_message(Text("boom")),
    ["PreRestart", "Supervisor RestartSupervisor saw failure: boom", "failure during PreRestart", "started"]
  );
}

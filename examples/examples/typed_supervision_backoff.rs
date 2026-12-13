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

//! Restart a local actor with exponential backoff and observe it recover.
//! Keep jitter at zero so the first two retries have predictable minimum delays.
//!
//! Based on the supervision strategy in Pekko v2.0.0
//! `cluster-typed/src/test/scala/docs/org/apache/pekko/cluster/typed/SingletonCompileOnlySpec.scala`
//! (`#backoff`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_supervision_backoff`.

use std::{
  io::{self, Write},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, setup::ActorSystemSetup, LoggingSettings};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
};
use fraktor_examples::run_example;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

enum Command {
  CheckHealth(ActorRef<&'static str>),
  Fail,
}

#[derive(Debug)]
enum RestartEvent {
  Started(Instant),
  PreRestart(Instant),
}

fn health_responder(events: ActorRef<RestartEvent>) -> Behavior<Command> {
  Behaviors::setup(move |_| {
    events.tell(RestartEvent::Started(Instant::now()));
    let events = events.clone();
    Behaviors::try_receive_with_signal(
      |_, command| match command {
        | Command::CheckHealth(reply_to) => {
          reply_to.tell("ready");
          Ok(Behaviors::same())
        },
        | Command::Fail => Err(io::Error::other("service unavailable").into()),
      },
      move |_, signal| match signal {
        | Signal::PreRestart => {
          events.tell(RestartEvent::PreRestart(Instant::now()));
          Ok(Behaviors::same())
        },
        | _ => Ok(Behaviors::unhandled()),
      },
    )
  })
}

fn expect_restart_after(events: &TestProbe<RestartEvent>, delay: Duration) {
  let RestartEvent::PreRestart(failed_at) = events.receive_message() else {
    panic!("expected PreRestart after the failure");
  };
  let RestartEvent::Started(started_at) = events.receive_message() else {
    panic!("expected the actor to start again");
  };
  let elapsed = started_at.duration_since(failed_at);
  assert!(elapsed >= delay, "actor restarted after {elapsed:?}, before the backoff of {delay:?}");
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-supervision-backoff", setup);
  let events = kit.create_test_probe::<RestartEvent>();
  let settings = kit.test_kit_settings();
  let minimum = settings.dilated(Duration::from_millis(200));
  let maximum = settings.dilated(Duration::from_secs(1));
  let strategy = SupervisorStrategy::restart_with_backoff(minimum, maximum, 0.0)
    .with_reset_backoff_after(settings.dilated(Duration::from_secs(30)));
  let responder = kit.spawn_named(
    Behaviors::supervise(health_responder(events.actor_ref().clone())).on_failure::<io::Error>(strategy),
    "health-responder",
  );
  assert!(matches!(events.receive_message(), RestartEvent::Started(_)));

  responder.tell(Command::Fail);
  expect_restart_after(&events, minimum);
  writeln!(out, "backoff: restart 1 waited at least the initial delay")?;
  responder.tell(Command::Fail);
  expect_restart_after(&events, minimum * 2);
  writeln!(out, "backoff: restart 2 waited at least double the initial delay")?;

  let health = kit.create_test_probe::<&'static str>();
  responder.tell(Command::CheckHealth(health.actor_ref().clone()));
  writeln!(out, "backoff: service is {}", health.receive_message())?;
  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}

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

//! A system sets `pekko.loglevel` (default `INFO`) on its event stream when it
//! starts, as `LoggingBus.startDefaultLoggers` does (`event/Logging.scala`).
//! `LoggingReceive` logs only at levels the stream admits, so it shows the
//! level the system set (#1556).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error, Info, LogEvent, LogLevel, LoggingReceive, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Receive;
use fraktor_actor_kernel::kernel::event::EventLogLevel;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TIMEOUT: Duration = Duration::from_secs(3);
const QUIET: Duration = Duration::from_millis(300);

struct Accept;

impl Receive for Accept {
  fn is_defined_at(&self, _: &ActorContext<'_>, _: &Message) -> bool {
    true
  }

  fn apply(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

struct Logged {
  level: EventLogLevel,
  receive: Option<Box<dyn Receive>>,
}

impl Actor for Logged {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.receive = Some(LoggingReceive::apply_with_level(context, self.level, Box::new(Accept)));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.receive.as_mut().expect("pre_start installs the receive").receive(context, message);
    Ok(())
  }
}

/// Returns the log event `message` carries.
fn log_event(message: &Message) -> Option<&dyn LogEvent> {
  let error = message.downcast_ref::<Error>().map(|event| event as &dyn LogEvent);
  let warning = message.downcast_ref::<Warning>().map(|event| event as &dyn LogEvent);
  let info = message.downcast_ref::<Info>().map(|event| event as &dyn LogEvent);
  let debug = message.downcast_ref::<Debug>().map(|event| event as &dyn LogEvent);
  error.or(warning).or(info).or(debug)
}

/// Starts a system with `setup`, sends a message to an actor whose receive
/// logs at `level`, and returns a probe that sees only that line.
fn line_probe(setup: ActorSystemSetup, level: EventLogLevel) -> (ActorSystem, TestProbe) {
  let setup = setup.and(DebugSettings::defaults().with_receive(true));
  let mut system = ActorSystem::with_setup("defaultLogLevel", Arc::new(ChannelBoundary::new()), setup);
  let probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), level.event_class()));
  let actor = system.actor_of(Props::new(move || Logged { level, receive: None }));
  let source = actor.path().to_string();
  probe.ignore_msg(move |message| {
    !log_event(message).is_some_and(|event| {
      event.log_source() == source && event.message().is_some_and(|text| text.starts_with("received handled message"))
    })
  });
  actor.tell("hello", system.dead_letters());
  (system, probe)
}

fn assert_logged(setup: ActorSystemSetup, level: EventLogLevel) {
  let (_system, mut probe) = line_probe(setup, level);
  probe.fish_for_message(TIMEOUT, |_| true);
}

fn assert_not_logged(setup: ActorSystemSetup, level: EventLogLevel) {
  let (_system, mut probe) = line_probe(setup, level);
  probe.expect_no_message(TestTimeFactor::from_env().dilated(QUIET));
}

#[test]
fn a_system_starts_its_event_stream_at_the_default_log_level() {
  assert_logged(ActorSystemSetup::empty(), EventLogLevel::Info);
  assert_not_logged(ActorSystemSetup::empty(), EventLogLevel::Debug);
}

#[test]
fn a_system_starts_its_event_stream_at_the_configured_log_level() {
  assert_logged(
    ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Debug)),
    EventLogLevel::Debug,
  );
  assert_not_logged(
    ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Error)),
    EventLogLevel::Info,
  );
}

/// A receive logs at every level an event can have, and the actor handles the
/// message (`event/LoggingReceive.scala:87-106`).
#[test]
fn a_receive_logs_at_every_level_of_an_event() {
  for level in [EventLogLevel::Error, EventLogLevel::Warning, EventLogLevel::Info, EventLogLevel::Debug] {
    assert_logged(ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Debug)), level);
  }
}

/// `OFF` is a setting of the stream, and it admits no event
/// (`event/LoggingReceive.scala:89`).
#[test]
fn a_stream_at_off_admits_no_line_of_a_receive() {
  assert_not_logged(
    ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off)),
    EventLogLevel::Error,
  );
}

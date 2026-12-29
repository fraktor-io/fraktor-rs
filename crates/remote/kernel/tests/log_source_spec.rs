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

//! `LogSourceSpec.scala` (Pekko 2.0.0, 1 case).
//!
//! The system runs its real `RemoteActorRefProvider`. The transport listens at a fixed address and sends nothing,
//! because the case only looks at the log of a local actor.

extern crate fraktor_remote_testkit;

mod support {
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_host;
  mod test_time;

  pub(super) use test_host::{TestBoundary, TestSignals};
  pub(super) use test_time::TestTime;
}

mod remote_actor_ref_provider {
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod provider_host;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_transport;

  pub(super) use provider_host::ProviderHost;
  use test_transport::TestTransport;
}

use std::{
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    address::AddressDisplay,
    logging::{ActorLogClass, Info, LogEvent, LogLevel, LogPublisher, Mdc},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, DiagnosticActorLogging, Props,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::Clock;
use remote_actor_ref_provider::ProviderHost;
use support::TestBoundary;

/// Logs every text that it gets (`LogSourceSpec.scala:28-33`).
#[derive(Default)]
struct Reporter(Option<LogPublisher>);

impl Actor for Reporter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.0.get_or_insert_with(|| LogPublisher::for_actor(context)).log::<&str>(LogLevel::Info, text, &[]);
    }
    Ok(())
  }
}

/// A reporter whose log carries a diagnostic context.
struct DiagnosticReporter(LogPublisher);

impl Actor for DiagnosticReporter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.0.log::<&str>(LogLevel::Info, text, &[]);
    }
    Ok(())
  }
}

impl DiagnosticActorLogging for DiagnosticReporter {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.0
  }

  fn mdc(&mut self, _current_message: &Message) -> Mdc {
    Mdc::new()
  }
}

struct StoppedClock;

impl Clock for StoppedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

/// Has `reporter` log a text in `system`, and returns the event.
fn log_once(system: &mut ActorSystem, reporter: Props) -> Info {
  let reporter = system.actor_of_named(reporter, "reporter").expect("a free name");
  let (sender, infos) = mpsc::channel();
  let sniffer = system.function_ref("logSniffer", move |_, message| {
    if let Some(info) = message.downcast_ref::<Info>().filter(|info| info.message() == Some("hello")) {
      sender.send(info.clone()).expect("the test receives");
    }
  });
  assert!(system.event_stream().subscribe(Some(sniffer), EventClass::of::<Info>()));
  reporter.tell("hello", reporter.no_sender());
  system.run_until_idle();
  infos.try_recv().expect("the reporter logs")
}

fn system_with_remoting() -> ProviderHost {
  ProviderHost::start(true, ProviderHost::settings(false), true).expect("the transport binds")
}

// Log events: should include host and port for local LogSource
/// `LogSourceSpec.scala:55-61`.
#[test]
fn should_include_host_and_port_for_local_log_source() {
  let mut host = system_with_remoting();
  let info = log_once(&mut host.system, Props::new(Reporter::default));
  let provider = host.provider();
  let default_address = AddressDisplay::new(provider.default_address().expect("the transport listens")).to_string();
  assert!(default_address.ends_with("@127.0.0.1:25520"), "{default_address}");
  assert!(info.log_source().contains(&default_address), "{}", info.log_source());
  assert_eq!(info.actor_log_class(), Some(ActorLogClass::of::<Reporter>()));
}

/// Both logs of an actor, with and without remoting. Only `Logging(context.system, this)` adds the default address
/// (`Logging.scala:339-347`). `Logging(this)` of `DiagnosticActorLogging` does not (`Logging.scala:655-659`).
#[test]
fn every_kind_of_log_names_its_actor_as_in_pekko() {
  let mut host = system_with_remoting();
  let source = log_once(&mut host.system, Props::new(Reporter::default)).log_source().to_owned();
  assert_eq!(source, "fraktor://own@127.0.0.1:25520/user/reporter");
  let mut host = system_with_remoting();
  let source = log_once(&mut host.system, Props::diagnostic(DiagnosticReporter)).log_source().to_owned();
  assert_eq!(source, "fraktor://own/user/reporter");

  for reporter in [Props::new(Reporter::default), Props::diagnostic(DiagnosticReporter)] {
    let boundary = Arc::new(TestBoundary::threadless());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(StoppedClock)));
    let mut system = ActorSystem::try_with_setup("own", boundary, setup).expect("a local system");
    assert_eq!(log_once(&mut system, reporter).log_source(), "fraktor://own/user/reporter");
  }
}

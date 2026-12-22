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

//! `LoggingReceive` records the diagnostic context the actor's logger holds
//! when the message is logged, as `LoggingReceive.isDefinedAt` reads
//! `a.log.mdc` (`event/LoggingReceive.scala`), not the context the actor
//! gave when the message arrived (#1514).

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  Debug, LogEvent, LogLevel, LogPublisher, LoggingReceive, Mdc, MdcValue,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::DiagnosticActorLogging;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Receive;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TIMEOUT: Duration = Duration::from_secs(3);

/// What the actor does to its logger's context before it hands the message
/// to its logged receive.
#[derive(Clone, Copy)]
enum Change {
  Keep,
  Replace,
  Clear,
  ReplaceOnClone,
}

struct Accept;

impl Receive for Accept {
  fn is_defined_at(&self, _: &ActorContext<'_>, _: &Message) -> bool {
    true
  }

  fn apply(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

struct RequestActor {
  log: LogPublisher,
  change: Change,
  receive: Option<Box<dyn Receive>>,
}

impl Actor for RequestActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.receive = Some(LoggingReceive::apply(context, Box::new(Accept)));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match self.change {
      | Change::Keep => {},
      | Change::Replace => self.log.set_mdc(Some(&request("B"))),
      | Change::Clear => self.log.clear_mdc(),
      | Change::ReplaceOnClone => self.log.clone().set_mdc(Some(&request("B"))),
    }
    self.receive.as_mut().expect("pre_start installs the receive").receive(context, message);
    Ok(())
  }
}

impl DiagnosticActorLogging for RequestActor {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }

  fn mdc(&mut self, _: &Message) -> Mdc {
    request("A")
  }
}

fn request(id: &str) -> Mdc {
  Mdc::from([("request".to_owned(), MdcValue::from(id))])
}

/// Sends one message to an actor that makes `change` and returns the
/// context of the `LoggingReceive` Debug.
fn logged_mdc(change: Change) -> Mdc {
  let settings = DebugSettings::defaults().with_receive(true);
  let mut system = ActorSystem::with_setup(
    "loggingReceiveMdc",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().and(settings),
  );
  system.event_stream().set_log_level(LogLevel::Debug);
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let actor = system.actor_of(Props::diagnostic(move |log| RequestActor { log, change, receive: None }));
  let source = actor.path().to_string();
  actor.tell("hello", system.dead_letters());
  probe.fish_for_specific_message(TIMEOUT, |message| {
    message
      .downcast_ref::<Debug>()
      .filter(|event| {
        event.log_source() == source && event.message().is_some_and(|text| text.starts_with("received handled message"))
      })
      .map(|event| event.mdc().clone())
  })
}

#[test]
fn logging_receive_records_the_context_as_the_actor_left_it() {
  assert_eq!(logged_mdc(Change::Keep), request("A"));
  assert_eq!(logged_mdc(Change::Replace), request("B"));
  assert_eq!(logged_mdc(Change::Clear), Mdc::new());
}

#[test]
fn a_clone_of_the_logger_does_not_change_what_logging_receive_records() {
  assert_eq!(logged_mdc(Change::ReplaceOnClone), request("A"));
}

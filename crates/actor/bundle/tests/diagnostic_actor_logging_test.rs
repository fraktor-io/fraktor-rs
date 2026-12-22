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

// Mirrors `org.apache.pekko.actor.DiagnosticActorLogging` (`Actor.scala:372-384`,
// Pekko v2.0.0): `aroundReceive` installs `mdc(msg)` on the actor's `log`
// before the behaviour runs and clears it in a `finally`. LoggerSpec's Ticket
// 3671 sets a new MDC on every message, so it cannot tell whether the MDC is
// cleared; these cases pin the lifetime around it (#700).

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{LogEvent, LogLevel, LogPublisher, Mdc, MdcValue, Warning};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DiagnosticActorLogging, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct Recorder {
  log: LogPublisher,
  delivery: u32,
}

impl Recorder {
  fn props() -> Props {
    Props::diagnostic(|log| Recorder { log, delivery: 0 })
  }

  fn warn(&self, text: &str) {
    self.log.log::<&str>(LogLevel::Warning, text, &[]);
  }
}

impl Actor for Recorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>().copied() {
      | Some("push") => context.push_behavior(|context, _message| {
        context.pop_behavior();
        Ok(())
      }),
      | Some("boom") => panic!("boom"),
      | Some(text) => self.warn(text),
      | None => {},
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.warn("post_stop");
    Ok(())
  }
}

impl DiagnosticActorLogging for Recorder {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }

  fn mdc(&mut self, _current_message: &Message) -> Mdc {
    self.delivery += 1;
    Mdc::from([(String::from("delivery"), MdcValue::from(self.delivery))])
  }
}

fn observe_warnings(spec: &mut FraktorSpec) {
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(spec.test_actor()), EventClass::of::<Warning>()));
}

fn expect_warning(spec: &mut FraktorSpec, text: &str, delivery: Option<u32>) -> Warning {
  let warning = spec.expect_msg_type::<Warning>();
  let expected: Mdc =
    delivery.map(|delivery| (String::from("delivery"), MdcValue::from(delivery))).into_iter().collect();
  assert_eq!((warning.message().expect("the event carries a message"), warning.mdc()), (text, &expected));
  warning
}

fn start(spec: &mut FraktorSpec) -> ActorRef {
  observe_warnings(spec);
  let actor = spec.system_mut().actor_of(Recorder::props());
  spec.system_mut().run_until_idle();
  actor
}

#[test]
fn the_log_source_is_the_actor_path() {
  let mut spec = FraktorSpec::new("DiagnosticSource");
  let actor = start(&mut spec);
  actor.tell("hello", spec.system().dead_letters());
  let warning = expect_warning(&mut spec, "hello", Some(1));
  assert_eq!(warning.log_source(), actor.path().to_string());
  spec.terminate();
}

#[test]
fn a_pushed_behaviour_runs_inside_the_mdc_of_its_message() {
  let mut spec = FraktorSpec::new("DiagnosticPushed");
  let actor = start(&mut spec);
  let sender = spec.system().dead_letters();
  actor.tell("push", sender.clone());
  actor.tell("frame", sender.clone());
  actor.tell("after", sender);
  expect_warning(&mut spec, "after", Some(3));
  spec.terminate();
}

#[test]
fn a_log_outside_a_delivery_carries_an_empty_mdc() {
  let mut spec = FraktorSpec::new("DiagnosticPostStop");
  let actor = start(&mut spec);
  actor.tell("hello", spec.system().dead_letters());
  expect_warning(&mut spec, "hello", Some(1));
  spec.system_mut().stop(&actor);
  expect_warning(&mut spec, "post_stop", None);
  spec.terminate();
}

#[test]
fn a_failed_delivery_still_clears_the_mdc() {
  let mut spec = FraktorSpec::new("DiagnosticFailure");
  let actor = start(&mut spec);
  actor.tell("boom", spec.system().dead_letters());
  expect_warning(&mut spec, "post_stop", None);
  spec.terminate();
}

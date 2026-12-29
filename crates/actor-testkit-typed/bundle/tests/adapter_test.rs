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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/AdapterTest.java`.
//!
//! - No case sends `Classic2` its supervision commands (`supervise-stop`,
//!   `supervise-resume`, `supervise-restart`), so the port leaves them, their
//!   strategy, and `ThrowIt1` and `ThrowIt2` out, as the port of `AdapterSpec`
//!   does.
//! - `context.stop` panics where the original throws
//!   `IllegalArgumentException`, so `stop_self_will_cause_error` checks the
//!   text of the panic instead of the class.
//! - `SchedulerAdapter` is a private type, so `should_convert_scheduler`
//!   checks it by the scheduler that comes back out of it.

use std::{
  convert::Infallible,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef, logging::LogLevel, supervision::ActorError, Actor,
    ActorContext as ClassicActorContext, PoisonPill, Props as ClassicProps, Terminated as ClassicTerminated,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{
    classic::{ClassicActorContextOps, ClassicActorRefOps, ClassicActorSystemOps},
    scheduler::TypedSchedulerOps,
    typed::{TypedActorContextOps, TypedActorRefOps},
    ClassicSchedulerOps, PropsAdapter,
  },
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  props::Props,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

const STARTS_CLASSIC_CHILDREN: &str = "a running typed actor starts classic children";

/// `ThrowIt3` (`AdapterTest.java:137`).
#[derive(Clone, Copy)]
struct ThrowIt3;

/// `Ping` (`AdapterTest.java:121-127`).
#[derive(Clone)]
struct Ping {
  reply_to: ActorRef<&'static str>,
}

/// `Typed2Msg` (`AdapterTest.java:118-129`).
#[derive(Clone)]
enum Typed2Msg {
  Ping(Ping),
  StopIt,
}

impl From<Ping> for Typed2Msg {
  fn from(ping: Ping) -> Self {
    Self::Ping(ping)
  }
}

/// The text of the failure that `stop-self` catches.
#[derive(Clone)]
struct StopSelfFailure(String);

/// `Classic1` (`AdapterTest.java:40-52`).
struct Classic1;

impl Actor for Classic1 {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      let sender = context.sender();
      context.tell(&sender, "pong");
    } else if let Some(throw_it) = message.downcast_ref::<ThrowIt3>() {
      panic_any(*throw_it);
    }
    Ok(())
  }
}

fn classic1() -> ClassicProps {
  ClassicProps::new(|| Classic1)
}

/// The actor of `Props.empty()`.
struct ClassicEmpty;

impl Actor for ClassicEmpty {
  fn receive(&mut self, _: &mut ClassicActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn classic_empty() -> ClassicProps {
  ClassicProps::new(|| ClassicEmpty)
}

fn self_classic(context: &dyn ActorContext<&'static str>) -> ClassicActorRef {
  context.self_ref().to_classic().expect("a typed actor of a running system has a classic reference")
}

/// The text of the panic that `context.stop(self)` raises.
fn stop_self(context: &mut dyn ActorContext<&'static str>) -> Option<StopSelfFailure> {
  let own = context.self_ref();
  let thrown = catch_unwind(AssertUnwindSafe(|| context.stop(&own))).err()?;
  Some(StopSelfFailure(thrown.downcast_ref::<String>().cloned().unwrap_or_default()))
}

/// `Typed1` (`AdapterTest.java:54-116`).
fn typed1(reference: ClassicActorRef, probe: ClassicActorRef) -> Behavior<&'static str> {
  let on_signal_probe = probe.clone();
  Behaviors::receive_with_signal(
    move |context, message: &'static str| {
      match message {
        | "send" => reference.tell("ping", self_classic(context)),
        | "pong" => probe.tell("ok", probe.no_sender()),
        | "actorOf" => {
          let child = context.actor_of(classic1()).expect(STARTS_CLASSIC_CHILDREN);
          child.tell("ping", self_classic(context));
        },
        | "watch" => context.watch(&reference.to_typed::<Infallible>()),
        | "supervise-restart" => {
          // restart is the default, otherwise an intermediate is required
          let child = context.actor_of(classic1()).expect(STARTS_CLASSIC_CHILDREN);
          context.watch(&child.to_typed::<Infallible>());
          child.tell(ThrowIt3, self_classic(context));
          child.tell("ping", self_classic(context));
        },
        | "stop-child" => {
          let child = context.actor_of(classic1()).expect(STARTS_CLASSIC_CHILDREN).to_typed::<Infallible>();
          context.watch(&child);
          context.stop(&child);
        },
        | "stop-self" => {
          if let Some(failure) = stop_self(context) {
            probe.tell(failure, probe.no_sender());
          }
        },
        | _ => return Behaviors::unhandled(),
      }
      Behaviors::same()
    },
    move |_, signal| match signal {
      // Pekko's `ChildFailed` is a `Terminated`.
      | Signal::Terminated(_) | Signal::ChildFailed(_) => {
        on_signal_probe.tell("terminated", on_signal_probe.no_sender());
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

/// `Classic2` (`AdapterTest.java:144-231`).
struct Classic2 {
  reference: ActorRef<Ping>,
  probe: ClassicActorRef,
}

impl Actor for Classic2 {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ClassicTerminated>() {
      context.tell(&self.probe, "terminated");
      return Ok(());
    }
    let ping = Ping { reply_to: context.self_ref().to_typed() };
    match message.downcast_ref::<&'static str>() {
      | Some(&"send") => self.reference.tell(ping),
      | Some(&"pong") => context.tell(&self.probe, "ok"),
      | Some(&"spawn") => context.spawn_anonymous(typed2(), &Props::empty()).tell(Typed2Msg::Ping(ping)),
      | Some(&"actorOf-props") => {
        // this is how Cluster Sharding can be used
        let child = context.actor_of(typed2_props(), "typed2").expect("a classic actor starts its children");
        child.tell(Typed2Msg::Ping(ping), child.no_sender());
      },
      | Some(&"watch") => context.watch_typed(&self.reference),
      | Some(&"stop-child") => {
        let child = context.spawn_anonymous(typed2(), &Props::empty());
        context.watch_typed(&child);
        context.stop_typed(&child);
      },
      | _ => {},
    }
    Ok(())
  }
}

fn classic2(reference: ActorRef<Ping>, probe: ClassicActorRef) -> ClassicProps {
  ClassicProps::new(move || Classic2 { reference: reference.clone(), probe: probe.clone() })
}

/// `typed2` (`AdapterTest.java:233-248`).
fn typed2() -> Behavior<Typed2Msg> {
  Behaviors::receive(|_, message| match message {
    | Typed2Msg::Ping(ping) => {
      ping.reply_to.tell("pong");
      Behaviors::same()
    },
    | Typed2Msg::StopIt => Behaviors::stopped(),
  })
}

/// `typed2Props` (`AdapterTest.java:250-252`).
fn typed2_props() -> ClassicProps {
  PropsAdapter::props(typed2(), &Props::empty())
}

/// The system of the original and one probe on it.
struct Fixture {
  spec: FraktorSpec,
  probe: TestProbe,
}

impl Fixture {
  fn new() -> Self {
    // The original passes this name too.
    let mut spec = FraktorSpec::new("ActorSelectionTest");
    let probe = TestProbe::new(spec.system_mut());
    Self { spec, probe }
  }

  /// Starts a `Typed1` for `reference`.
  fn spawn_typed1(&mut self, reference: ClassicActorRef) -> ActorRef<&'static str> {
    let behavior = typed1(reference, self.probe.ref_handle());
    self.spec.system_mut().spawn_anonymous(behavior, &Props::empty())
  }

  /// Starts a `Typed1` beside a classic actor that it does not use.
  fn spawn_typed1_with_empty(&mut self) -> ActorRef<&'static str> {
    let ignore = self.spec.system_mut().actor_of(classic_empty());
    self.spawn_typed1(ignore)
  }

  /// Starts a `Classic2` for `reference` and sends it `command`.
  fn tell_classic2(&mut self, reference: ActorRef<Ping>, command: &'static str) {
    let classic_ref = self.spec.system_mut().actor_of(classic2(reference, self.probe.ref_handle()));
    classic_ref.tell(command, classic_ref.no_sender());
  }

  /// Starts a `Classic2` for an actor that ignores everything, and sends it
  /// `command`.
  fn tell_classic2_with_ignore(&mut self, command: &'static str) {
    let ignore = self.spec.system_mut().spawn_anonymous(Behaviors::ignore(), &Props::empty());
    self.tell_classic2(ignore, command);
  }

  fn expect_and_terminate(mut self, expected: &'static str) {
    self.probe.expect_msg(expected);
    self.spec.terminate();
  }
}

// `shouldSendMessageFromTypedToClassic` (`AdapterTest.java:260-268`)
#[test]
fn should_send_message_from_typed_to_classic() {
  let mut fixture = Fixture::new();
  let classic_ref = fixture.spec.system_mut().actor_of(classic1());
  fixture.spawn_typed1(classic_ref).tell("send");
  fixture.expect_and_terminate("ok");
}

// `shouldSendMessageFromClassicToTyped` (`AdapterTest.java:270-277`)
#[test]
fn should_send_message_from_classic_to_typed() {
  let mut fixture = Fixture::new();
  let typed_ref = fixture.spec.system_mut().spawn_anonymous(typed2(), &Props::empty()).narrow::<Ping>();
  fixture.tell_classic2(typed_ref, "send");
  fixture.expect_and_terminate("ok");
}

// `shouldSpawnTypedChildFromClassicParent` (`AdapterTest.java:279-286`)
#[test]
fn should_spawn_typed_child_from_classic_parent() {
  let mut fixture = Fixture::new();
  fixture.tell_classic2_with_ignore("spawn");
  fixture.expect_and_terminate("ok");
}

// `shouldActorOfTypedChildViaPropsFromClassicParent` (`AdapterTest.java:288-295`)
#[test]
fn should_actor_of_typed_child_via_props_from_classic_parent() {
  let mut fixture = Fixture::new();
  fixture.tell_classic2_with_ignore("actorOf-props");
  fixture.expect_and_terminate("ok");
}

// `shouldActorOfClassicChildFromTypedParent` (`AdapterTest.java:297-305`)
#[test]
fn should_actor_of_classic_child_from_typed_parent() {
  let mut fixture = Fixture::new();
  fixture.spawn_typed1_with_empty().tell("actorOf");
  fixture.expect_and_terminate("ok");
}

// `shouldWatchTypedFromClassic` (`AdapterTest.java:307-317`)
#[test]
fn should_watch_typed_from_classic() {
  let mut fixture = Fixture::new();
  let typed_ref = fixture.spec.system_mut().spawn_anonymous(typed2(), &Props::empty());
  fixture.tell_classic2(typed_ref.narrow::<Ping>(), "watch");
  typed_ref.tell(Typed2Msg::StopIt);
  fixture.expect_and_terminate("terminated");
}

// `shouldWatchClassicFromTyped` (`AdapterTest.java:319-330`)
#[test]
fn should_watch_classic_from_typed() {
  let mut fixture = Fixture::new();
  let classic_ref = fixture.spec.system_mut().actor_of(classic1());
  fixture.spawn_typed1(classic_ref.clone()).tell("watch");
  classic_ref.tell(PoisonPill, classic_ref.no_sender());
  fixture.expect_and_terminate("terminated");
}

// `shouldSuperviseClassicChildAsRestartFromTypedParent` (`AdapterTest.java:332-350`)
#[test]
fn should_supervise_classic_child_as_restart_from_typed_parent() {
  let mut fixture = Fixture::new();
  let typed_ref = fixture.spawn_typed1_with_empty();

  // suppress the logging with stack trace (the listener of `FraktorSpec`
  // reads the event stream itself and prints the failure all the same)
  fixture.spec.system().event_stream().set_log_level(LogLevel::Off);
  typed_ref.tell("supervise-restart");
  fixture.probe.expect_msg("ok");

  let wait = fixture.spec.test_kit_settings().dilated(Duration::from_millis(100));
  fixture.probe.expect_no_message(wait); // no pong
  fixture.spec.terminate();
}

// `shouldStopTypedChildFromClassicParent` (`AdapterTest.java:352-359`)
#[test]
fn should_stop_typed_child_from_classic_parent() {
  let mut fixture = Fixture::new();
  fixture.tell_classic2_with_ignore("stop-child");
  fixture.expect_and_terminate("terminated");
}

// `shouldStopClassicChildFromTypedParent` (`AdapterTest.java:361-369`)
#[test]
fn should_stop_classic_child_from_typed_parent() {
  let mut fixture = Fixture::new();
  fixture.spawn_typed1_with_empty().tell("stop-child");
  fixture.expect_and_terminate("terminated");
}

// `stopSelfWillCauseError` (`AdapterTest.java:371-379`)
#[test]
fn stop_self_will_cause_error() {
  let mut fixture = Fixture::new();
  fixture.spawn_typed1_with_empty().tell("stop-self");
  let StopSelfFailure(text) = fixture.probe.expect_msg_type();
  assert!(
    text
      .starts_with("Only direct children of an actor can be stopped through the actor context, but you tried to stop"),
    "{text}"
  );
  fixture.spec.terminate();
}

// `shouldConvertScheduler` (`AdapterTest.java:381-387`)
#[test]
fn should_convert_scheduler() {
  let mut spec = FraktorSpec::new("ActorSelectionTest");
  let typed_scheduler = spec.system().scheduler().to_typed();
  let classic_scheduler = TypedSchedulerOps::to_classic(typed_scheduler.as_ref());
  assert!(Arc::ptr_eq(&spec.system().scheduler(), &classic_scheduler));
  spec.terminate();
}

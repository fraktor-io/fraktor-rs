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

//! `pekko.actor.debug.autoreceive` logs a `Terminated` as it arrives, before a
//! `watch_with` message replaces it, as `ActorCell.autoReceiveMessage` logs
//! before `receivedTerminated` (`actor/ActorCell.scala:587-593`). A message a
//! timer carries is logged once it is unwrapped (`actor/Timers.scala:54-56`),
//! and the `/user` guardian, an actor in Pekko, logs what it receives itself.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
const TIMEOUT: Duration = Duration::from_secs(3);

struct Target;

impl Actor for Target {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Watcher {
  target: ActorRef,
  report: ActorRef,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch_with(&self.target, "gone")?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"gone") {
      context.tell(&self.report, "gone");
    };
    Ok(())
  }
}

fn autoreceive_system(name: &str) -> (ActorSystem, TestProbe) {
  let settings = DebugSettings::defaults().with_autoreceive(true);
  let mut system =
    ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().and(settings));
  system.event_stream().set_log_level(LogLevel::Debug);
  let probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  (system, probe)
}

fn expect_auto_received(probe: &mut TestProbe, source: &str, prefix: &str) {
  let expected = format!("received AutoReceiveMessage Envelope({prefix}");
  probe.fish_for_message(TIMEOUT, |message| {
    message.downcast_ref::<Debug>().is_some_and(|event| {
      event.log_source() == source && event.message().is_some_and(|text| text.starts_with(&expected))
    })
  });
}

#[test]
fn a_terminated_replaced_by_a_watch_with_message_is_logged_as_auto_received() {
  let settings = DebugSettings::defaults().with_autoreceive(true);
  let mut system =
    ActorSystem::with_setup("autoreceive", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().and(settings));
  system.event_stream().set_log_level(LogLevel::Debug);
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let target = system.actor_of(Props::new(|| Target));
  let report = probe.ref_handle();
  let watcher = system.actor_of(Props::new({
    let target = target.clone();
    move || Watcher { target: target.clone(), report: report.clone() }
  }));
  let source = watcher.path().to_string();

  system.stop(&target);
  probe.fish_for_message(TIMEOUT, |message| {
    message.downcast_ref::<Debug>().is_some_and(|event| {
      event.log_source() == source
        && event.message().is_some_and(|text| text.starts_with("received AutoReceiveMessage Envelope("))
    })
  });
  probe.fish_for_message(TIMEOUT, |message| message.downcast_ref::<&str>() == Some(&"gone"));
}

struct Resender {
  target: ActorRef,
  resent: bool,
}

impl Actor for Resender {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() && !self.resent {
      self.resent = true;
      context.timers().start_single_timer("again", message, Duration::from_millis(10))?;
    };
    Ok(())
  }
}

#[test]
fn a_terminated_a_timer_carries_is_logged_as_auto_received() {
  let (mut system, mut probe) = autoreceive_system("autoreceiveTimer");
  let target = system.actor_of(Props::new(|| Target));
  let resender = system.actor_of(Props::new({
    let target = target.clone();
    move || Resender { target: target.clone(), resent: false }
  }));
  let source = resender.path().to_string();

  system.stop(&target);
  expect_auto_received(&mut probe, &source, "");
  expect_auto_received(&mut probe, &source, "");
}

#[test]
fn the_user_guardian_logs_an_identify_as_auto_received() {
  let (system, mut probe) = autoreceive_system("autoreceiveGuardian");
  let user = system.resolve_actor_ref(&system.dead_letters().path().parent().with_child("user"));
  let source = user.path().to_string();

  user.tell(Identify::new(7_i32), probe.ref_handle());
  expect_auto_received(&mut probe, &source, "Identify(7)");
  probe.fish_for_message(TIMEOUT, |message| message.is::<ActorIdentity>());
}

#[test]
fn the_user_guardian_logs_a_watched_childs_terminated_as_auto_received() {
  let (mut system, mut probe) = autoreceive_system("autoreceiveGuardianWatch");
  let user = system.resolve_actor_ref(&system.dead_letters().path().parent().with_child("user"));
  let source = user.path().to_string();
  let child = system.actor_of(Props::new(|| Target));

  system.watch(&user, &child);
  system.stop(&child);
  expect_auto_received(&mut probe, &source, &format!("Terminated({child}"));
}

#[test]
fn a_subscriber_resolves_the_logging_actor_as_alive() {
  let (mut system, mut probe) = autoreceive_system("autoreceiveResolve");
  let actor = system.actor_of(Props::new(|| Target));
  let source = actor.path().to_string();
  let resolved = Arc::new(Mutex::new(Vec::new()));
  let weak = system.downgrade();
  let receiver = system.function_ref("resolveOnLog", {
    let resolved = Arc::clone(&resolved);
    let actor = actor.clone();
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        if event.log_source() == source
          && event.message().is_some_and(|text| text.starts_with("received AutoReceiveMessage"))
        {
          resolved.lock().unwrap().push(weak.resolve_actor_ref(&actor.path()) == actor);
        }
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(receiver), EventClass::of::<Debug>()));

  actor.tell(Identify::new(1_i32), probe.ref_handle());
  probe.fish_for_message(TIMEOUT, |message| message.is::<ActorIdentity>());
  assert_eq!(*resolved.lock().unwrap(), vec![true]);
}

/// Returns a function reference that panics on every `Debug` whose source is
/// `source`, as a synchronously called subscriber that fails would.
fn failing_debug_subscriber(system: &mut ActorSystem, source: String) -> ActorRef {
  system.function_ref("failingDebugSubscriber", move |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message.downcast_ref::<Debug>().is_some_and(|event| event.log_source() == source),
      "the Debug subscriber fails"
    );
  })
}

/// Pekko's `ActorCell.publish` drops what the event stream throws
/// (ActorCell.scala:747-750), so a synchronously called `Debug` subscriber
/// that fails on the `received AutoReceiveMessage` record fails neither the
/// actor nor the system: the actor answers each `Identify` (#1515).
#[test]
fn a_failing_debug_subscriber_fails_neither_the_auto_receiving_actor_nor_the_system() {
  let settings = DebugSettings::defaults().with_autoreceive(true);
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "autoreceiveFailingSubscriber",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().and(settings),
    Arc::new(UnwindCatcher),
  );
  system.event_stream().set_log_level(LogLevel::Debug);
  let mut probe = TestProbe::new(&mut system);
  let actor = system.actor_of(Props::new(|| Target));
  let failing = failing_debug_subscriber(&mut system, actor.path().to_string());
  assert!(system.event_stream().subscribe(Some(failing), EventClass::of::<Debug>()));

  for id in [1_i32, 2] {
    actor.tell(Identify::new(id), probe.ref_handle());
    let answer = probe.fish_for_message(TIMEOUT, |message| message.is::<ActorIdentity>());
    let identity = answer.downcast_ref::<ActorIdentity>().expect("an ActorIdentity");
    assert_eq!(identity.actor_ref(), Some(&actor), "Identify({id})");
  }
}

/// A panic payload whose own `Drop` panics.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
  fn drop(&mut self) {
    panic!("the payload's drop fails");
  }
}

/// The failure of a `Debug` subscriber is dropped with its payload, so a
/// payload whose `Drop` panics fails neither the actor nor the system either
/// (#1515).
#[test]
fn a_debug_subscriber_failure_whose_payload_panics_on_drop_fails_neither_the_actor_nor_the_system() {
  let settings = DebugSettings::defaults().with_autoreceive(true);
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "autoreceivePanickingPayload",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().and(settings),
    Arc::new(UnwindCatcher),
  );
  system.event_stream().set_log_level(LogLevel::Debug);
  let mut probe = TestProbe::new(&mut system);
  let actor = system.actor_of(Props::new(|| Target));
  let source = actor.path().to_string();
  let failing = system.function_ref("payloadPanicsOnDrop", move |_: Option<&ActorRef>, message: Message| {
    if message.downcast_ref::<Debug>().is_some_and(|event| event.log_source() == source) {
      panic::panic_any(PanicsOnDrop);
    }
  });
  assert!(system.event_stream().subscribe(Some(failing), EventClass::of::<Debug>()));

  for id in [1_i32, 2] {
    actor.tell(Identify::new(id), probe.ref_handle());
    let answer = probe.fish_for_message(TIMEOUT, |message| message.is::<ActorIdentity>());
    assert_eq!(
      answer.downcast_ref::<ActorIdentity>().and_then(ActorIdentity::actor_ref),
      Some(&actor),
      "Identify({id})"
    );
  }
}

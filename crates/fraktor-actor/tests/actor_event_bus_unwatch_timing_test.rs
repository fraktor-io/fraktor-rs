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

//! The watch timing of `ActorEventBus` on a partial `unsubscribe` (#1641),
//! as Apache Pekko v2.0.0 `ManagedActorClassification` and
//! `ActorClassificationUnsubscriber` behave (`EventBus.scala:366-383`,
//! `:427-430`, `ActorClassificationUnsubscriber.scala:55-61`), observed by
//! running the original (`docs/design/issue-1641-actor-event-bus-unwatch-timing.md`).

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{Debug as LoggingDebug, LogEvent};
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Actor, ActorContext, PoisonPill, Props};
use fraktor_actor_kernel::kernel::event::{ActorEventBus, EventClass};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::implicit_sender::ImplicitSender;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct ForwardActor {
  target: ActorRef,
}

impl Actor for ForwardActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    context.tell(&self.target, message);
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Notification {
  reference: ActorRef,
  payload: i32,
}

fn spawn_forwarder(spec: &mut FraktorSpec, target: ActorRef) -> ActorRef {
  spec.system_mut().actor_of(Props::new(move || ForwardActor { target: target.clone() }))
}

fn new_bus(spec: &FraktorSpec) -> ActorEventBus<Notification> {
  ActorEventBus::new(
    spec.system().downgrade(),
    spec.system().event_stream(),
    "ActorEventBusUnwatchTimingSpec",
    true,
    |event: &Notification| event.reference.clone(),
  )
}

// Pekko v2.0.0 `EventBus.scala:366-383,427-430` + `ActorClassificationUnsubscriber.scala:55-61`:
// `dissociate(monitored, monitor)` sends `Unregister(monitor, seqNr)` on every removed pair,
// and `ActorClassificationUnsubscriber` immediately calls `context.unwatch(actor)` and publishes
// `"unregistered watch of <actor> in <bus>"` even while other subscriptions remain.
#[test]
fn partial_unsubscribe_emits_unregistered_watch_debug_immediately_as_in_pekko() {
  let mut spec = FraktorSpec::new("ActorEventBusUnwatchDebugRedSpec");
  let mut bus = new_bus(&spec);
  let dead_letters = spec.system().dead_letters();
  let a1 = spawn_forwarder(&mut spec, dead_letters.clone());
  let a2 = spawn_forwarder(&mut spec, dead_letters);
  let test_actor = spec.test_actor();
  let subs = spawn_forwarder(&mut spec, test_actor);

  let mut debug_probe = TestProbe::new(spec.system_mut());
  let _ = spec.system().event_stream().subscribe(Some(debug_probe.ref_handle()), EventClass::of::<LoggingDebug>());

  assert!(bus.subscribe(subs.clone(), a1.clone()));
  assert!(bus.subscribe(subs.clone(), a2));

  // Unsubscribe only from `a1`; `subs` is still subscribed to `a2`.
  assert!(bus.unsubscribe(&subs, &a1));

  let expected = format!("unregistered watch of {} in {}", subs.path(), bus.name());
  let found = debug_probe.fish_for_message(Duration::from_millis(500), |message| {
    message.downcast_ref::<LoggingDebug>().is_some_and(|event| event.message() == Some(expected.as_str()))
  });
  assert!(found.downcast_ref::<LoggingDebug>().is_some(), "expected {expected:?} right after partial unsubscribe");

  spec.terminate();
}

// Pekko v2.0.0 `EventBus.scala:379` + `ActorClassificationUnsubscriber.scala:59` +
// `DeathWatch.scala:70-76`:
// Because `ActorClassificationUnsubscriber` unwatches `subs` upon `unsubscribe(subs, a1)`
// (`watching -= a` without refcounting), stopping `subs` afterwards delivers no `Terminated`
// to the unsubscriber. Consequently, `(a2, subs)` remains in `mappings`:
// 1. `bus.publish(Notification { reference: a2, .. })` sends to the stopped `subs`,
//    producing a `DeadLetter` whose recipient is `subs`.
// 2. `bus.unsubscribe(&subs, &a2)` still returns `true`.
//
// The bus runs its termination callback after the `Terminated` notices of the stopped actor,
// so the `Terminated` of `subs` alone does not show that the callback has run. A control
// subscriber that stays watched is stopped afterwards, and the test waits for the debug event
// its callback reports; the executor handles one stopped actor at a time, so by then the
// callback for `subs` has run too, and a bus that still watched `subs` would have dropped
// `(a2, subs)`.
#[test]
fn termination_after_partial_unsubscribe_leaves_remaining_subscription_and_dead_letters_as_in_pekko() {
  let mut spec = FraktorSpec::new("ActorEventBusUnwatchDeadLetterRedSpec");
  let mut bus = new_bus(&spec);
  let dead_letters = spec.system().dead_letters();
  let a1 = spawn_forwarder(&mut spec, dead_letters.clone());
  let a2 = spawn_forwarder(&mut spec, dead_letters);
  let test_actor = spec.test_actor();
  let subs = spawn_forwarder(&mut spec, test_actor);
  let control_target = spec.system().dead_letters();
  let control = spawn_forwarder(&mut spec, control_target);

  let mut dead_letter_probe = TestProbe::new(spec.system_mut());
  let _ = spec.system().event_stream().subscribe(Some(dead_letter_probe.ref_handle()), EventClass::of::<DeadLetter>());
  let mut debug_probe = TestProbe::new(spec.system_mut());
  let _ = spec.system().event_stream().subscribe(Some(debug_probe.ref_handle()), EventClass::of::<LoggingDebug>());

  assert!(bus.subscribe(subs.clone(), a1.clone()));
  assert!(bus.subscribe(subs.clone(), a2.clone()));
  assert!(bus.subscribe(control.clone(), a1.clone()));

  // Partial unsubscribe: Pekko unwatches `subs` here; fraktor keeps watching `subs`.
  assert!(bus.unsubscribe(&subs, &a1));

  // Stop `subs` and wait for termination.
  spec.test_kit_mut().watch(&subs);
  let sender = ImplicitSender::self_actor_ref(&spec);
  subs.tell(PoisonPill, sender);
  spec.test_kit_mut().expect_msg_terminated(Duration::from_secs(3));

  // Stop the control subscriber, which the bus still watches, and wait for its callback.
  spec.test_kit_mut().watch(&control);
  control.tell(PoisonPill, ImplicitSender::self_actor_ref(&spec));
  spec.test_kit_mut().expect_msg_terminated(Duration::from_secs(3));
  let control_detached = format!("actor {} has terminated, unsubscribing it from {}", control.path(), bus.name());
  let subs_detached = format!("actor {} has terminated, unsubscribing it from {}", subs.path(), bus.name());
  let detached = debug_probe.fish_for_message(Duration::from_secs(3), |message| {
    message.downcast_ref::<LoggingDebug>().is_some_and(|event| {
      assert_ne!(
        event.message(),
        Some(subs_detached.as_str()),
        "the bus no longer watches `subs` after the partial unsubscribe"
      );
      event.message() == Some(control_detached.as_str())
    })
  });
  assert!(detached.downcast_ref::<LoggingDebug>().is_some(), "expected {control_detached:?}");

  // Publish on the remaining classifier `a2`.
  let event = Notification { reference: a2.clone(), payload: 42 };
  bus.publish(&event);

  // Observable difference 1: Pekko still has `(a2, subs)` so `unsubscribe(&subs, &a2)` returns `true`.
  assert!(
    bus.unsubscribe(&subs, &a2),
    "in Pekko v2.0.0, `(a2, subs)` remains subscribed after termination following partial unsubscribe"
  );

  // Observable difference 2: `publish` delivered to the stopped `subs`, yielding a `DeadLetter`.
  let dl = dead_letter_probe.fish_for_message(Duration::from_millis(500), |message| {
    message.downcast_ref::<DeadLetter>().is_some_and(|d| d.recipient() == &subs)
  });
  assert!(dl.downcast_ref::<DeadLetter>().is_some(), "expected DeadLetter for stopped subscriber {subs:?}");

  spec.terminate();
}

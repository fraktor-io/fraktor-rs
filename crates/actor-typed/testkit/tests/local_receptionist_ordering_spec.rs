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

//! The order and the replies of the local receptionist's commands around
//! its watches, as Pekko v2.0.0 runs them.
//!
//! Each role has its own watch (`LocalReceptionist.scala:185-193,224-231`),
//! the last Deregister ends the service watch and cancels its queued notice
//! (`:195-206`, `DeathWatch.scala:68-76`), and each termination message
//! removes only its own role (`:239-253`).

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behaviors, Signal},
  internal::receptionist::LocalReceptionist,
  receptionist::{Deregistered, Listing, Receptionist, Registered, ServiceKey},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::TestInbox};

fn drive(kit: &ActorTestKit) {
  kit.system().classic().downgrade().run_until_idle();
}

fn listing_recipient(kit: &ActorTestKit) -> (ActorRef<Listing>, TestInbox<Listing>) {
  let inbox = TestInbox::new();
  let forward_to = inbox.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive_message(move |listing| {
    forward_to.tell(listing);
    Behaviors::same()
  }));
  (actor, inbox)
}

// The last Deregister unwatches the service (LocalReceptionist.scala:195-206), so
// the actor can subscribe; Register then meets the subscriber watch (DeathWatch.scala:126-131).
#[test]
fn last_deregister_allows_the_same_actor_to_subscribe() {
  let mut kit = ActorTestKit::new("SwitchAfterDeregister");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let (actor, listings) = listing_recipient(&kit);
  let removed = TestInbox::new();
  let key = ServiceKey::new("a");

  receptionist.tell(Receptionist::register(&key, actor.clone()));
  receptionist.tell(Receptionist::deregister_with_reply(&key, actor.clone(), removed.actor_ref().clone()));
  receptionist.tell(Receptionist::subscribe(&key, actor.clone()));
  drive(&kit);
  assert_eq!(removed.receive_all(), [Deregistered::new(&key, actor.clone())]);
  assert_eq!(listings.receive_all(), [Listing::new(&key, [])]);

  let other = kit.spawn(Behaviors::ignore());
  receptionist.tell(Receptionist::register(&key, other.clone()));
  drive(&kit);
  assert_eq!(listings.receive_all(), [Listing::new(&key, [other])]);

  receptionist.tell(Receptionist::deregister_with_reply(&key, actor.clone(), removed.actor_ref().clone()));
  drive(&kit);
  assert!(removed.receive_all().is_empty());
  let terminations = kit.create_test_probe::<()>();
  receptionist.tell(Receptionist::register(&key, actor));
  terminations.expect_terminated(&receptionist);
  drive(&kit);
  assert!(listings.receive_all().is_empty());
  kit.shutdown_test_kit();
}

// A service left under another key keeps the watch (LocalReceptionist.scala:196-203).
#[test]
fn partial_deregister_keeps_service_watch() {
  let mut kit = ActorTestKit::new("SwitchWithRegistration");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let (actor, listings) = listing_recipient(&kit);
  let a = ServiceKey::new("a");
  let b = ServiceKey::new("b");
  let query = TestInbox::new();

  receptionist.tell(Receptionist::register(&a, actor.clone()));
  receptionist.tell(Receptionist::register(&b, actor.clone()));
  receptionist.tell(Receptionist::deregister(&a, actor.clone()));
  receptionist.tell(Receptionist::find(&b, query.actor_ref().clone()));
  drive(&kit);
  assert_eq!(query.receive_all(), [Listing::new(&b, [actor.clone()])]);

  let terminations = kit.create_test_probe::<()>();
  receptionist.tell(Receptionist::subscribe(&a, actor));
  terminations.expect_terminated(&receptionist);
  drive(&kit);
  assert!(listings.receive_all().is_empty());
  kit.shutdown_test_kit();
}

// Deregister replies and publishes while the actor provides any service, also for a
// key it is not under (LocalReceptionist.scala:195-218).
#[test]
fn deregister_replies_only_while_a_registration_exists() {
  let mut kit = ActorTestKit::new("DeregisterMissingKeys");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let actor = kit.spawn(Behaviors::ignore());
  let (subscriber, listings) = listing_recipient(&kit);
  let replies = TestInbox::new();
  let a = ServiceKey::<Listing>::new("a");
  let b = ServiceKey::<Listing>::new("b");
  let c = ServiceKey::<Listing>::new("c");
  for key in [&a, &b, &c] {
    receptionist.tell(Receptionist::subscribe(key, subscriber.clone()));
  }
  receptionist.tell(Receptionist::register(&a, actor.clone()));
  receptionist.tell(Receptionist::register(&b, actor.clone()));
  drive(&kit);
  assert_eq!(listings.receive_all().len(), 5);

  for (key, replies_expected) in [(&c, true), (&a, true), (&a, true), (&b, true), (&b, false)] {
    receptionist.tell(Receptionist::deregister_with_reply(key, actor.clone(), replies.actor_ref().clone()));
    drive(&kit);
    let reply = replies_expected.then(|| Deregistered::new(key, actor.clone()));
    let listing = replies_expected.then(|| Listing::new(key, []));
    assert_eq!(replies.receive_all(), reply.into_iter().collect::<Vec<_>>());
    assert_eq!(listings.receive_all(), listing.into_iter().collect::<Vec<_>>());
  }
  kit.shutdown_test_kit();
}

// The last Deregister cancels the queued service notice (DeathWatch.scala:68-76), and a
// later RegisteredActorTerminated finds no service (LocalReceptionist.scala:239-246).
#[test]
fn deregister_before_queued_service_termination_publishes_once() {
  let mut kit = ActorTestKit::new("DeregisterBeforeNotice");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let key = ServiceKey::<Listing>::new("a");
  let (subscriber, listings) = listing_recipient(&kit);
  let (late_subscriber, late_listings) = listing_recipient(&kit);
  let before = TestInbox::new();
  let after = TestInbox::new();
  let deregistered = TestInbox::new();
  let reception = receptionist.clone();
  let before_notice = before.actor_ref().clone();
  let reply_to = deregistered.actor_ref().clone();
  let service_key = key.clone();
  let service = kit.spawn(Behaviors::receive_signal(move |ctx, signal| {
    if matches!(signal, Signal::PostStop) {
      reception.tell(Receptionist::find(&service_key, before_notice.clone()));
      reception.tell(Receptionist::subscribe(&service_key, subscriber.clone()));
      reception.tell(Receptionist::deregister_with_reply(&service_key, ctx.self_ref(), reply_to.clone()));
    }
    Behaviors::same()
  }));
  receptionist.tell(Receptionist::register(&key, service.clone()));
  drive(&kit);
  kit.stop(&service);
  drive(&kit);
  assert_eq!(before.receive_all(), [Listing::new(&key, [service.clone()])]);
  assert_eq!(deregistered.receive_all(), [Deregistered::new(&key, service.clone())]);
  assert_eq!(listings.receive_all(), [Listing::new(&key, [service.clone()]), Listing::new(&key, [])]);

  receptionist.tell(Receptionist::deregister_with_reply(&key, service, deregistered.actor_ref().clone()));
  receptionist.tell(Receptionist::find(&key, after.actor_ref().clone()));
  receptionist.tell(Receptionist::subscribe(&key, late_subscriber));
  drive(&kit);
  assert!(deregistered.receive_all().is_empty());
  assert!(listings.receive_all().is_empty());
  assert_eq!(after.receive_all(), [Listing::new(&key, [])]);
  assert_eq!(late_listings.receive_all(), [Listing::new(&key, [])]);
  kit.shutdown_test_kit();
}

// SubscriberTerminated removes the subscriber from every key without a listing
// (LocalReceptionist.scala:248-253).
#[test]
fn subscriber_termination_removes_subscriptions_silently() {
  let mut kit = ActorTestKit::new("SubscriberTermination");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let (stopped, initial) = listing_recipient(&kit);
  let (remaining, listings) = listing_recipient(&kit);
  let dead_letters = kit.create_dead_letter_probe();
  let a = ServiceKey::<Listing>::new("a");
  let b = ServiceKey::<Listing>::new("b");
  for key in [&a, &b] {
    receptionist.tell(Receptionist::subscribe(key, stopped.clone()));
    receptionist.tell(Receptionist::subscribe(key, remaining.clone()));
  }
  drive(&kit);
  let empty = [Listing::new(&a, []), Listing::new(&b, [])];
  assert_eq!(initial.receive_all(), empty);
  assert_eq!(listings.receive_all(), empty);

  kit.stop(&stopped);
  drive(&kit);
  assert!(listings.receive_all().is_empty());
  let service = kit.spawn(Behaviors::ignore());
  for key in [&a, &b] {
    receptionist.tell(Receptionist::register(key, service.clone()));
  }
  drive(&kit);
  assert_eq!(listings.receive_all(), [Listing::new(&a, [service.clone()]), Listing::new(&b, [service])]);
  dead_letters.expect_no_message();
  kit.shutdown_test_kit();
}

// A second role of the same kind adds no watch; each command still replies once
// (LocalReceptionist.scala:185-193,224-231).
#[test]
fn duplicate_register_and_subscribe_reply_once_per_command() {
  let mut kit = ActorTestKit::new("DuplicateReceptionistCommands");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let (subscriber, listings) = listing_recipient(&kit);
  let registrations = TestInbox::new();
  let service = kit.spawn(Behaviors::ignore());
  let key = ServiceKey::<Listing>::new("a");
  for _ in 0..2 {
    receptionist.tell(Receptionist::subscribe(&key, subscriber.clone()));
  }
  drive(&kit);
  assert_eq!(listings.receive_all(), [Listing::new(&key, []), Listing::new(&key, [])]);

  for _ in 0..2 {
    receptionist.tell(Receptionist::register_with_reply(&key, service.clone(), registrations.actor_ref().clone()));
  }
  drive(&kit);
  assert_eq!(
    registrations.receive_all(),
    [Registered::new(&key, service.clone()), Registered::new(&key, service.clone())]
  );
  assert_eq!(listings.receive_all(), [Listing::new(&key, [service.clone()]), Listing::new(&key, [service.clone()])]);

  kit.stop(&service);
  drive(&kit);
  assert_eq!(listings.receive_all(), [Listing::new(&key, [])]);
  let deregistered = TestInbox::new();
  receptionist.tell(Receptionist::deregister_with_reply(&key, service, deregistered.actor_ref().clone()));
  drive(&kit);
  assert!(deregistered.receive_all().is_empty());
  assert!(listings.receive_all().is_empty());
  kit.shutdown_test_kit();
}

// The subscriber registers itself in PostStop. The death notice (a system message) has
// removed the subscriber watch, so the Register watches the stopped actor anew and passes.
// The new notice is dropped behind the queued SubscriberTerminated (DeathWatch.scala:82-94,
// 118-120), so the service stays listed. Pekko v2.0.0 does the same when its death notice
// comes first; when the Register comes first, the watch conflict stops the receptionist.
#[test]
fn a_subscriber_that_registers_after_its_death_notice_stays_listed() {
  let mut kit = ActorTestKit::new("RegisterBeforeSubscriberNotice");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let key = ServiceKey::new("a");
  let registered = TestInbox::new();
  let before = TestInbox::new();
  let append_registration = receptionist.clone();
  let service_key = key.clone();
  let reply_to = registered.actor_ref().clone();
  let find_reply = before.actor_ref().clone();
  let subscriber = kit.spawn(Behaviors::receive_signal(move |ctx, signal| {
    if matches!(signal, Signal::PostStop) {
      append_registration.tell(Receptionist::register_with_reply(&service_key, ctx.self_ref(), reply_to.clone()));
      append_registration.tell(Receptionist::find(&service_key, find_reply.clone()));
    }
    Behaviors::same()
  }));
  receptionist.tell(Receptionist::subscribe(&key, subscriber.clone()));
  drive(&kit);

  kit.stop(&subscriber);
  drive(&kit);
  assert_eq!(registered.receive_all(), [Registered::new(&key, subscriber.clone())]);
  assert_eq!(before.receive_all(), [Listing::new(&key, [subscriber.clone()])]);
  let after = TestInbox::new();
  receptionist.tell(Receptionist::find(&key, after.actor_ref().clone()));
  drive(&kit);
  assert_eq!(after.receive_all(), [Listing::new(&key, [subscriber])], "the stopped service stays listed");
  kit.shutdown_test_kit();
}

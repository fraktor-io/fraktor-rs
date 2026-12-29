// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! LocalReceptionistSpec and LocalReceptionistBehaviorSpec from Pekko v2.0.0.

use std::{slice, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  internal::receptionist::LocalReceptionist,
  receptionist::{Listing, Receptionist, Registered, ServiceKey},
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
  test_probe::TestProbe,
};

fn service_a() -> ServiceKey<()> {
  ServiceKey::new("service-a")
}

fn service_b() -> ServiceKey<()> {
  ServiceKey::new("service-b")
}

fn stoppable() -> Behavior<()> {
  Behaviors::receive_message(|()| Behaviors::stopped())
}

fn expect_listing(probe: &TestProbe<Listing>, key: &ServiceKey<()>, services: &[ActorRef<()>]) {
  probe.expect_message(Listing::new(key, services.iter().cloned()));
}

#[test]
fn listing_constructors_and_equality_use_set_semantics() {
  let mut kit = ActorTestKit::new("ListingSets");
  let a = kit.spawn(stoppable());
  let b = kit.spawn(stoppable());
  let key = service_a();
  let listing = Listing::with_reachability(&key, [a.clone(), a.clone()], [a.clone(), b.clone(), a.clone()], false);

  assert_eq!(listing.service_instances(&key), core::slice::from_ref(&a));
  assert_eq!(listing.all_service_instances(&key), [a.clone(), b.clone()]);
  assert_eq!(listing, Listing::with_reachability(&key, [a.clone()], [b.clone(), a.clone()], false));
  assert_ne!(listing, Listing::with_reachability(&key, [b.clone()], [a.clone(), b], false));
  assert_eq!(Listing::new(&key, [a.clone(), a.clone()]), Listing::new(&key, [a]));
  kit.shutdown_test_kit();
}

#[test]
fn unregister_services_when_they_terminate() {
  let mut kit = ActorTestKit::new("UnregisterServicesWhenTheyTerminate");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let registrations = kit.create_test_probe::<Registered>();
  let listings = kit.create_test_probe::<Listing>();
  let a = kit.spawn(stoppable());
  let b = kit.spawn(stoppable());
  let both = kit.spawn(stoppable());
  for (key, service) in [(service_a(), &a), (service_b(), &b), (service_a(), &both), (service_b(), &both)] {
    receptionist.tell(Receptionist::register_with_reply(&key, service.clone(), registrations.actor_ref().clone()));
    registrations.expect_message(Registered::new(&key, service.clone()));
  }
  receptionist.tell(Receptionist::find(&service_a(), listings.actor_ref().clone()));
  expect_listing(&listings, &service_a(), &[a.clone(), both.clone()]);
  receptionist.tell(Receptionist::find(&service_b(), listings.actor_ref().clone()));
  expect_listing(&listings, &service_b(), &[b.clone(), both.clone()]);

  both.tell(());
  listings.await_assert_default(|| {
    receptionist.tell(Receptionist::find(&service_a(), listings.actor_ref().clone()));
    expect_listing(&listings, &service_a(), slice::from_ref(&a));
    receptionist.tell(Receptionist::find(&service_b(), listings.actor_ref().clone()));
    expect_listing(&listings, &service_b(), slice::from_ref(&b));
  });
  kit.shutdown_test_kit();
}

#[test]
fn unregister_programmatically() {
  let mut kit = ActorTestKit::new("UnregisterProgrammatically");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let subscriber = kit.create_test_probe::<Listing>();
  let service = kit.create_test_probe::<()>();
  let key = service_a();
  receptionist.tell(Receptionist::subscribe(&key, subscriber.actor_ref().clone()));
  expect_listing(&subscriber, &key, &[]);
  receptionist.tell(Receptionist::register(&key, service.actor_ref().clone()));
  expect_listing(&subscriber, &key, slice::from_ref(service.actor_ref()));
  receptionist.tell(Receptionist::deregister(&key, service.actor_ref().clone()));
  expect_listing(&subscriber, &key, &[]);
  kit.shutdown_test_kit();
}

// A local receptionist must "unregister per service key, not service actor".
#[test]
fn unregister_per_service_key() {
  let mut kit = ActorTestKit::new("UnregisterPerServiceKey");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let subscriber = kit.create_test_probe::<Listing>();
  let service = kit.create_test_probe::<()>();
  for key in [service_a(), service_b()] {
    receptionist.tell(Receptionist::subscribe(&key, subscriber.actor_ref().clone()));
    expect_listing(&subscriber, &key, &[]);
  }
  for key in [service_a(), service_b()] {
    receptionist.tell(Receptionist::register(&key, service.actor_ref().clone()));
    expect_listing(&subscriber, &key, slice::from_ref(service.actor_ref()));
  }
  receptionist.tell(Receptionist::deregister(&service_a(), service.actor_ref().clone()));
  expect_listing(&subscriber, &service_a(), &[]);
  receptionist.tell(Receptionist::find(&service_b(), subscriber.actor_ref().clone()));
  expect_listing(&subscriber, &service_b(), slice::from_ref(service.actor_ref()));
  kit.shutdown_test_kit();
}

#[test]
fn unregister_and_re_register_same_service_actor() {
  let mut kit = ActorTestKit::new("UnregisterAndReregister");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let subscriber = kit.create_test_probe::<Listing>();
  let service = kit.create_test_probe::<()>();
  let key = service_a();

  receptionist.tell(Receptionist::subscribe(&key, subscriber.actor_ref().clone()));
  expect_listing(&subscriber, &key, &[]);
  receptionist.tell(Receptionist::register(&key, service.actor_ref().clone()));
  expect_listing(&subscriber, &key, slice::from_ref(service.actor_ref()));
  receptionist.tell(Receptionist::deregister(&key, service.actor_ref().clone()));
  expect_listing(&subscriber, &key, &[]);
  receptionist.tell(Receptionist::register(&key, service.actor_ref().clone()));
  expect_listing(&subscriber, &key, slice::from_ref(service.actor_ref()));
  kit.shutdown_test_kit();
}

#[test]
fn support_subscribing_to_service_changes() {
  let mut kit = ActorTestKit::new("SubscribeToServiceChanges");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let registrations = kit.create_test_probe::<Registered>();
  let subscriber = kit.create_test_probe::<Listing>();
  let a = kit.spawn(stoppable());
  let b = kit.spawn(stoppable());
  let key = service_a();
  receptionist.tell(Receptionist::subscribe(&key, subscriber.actor_ref().clone()));
  expect_listing(&subscriber, &key, &[]);
  receptionist.tell(Receptionist::register_with_reply(&key, a.clone(), registrations.actor_ref().clone()));
  registrations.expect_message(Registered::new(&key, a.clone()));
  expect_listing(&subscriber, &key, slice::from_ref(&a));
  receptionist.tell(Receptionist::register_with_reply(&key, b.clone(), registrations.actor_ref().clone()));
  registrations.expect_message(Registered::new(&key, b.clone()));
  expect_listing(&subscriber, &key, &[a.clone(), b.clone()]);

  a.tell(());
  expect_listing(&subscriber, &key, slice::from_ref(&b));
  b.tell(());
  expect_listing(&subscriber, &key, &[]);
  kit.shutdown_test_kit();
}

#[test]
fn support_subscribing_to_different_services_with_the_same_subscriber() {
  let mut kit = ActorTestKit::new("OneSubscriberForDifferentServices");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let subscriber = kit.create_test_probe::<Listing>();
  let key_b = ServiceKey::<String>::new("service-b");
  receptionist.tell(Receptionist::subscribe(&service_a(), subscriber.actor_ref().clone()));
  receptionist.tell(Receptionist::subscribe(&key_b, subscriber.actor_ref().clone()));
  expect_listing(&subscriber, &service_a(), &[]);
  subscriber.expect_message(Listing::new(&key_b, []));

  let a = kit.create_test_probe::<()>();
  let b = kit.create_test_probe::<String>();
  receptionist.tell(Receptionist::register(&service_a(), a.actor_ref().clone()));
  expect_listing(&subscriber, &service_a(), slice::from_ref(a.actor_ref()));
  receptionist.tell(Receptionist::register(&key_b, b.actor_ref().clone()));
  subscriber.expect_message(Listing::new(&key_b, [b.actor_ref().clone()]));
  kit.shutdown_test_kit();
}

#[test]
fn work_with_ask() {
  let mut kit = ActorTestKit::new("ReceptionistAsk");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let service = kit.spawn(stoppable());
  let result = kit.create_test_probe::<Registered>();
  let expected = Registered::new(&service_a(), service.clone());
  let result_ref = result.actor_ref().clone();
  let ask_timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  kit.spawn(Behaviors::setup(move |ctx| {
    let service = service.clone();
    ctx.ask(
      &receptionist,
      ask_timeout,
      move |reply_to| Receptionist::register_with_reply(&service_a(), service, reply_to),
      move |answer| answer.expect("registration acknowledgment"),
    );
    let result_ref = result_ref.clone();
    Behaviors::receive_message(move |registered: Registered| {
      result_ref.tell(registered);
      Behaviors::stopped()
    })
  }));
  result.expect_message(expected);
  kit.shutdown_test_kit();
}

#[test]
fn be_present_in_the_system() {
  let mut kit = ActorTestKit::new("ReceptionistInTheSystem");
  let probe = kit.create_test_probe::<Listing>();
  let key = service_a();
  let reply_to = probe.actor_ref().clone();
  let service = kit.spawn(Behaviors::setup(move |ctx| {
    ctx.system().receptionist().tell(Receptionist::find(&service_a(), reply_to.clone()));
    stoppable()
  }));
  let listing = probe.receive_message();
  assert!(listing.is_for_key(&key));
  assert!(listing.service_instances(&key).is_empty());
  kit.system().receptionist().tell(Receptionist::register(&key, service.clone()));
  kit.system().receptionist().tell(Receptionist::find(&key, probe.actor_ref().clone()));
  expect_listing(&probe, &key, &[service]);
  kit.shutdown_test_kit();
}

// A local receptionist must "not conflict with the ClusterClient receptionist default name".
#[test]
fn leave_the_cluster_client_system_actor_name_available() {
  let mut kit = ActorTestKit::new("ClusterClientReceptionistName");
  let receptionist = kit.system().receptionist();
  let cluster_client = kit.system().system_actor_of(Behaviors::ignore::<()>(), "receptionist").unwrap();
  assert_ne!(receptionist.path(), cluster_client.path());
  kit.shutdown_test_kit();
}

#[test]
fn register_a_service() {
  let mut kit = BehaviorTestKit::new(LocalReceptionist::behavior());
  let service = TestInbox::new();
  let reply = TestInbox::<Registered>::new();
  let query = TestInbox::<Listing>::new();
  let key = service_a();

  kit.run(Receptionist::register_with_reply(&key, service.actor_ref().clone(), reply.actor_ref().clone()));
  let _watch = kit.retrieve_effect();
  reply.expect_message(Registered::new(&key, service.actor_ref().clone()));
  kit.run(Receptionist::find(&key, query.actor_ref().clone()));
  assert!(kit.retrieve_all_effects().is_empty());
  query.expect_message(Listing::new(&key, [service.actor_ref().clone()]));
  assert!(!service.has_messages() && !reply.has_messages() && !query.has_messages());
}

#[test]
fn register_two_services() {
  let mut kit = BehaviorTestKit::new(LocalReceptionist::behavior());
  let a = TestInbox::<()>::named("a");
  let b = TestInbox::<String>::named("b");
  let reply = TestInbox::<Registered>::new();
  let query = TestInbox::<Listing>::new();
  let key_a = service_a();
  let key_b = ServiceKey::new("service-b");

  kit.run(Receptionist::register_with_reply(&key_a, a.actor_ref().clone(), reply.actor_ref().clone()));
  reply.expect_message(Registered::new(&key_a, a.actor_ref().clone()));
  kit.run(Receptionist::register_with_reply(&key_b, b.actor_ref().clone(), reply.actor_ref().clone()));
  reply.expect_message(Registered::new(&key_b, b.actor_ref().clone()));
  kit.run(Receptionist::find(&key_a, query.actor_ref().clone()));
  query.expect_message(Listing::new(&key_a, [a.actor_ref().clone()]));
  kit.run(Receptionist::find(&key_b, query.actor_ref().clone()));
  query.expect_message(Listing::new(&key_b, [b.actor_ref().clone()]));
  assert!(!a.has_messages() && !b.has_messages() && !reply.has_messages() && !query.has_messages());
}

#[test]
fn register_two_services_with_the_same_key() {
  let mut kit = BehaviorTestKit::new(LocalReceptionist::behavior());
  let a = TestInbox::named("a");
  let b = TestInbox::named("b");
  let reply = TestInbox::<Registered>::new();
  let query = TestInbox::<Listing>::new();
  let key = service_a();

  for service in [&a, &b] {
    kit.run(Receptionist::register_with_reply(&key, service.actor_ref().clone(), reply.actor_ref().clone()));
    reply.expect_message(Registered::new(&key, service.actor_ref().clone()));
  }
  kit.run(Receptionist::find(&key, query.actor_ref().clone()));
  query.expect_message(Listing::new(&key, [a.actor_ref().clone(), b.actor_ref().clone()]));
  kit.run(Receptionist::find(&service_b(), query.actor_ref().clone()));
  query.expect_message(Listing::new(&service_b(), []));
  assert!(!a.has_messages() && !b.has_messages() && !reply.has_messages() && !query.has_messages());
}

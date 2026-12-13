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

//! One actor as both a service and a subscriber of the local receptionist.
//!
//! The receptionist watches each role with its own termination message
//! (`LocalReceptionist.scala:187-188,225-226`), so the second role fails it
//! in `checkWatchingSame` (`DeathWatch.scala:126-131`). The expectations are
//! what Pekko v2.0.0 does when the same six scenarios run against it, one new
//! system per scenario: the failing command gets no reply, the receptionist
//! stops and is not restarted, later commands go to dead letters, and the
//! system keeps running.

use std::any::type_name;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel as KernelLogLevel;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  internal::receptionist::LocalReceptionist,
  receptionist::{Listing, Receptionist, ReceptionistCommand, Registered, ServiceKey},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};

#[derive(Clone, Copy)]
enum Order {
  RegisterThenSubscribe,
  SubscribeThenRegister,
}

#[derive(Clone, Copy)]
enum Subscription {
  SameKey,
  OtherKey,
}

#[derive(Clone, Copy)]
enum Target {
  Spawned,
  System,
}

fn service_a() -> ServiceKey<Listing> {
  ServiceKey::new("service-a")
}

fn service_b() -> ServiceKey<Listing> {
  ServiceKey::new("service-b")
}

fn ignoring() -> Behavior<Listing> {
  Behaviors::receive_message(|_: Listing| Behaviors::same())
}

fn failure_text(previous: &str, requested: &str, dual: &ActorRef<Listing>) -> String {
  format!("termination message was not overwritten from [Some({previous}({dual:?}))] to [Some({requested}({dual:?}))]")
}

/// The receptionist under test, one other subscriber and one earlier service
/// of `service-a`, in a new system.
struct Scene {
  kit: ActorTestKit,
  receptionist: ActorRef<ReceptionistCommand>,
  terminations: TestProbe<()>,
  other_subscriber: TestProbe<Listing>,
  pre_service: ActorRef<Listing>,
}

impl Scene {
  fn new(name: &str, target: Target) -> Self {
    let kit = ActorTestKit::new(name);
    kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);
    let receptionist = match target {
      | Target::Spawned => kit.spawn(LocalReceptionist::behavior()),
      | Target::System => kit.system().receptionist(),
    };
    let terminations = kit.create_test_probe::<()>();
    let other_subscriber = kit.create_test_probe::<Listing>();
    receptionist.tell(Receptionist::subscribe(&service_a(), other_subscriber.actor_ref().clone()));
    other_subscriber.expect_message(Listing::new(&service_a(), []));
    let pre_service = kit.spawn(ignoring());
    let pre_reply = kit.create_test_probe::<Registered>();
    receptionist.tell(Receptionist::register_with_reply(
      &service_a(),
      pre_service.clone(),
      pre_reply.actor_ref().clone(),
    ));
    pre_reply.expect_message(Registered::new(&service_a(), pre_service.clone()));
    other_subscriber.expect_message(Listing::new(&service_a(), [pre_service.clone()]));
    Self { kit, receptionist, terminations, other_subscriber, pre_service }
  }

  /// Gives one actor both roles in `order`, and expects the second command
  /// to fail the receptionist with no reply of its own.
  fn take_both_roles(&self, order: Order, subscription: Subscription) {
    let dual: TestProbe<Listing> = self.kit.create_test_probe();
    let dual_ref = dual.actor_ref().clone();
    let dual_reply = self.kit.create_test_probe::<Registered>();
    let subscribed_key = match subscription {
      | Subscription::SameKey => service_a(),
      | Subscription::OtherKey => service_b(),
    };
    let register = || {
      self.receptionist.tell(Receptionist::register_with_reply(
        &service_a(),
        dual_ref.clone(),
        dual_reply.actor_ref().clone(),
      ))
    };
    let subscribe = || self.receptionist.tell(Receptionist::subscribe(&subscribed_key, dual_ref.clone()));
    let stops = |send: &dyn Fn()| {
      send();
      self.terminations.expect_terminated(&self.receptionist);
    };
    match order {
      | Order::RegisterThenSubscribe => {
        register();
        dual_reply.expect_message(Registered::new(&service_a(), dual_ref.clone()));
        self.other_subscriber.expect_message(Listing::new(&service_a(), [self.pre_service.clone(), dual_ref.clone()]));
        LoggingTestKit::error(failure_text("RegisteredActorTerminated", "SubscriberTerminated", &dual_ref))
          .expect(self.kit.system(), || stops(&subscribe));
      },
      | Order::SubscribeThenRegister => {
        subscribe();
        let listed = match subscription {
          | Subscription::SameKey => vec![self.pre_service.clone()],
          | Subscription::OtherKey => Vec::new(),
        };
        dual.expect_message(Listing::new(&subscribed_key, listed));
        LoggingTestKit::debug("Actor was registered: ServiceKey[").expect(self.kit.system(), || {
          LoggingTestKit::error(failure_text("SubscriberTerminated", "RegisteredActorTerminated", &dual_ref))
            .expect(self.kit.system(), || stops(&register));
        });
      },
    }
    dual.expect_no_message();
    dual_reply.expect_no_message();
    self.other_subscriber.expect_no_message();
  }

  /// Expects a Find, a Subscribe and a Register after the failure to reach
  /// dead letters, each logged once, and none of them to be answered.
  fn expect_later_commands_in_dead_letters(&self) {
    let dead_letters = self.kit.create_dead_letter_probe();
    let late_find = self.kit.create_test_probe::<Listing>();
    let late_subscriber = self.kit.create_test_probe::<Listing>();
    let late_service = self.kit.spawn(ignoring());
    let late_reply = self.kit.create_test_probe::<Registered>();
    LoggingTestKit::dead_letters()
      .with_message_contains(format!("Message [{}]", type_name::<ReceptionistCommand>()))
      .with_occurrences(3)
      .expect(self.kit.system(), || {
        self.receptionist.tell(Receptionist::find(&service_a(), late_find.actor_ref().clone()));
        self.receptionist.tell(Receptionist::subscribe(&service_a(), late_subscriber.actor_ref().clone()));
        self.receptionist.tell(Receptionist::register_with_reply(
          &service_b(),
          late_service.clone(),
          late_reply.actor_ref().clone(),
        ));
      });
    let receptionist = self.receptionist.classic_ref().expect("a runtime receptionist");
    for _ in 0..3 {
      assert_eq!(dead_letters.receive_message().recipient(), &receptionist);
    }
    dead_letters.expect_no_message();
    late_find.expect_no_message();
    late_subscriber.expect_no_message();
    late_reply.expect_no_message();
    self.other_subscriber.expect_no_message();
  }

  fn expect_the_system_running(mut self, target: Target) {
    if let Target::System = target {
      assert_eq!(self.kit.system().receptionist(), self.receptionist, "the system keeps the stopped receptionist");
    }
    let echo = self.kit.spawn(Behaviors::receive_message(move |reply_to: ActorRef<()>| {
      reply_to.tell(());
      Behaviors::same()
    }));
    let pong = self.kit.create_test_probe::<()>();
    echo.tell(pong.actor_ref().clone());
    pong.expect_message(());
    assert!(!self.kit.system().when_terminated().is_completed(), "the system keeps running");
    self.kit.shutdown_test_kit();
  }
}

fn scenario(name: &str, order: Order, subscription: Subscription, target: Target) {
  let scene = Scene::new(name, target);
  scene.take_both_roles(order, subscription);
  scene.expect_later_commands_in_dead_letters();
  scene.expect_the_system_running(target);
}

#[test]
fn register_then_subscribe_with_the_same_key_stops_the_receptionist() {
  scenario("DualRoleRsSame", Order::RegisterThenSubscribe, Subscription::SameKey, Target::Spawned);
}

#[test]
fn register_then_subscribe_with_another_key_stops_the_receptionist() {
  scenario("DualRoleRsDiff", Order::RegisterThenSubscribe, Subscription::OtherKey, Target::Spawned);
}

#[test]
fn subscribe_then_register_with_the_same_key_stops_the_receptionist() {
  scenario("DualRoleSrSame", Order::SubscribeThenRegister, Subscription::SameKey, Target::Spawned);
}

#[test]
fn subscribe_then_register_with_another_key_stops_the_receptionist() {
  scenario("DualRoleSrDiff", Order::SubscribeThenRegister, Subscription::OtherKey, Target::Spawned);
}

#[test]
fn the_system_receptionist_stops_when_a_service_subscribes() {
  scenario("DualRoleSystemRs", Order::RegisterThenSubscribe, Subscription::SameKey, Target::System);
}

#[test]
fn the_system_receptionist_stops_when_a_subscriber_registers() {
  scenario("DualRoleSystemSr", Order::SubscribeThenRegister, Subscription::SameKey, Target::System);
}

#[derive(Debug)]
enum AdaptedService {
  Listed(Listing),
}

// Pekko's messageAdapter spawns a function ref (`ActorContextImpl.scala:323-329`,
// `ActorContextAdapter.scala:142-146`), so the subscriber is not the service
// that registers itself, and the receptionist watches two actors.
#[test]
fn a_service_that_subscribes_through_a_message_adapter_holds_one_role_per_reference() {
  let mut kit = ActorTestKit::new("DualRoleAdapter");
  let receptionist = kit.spawn(LocalReceptionist::behavior());
  let registrations = kit.create_test_probe::<Registered>();
  let listings = kit.create_test_probe::<Listing>();
  let key = ServiceKey::<AdaptedService>::new("adapted");
  let setup_receptionist = receptionist.clone();
  let setup_key = key.clone();
  let registered_to = registrations.actor_ref().clone();
  let listed_to = listings.actor_ref().clone();
  let service = kit.spawn(Behaviors::setup(move |ctx| {
    let adapter = ctx.message_adapter(AdaptedService::Listed);
    setup_receptionist.tell(Receptionist::subscribe(&setup_key, adapter));
    setup_receptionist.tell(Receptionist::register_with_reply(&setup_key, ctx.self_ref(), registered_to.clone()));
    let listed_to = listed_to.clone();
    Behaviors::receive_message(move |AdaptedService::Listed(listing)| {
      listed_to.tell(listing);
      Behaviors::same()
    })
  }));

  registrations.expect_message(Registered::new(&key, service.clone()));
  listings.expect_message(Listing::new(&key, []));
  listings.expect_message(Listing::new(&key, [service.clone()]));
  let finder = kit.create_test_probe::<Listing>();
  receptionist.tell(Receptionist::find(&key, finder.actor_ref().clone()));
  finder.expect_message(Listing::new(&key, [service.clone()]));
  kit.shutdown_test_kit();
}

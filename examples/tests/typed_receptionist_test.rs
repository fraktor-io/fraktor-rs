// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Integration tests for `fraktor_examples::typed_receptionist`.
//!
//! Run:
//! `cargo test -p fraktor-examples --test typed_receptionist_test`

use fraktor_actor_typed_kernel::receptionist::{Listing, Receptionist};
use fraktor_examples::typed_receptionist::{
  guardian, ping_coordinator, ping_responder, ping_service_key, PingCommand, PingCoordinatorCommand,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn guardian_subscribes_and_spawns_pinger_on_registration() {
  let mut kit = ActorTestKit::new("typed-receptionist-subscribe-test");
  let pongs = kit.create_test_probe::<String>();

  drop(kit.spawn_named(guardian(pongs.actor_ref().clone()), "guardian"));
  pongs.expect_message(String::from("ponged:ping-service"));

  kit.shutdown_test_kit();
}

#[test]
fn ping_manager_discovers_registered_service_with_find() {
  let mut kit = ActorTestKit::new("typed-receptionist-find-test");
  let key = ping_service_key();
  let listings = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, listings.actor_ref().clone()));
  let _initial = listings.receive_message();

  drop(kit.spawn_named(ping_responder(), "ping-service"));
  loop {
    let listing = listings.receive_message();
    if listing.service_instances(&key).len() == 1 {
      break;
    }
  }

  let pongs = kit.create_test_probe::<String>();
  let coordinator = kit.spawn_named(ping_coordinator(pongs.actor_ref().clone()), "ping-manager");
  coordinator.tell(PingCoordinatorCommand::PingAll);
  pongs.expect_message(String::from("ponged:ping-service"));

  kit.shutdown_test_kit();
}

#[test]
fn deregister_removes_service_from_subscriber_listings() {
  let mut kit = ActorTestKit::new("typed-receptionist-deregister-test");
  let key = ping_service_key();
  let listings = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, listings.actor_ref().clone()));
  assert!(listings.receive_message().service_instances(&key).is_empty());

  let responder = kit.spawn_named(ping_responder(), "ping-service");
  loop {
    let listing = listings.receive_message();
    if listing.service_instances(&key).len() == 1 {
      break;
    }
  }

  responder.tell(PingCommand::Deregister);
  loop {
    let listing = listings.receive_message();
    if listing.service_instances(&key).is_empty() {
      break;
    }
  }

  kit.shutdown_test_kit();
}

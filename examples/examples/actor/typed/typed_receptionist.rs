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

//! Typed `Receptionist` service discovery (`Register`, `Subscribe`, `Find`, `Deregister`).
//!
//! Teaches:
//! - Registering a typed actor under a `ServiceKey` with `Receptionist::register`
//! - Subscribing to dynamic `Listing` updates with `Receptionist::subscribe`
//! - Querying a one-shot `Listing` via `Receptionist::find` and `ActorContext::message_adapter`
//! - Removing a registration with `Receptionist::deregister` and observing subscriber updates
//!
//! The actors live in `fraktor_examples::typed_receptionist`, so this example and its tests
//! run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `cluster-typed/src/test/scala/docs/org/apache/pekko/cluster/typed/ReceptionistExample.scala`
//! (`#ping-service`, `#pinger`, `#pinger-guardian`, `#find`, `#deregister`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_receptionist`

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::receptionist::{Listing, Receptionist};
use fraktor_examples::{
  run_example,
  typed_receptionist::{
    guardian, ping_coordinator, ping_responder, ping_service_key, PingCommand, PingCoordinatorCommand,
  },
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-receptionist", setup);
  let key = ping_service_key();

  // 1. Subscribe + Register via Guardian
  let sub_pongs = kit.create_test_probe::<String>();
  let guardian_ref = kit.spawn_named(guardian(sub_pongs.actor_ref().clone()), "guardian");
  let sub_pong = sub_pongs.receive_message();
  writeln!(out, "[subscribe] {sub_pong}")?;

  // 2. One-shot Find via PingManager-equivalent coordinator + message_adapter
  let find_pongs = kit.create_test_probe::<String>();
  let coordinator = kit.spawn_named(ping_coordinator(find_pongs.actor_ref().clone()), "ping-manager");
  coordinator.tell(PingCoordinatorCommand::PingAll);
  let find_pong = find_pongs.receive_message();
  writeln!(out, "[find] {find_pong}")?;

  // Stop the guardian (and its child ping-service) so we start clean for deregister
  kit.stop(&guardian_ref);

  // 3. Explicit Deregister observed by a subscriber
  let listings = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, listings.actor_ref().clone()));
  loop {
    let listing = listings.receive_message();
    if listing.service_instances(&key).is_empty() {
      break;
    }
  }

  let responder = kit.spawn_named(ping_responder(), "ephemeral-ping");
  let after_register = loop {
    let listing = listings.receive_message();
    let count = listing.service_instances(&key).len();
    if count == 1 {
      break count;
    }
  };
  writeln!(out, "[register] instances={after_register}")?;

  responder.tell(PingCommand::Deregister);
  let after_deregister = loop {
    let listing = listings.receive_message();
    let count = listing.service_instances(&key).len();
    if count == 0 {
      break count;
    }
  };
  writeln!(out, "[deregister] instances={after_deregister}")?;

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}

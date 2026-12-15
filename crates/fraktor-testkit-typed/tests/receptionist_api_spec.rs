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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/receptionist/ReceptionistApiSpec.scala`.
//!
//! Upstream only compiles `compileOnlySpec`. The port runs the same calls on
//! a real system; probes stand in for the temporary actors of `ask`.

use std::time::Duration;

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
  context::ActorContext,
  receptionist::{Listing, Receptionist, Registered, ServiceKey},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestKitSettings};

/// The upstream behavior is `Behaviors.setup[Any]`: it receives the
/// service's strings, listings and registration acks.
#[derive(Debug)]
enum Command {
  Service(String),
  Listing(Listing),
  Registered(Registered),
  Unexpected,
}

fn api_user(key: ServiceKey<String>, woho: ActorRef<String>) -> Behavior<Command> {
  Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
    let receptionist = context.system().receptionist();
    // oneoff ask inside of actor, this should be a rare use case
    let find_key = key.clone();
    let timeout = TestKitSettings::new().dilated(Duration::from_secs(3));
    context.ask(
      &receptionist,
      timeout,
      move |reply_to| Receptionist::find(&find_key, reply_to),
      |listing: Result<Listing, _>| match listing {
        | Ok(listing) => Command::Listing(listing),
        | Err(_) => Command::Unexpected,
      },
    );
    // Upstream registers `context.self.narrow` and subscribes it too
    // (ReceptionistApiSpec.scala:68, 79), which only compiles: run, Pekko's
    // receptionist rejects it as this port's does. It watches a service with
    // `RegisteredActorTerminated` and a subscriber with `SubscriberTerminated`
    // (LocalReceptionist.scala:188, 226), and re-watching one reference with
    // another message throws (DeathWatch.scala:126-131). The registered
    // service here is therefore an adapter of its own.
    let service = context.spawn_message_adapter(Command::Service);
    // this is a more "normal" use case which is clean
    let listings = context.message_adapter(Command::Listing);
    receptionist.tell(Receptionist::subscribe(&key, listings));
    // another more "normal" is subscribe using an adapter
    let adapter = context.spawn_message_adapter(Command::Listing);
    receptionist.tell(Receptionist::subscribe(&key, adapter));
    // ofc this doesn't make sense to do in the same actor, this is just
    // to cover as much of the API as possible
    let acks = context.message_adapter(Command::Registered);
    receptionist.tell(Receptionist::register_with_reply(&key, service, acks));

    let key = key.clone();
    let woho = woho.clone();
    Behaviors::receive_message_partial(move |command: Command| {
      match &command {
        | Command::Listing(listing) if listing.is_for_key(&key) => {
          listing.service_instances(&key).iter().for_each(|service| service.tell(String::from("woho")));
        },
        // ack on Register above
        | Command::Registered(registered) if registered.is_for_key(&key) => {
          registered.service_instance(&key).tell(String::from("woho"));
        },
        | Command::Service(text) => woho.tell(text.clone()),
        | _ => return PartialReceive::Unhandled(command),
      }
      PartialReceive::Handled(Behaviors::same())
    })
  })
}

#[test]
fn the_receptionist_api_is_usable_from_outside_and_inside_an_actor() {
  let kit = ActorTestKit::new("ReceptionistApiSpec");
  let key = ServiceKey::<String>::new("id");
  let service: TestProbe<String> = kit.create_test_probe();
  let receptionist = kit.system().receptionist();

  // registration from outside, without ack, should be rare
  receptionist.tell(Receptionist::register(&key, service.actor_ref().clone()));

  // registration from outside with ack, should be rare
  let registered = kit.create_test_probe::<Registered>();
  receptionist.tell(Receptionist::register_with_reply(
    &key,
    service.actor_ref().clone(),
    registered.actor_ref().clone(),
  ));
  let ack = registered.receive_message();
  assert!(ack.is_for_key(&key));
  // ref is the right type here
  ack.service_instance(&key).tell(String::from("woho"));
  service.expect_message(String::from("woho"));

  // one-off ask outside of actor, should be uncommon but not rare
  let found = kit.create_test_probe::<Listing>();
  receptionist.tell(Receptionist::find(&key, found.actor_ref().clone()));
  let listing = found.receive_message();
  assert!(listing.is_for_key(&key));
  listing.service_instances(&key).iter().for_each(|instance| instance.tell(String::from("woho")));
  service.expect_message(String::from("woho"));

  // The actor registers its own adapter and says "woho" to it on the ack.
  let woho = kit.create_test_probe::<String>();
  kit.spawn(api_user(key, woho.actor_ref().clone()));
  woho.expect_message(String::from("woho"));
}

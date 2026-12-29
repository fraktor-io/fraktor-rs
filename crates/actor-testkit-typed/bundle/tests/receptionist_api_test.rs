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
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/receptionist/ReceptionistApiTest.java`.
//!
//! Upstream only compiles `compileOnlyApiTest`. The port makes the same calls
//! on a real system.

use std::{collections::HashSet, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
  context::ActorContext,
  pattern::AskPattern,
  receptionist::{Listing, Receptionist, Registered, ServiceKey},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

type Services = HashSet<ActorRef<String>>;

/// What the upstream `Behavior<Object>` receives. `From` stands for the
/// subtyping that lets `getSelf().narrow()` accept listings and acks.
#[derive(Debug)]
enum Command {
  Asked(Services),
  ListingFailed(&'static str),
  Adapted(Services),
  Listing(Listing),
  Registered(Registered),
  Service(String),
}

impl From<Listing> for Command {
  fn from(listing: Listing) -> Self {
    Self::Listing(listing)
  }
}

impl From<Registered> for Command {
  fn from(registered: Registered) -> Self {
    Self::Registered(registered)
  }
}

/// What the actor tells the test about the messages it handled.
#[derive(Clone, Debug, PartialEq)]
enum Seen {
  Asked(Services),
  ListingFailed(&'static str),
  Adapted(Services),
  Listing(Services),
  Registered(ActorRef<String>),
  Service(String),
}

fn services(listing: &Listing, key: &ServiceKey<String>) -> Services {
  listing.service_instances(key).into_iter().collect()
}

/// The behavior of `Behaviors.setup` (ReceptionistApiTest.java:68-120).
fn api_user(key: ServiceKey<String>, timeout: Duration, seen: ActorRef<Seen>) -> Behavior<Command> {
  Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
    let receptionist = context.system().receptionist();
    // oneoff ask inside of actor
    // this is somewhat verbose, however this should be a rare use case
    let (find_key, asked_key) = (key.clone(), key.clone());
    context.ask(
      &receptionist,
      timeout,
      move |res_ref| Receptionist::find(&find_key, res_ref),
      move |listing| match listing {
        | Ok(listing) => Command::Asked(services(&listing, &asked_key)),
        | Err(_) => Command::ListingFailed("listing failed"),
      },
    );

    // this is a more "normal" use case which is clean
    receptionist.tell(Receptionist::subscribe(&key, context.self_ref().narrow()));

    // another more "normal" is subscribe using an adapter
    let adapted_key = key.clone();
    let listing_adapter =
      context.message_adapter(move |listing: Listing| Command::Adapted(services(&listing, &adapted_key)));
    receptionist.tell(Receptionist::subscribe(&key, listing_adapter));

    // ofc this doesn't make sense to do in the same actor, this is just
    // to cover as much of the API as possible
    //
    // Upstream registers `getSelf().narrow()`, which is a subscriber already.
    // That only compiles: run, Pekko's receptionist fails on it, as this one
    // does, because it watches a service and a subscriber with different
    // messages (LocalReceptionist.scala:187-188, 225-226;
    // DeathWatch.scala:126-131). The service is therefore an adapter.
    let service = context.spawn_message_adapter(Command::Service);
    receptionist.tell(Receptionist::register_with_reply(&key, service, context.self_ref().narrow()));

    let (key, seen) = (key.clone(), seen.clone());
    Behaviors::receive_message_partial(move |command: Command| {
      seen.tell(match command {
        // matching is done best using the predicate version
        | Command::Listing(listing) if listing.is_for_key(&key) => Seen::Listing(services(&listing, &key)),
        | Command::Registered(registered) if registered.is_for_key(&key) => {
          Seen::Registered(registered.service_instance(&key))
        },
        // Upstream has no case for the rest; the test reads what they carry.
        | Command::Asked(services) => Seen::Asked(services),
        | Command::ListingFailed(text) => Seen::ListingFailed(text),
        | Command::Adapted(services) => Seen::Adapted(services),
        | Command::Service(text) => Seen::Service(text),
        | other => return PartialReceive::Unhandled(other),
      });
      PartialReceive::Handled(Behaviors::same())
    })
  })
}

// `compileOnlyApiTest` (ReceptionistApiTest.java:26-121).
#[test]
fn the_receptionist_api_is_usable_from_outside_and_inside_an_actor() {
  let kit = ActorTestKit::new("ReceptionistApiTest");
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let service_probe = kit.create_test_probe::<String>();
  let service = service_probe.actor_ref();
  let key = ServiceKey::<String>::new("id");
  let system = kit.system();

  // registration from outside, without ack, should be rare
  system.receptionist().tell(Receptionist::register(&key, service.clone()));

  // registration from outside with ack, should be rare
  let registered: Registered =
    AskPattern::ask(&system.receptionist(), timeout, system.scheduler().as_ref(), |send_reg_to| {
      Receptionist::register_with_reply(&key, service.clone(), send_reg_to)
    })
    .try_await_result(timeout)
    .expect("Not registered");
  assert_eq!(registered.service_instance(&key), *service);

  // one-off ask outside of actor, should be uncommon but not rare
  let listing: Listing =
    AskPattern::ask(&system.receptionist(), timeout, system.scheduler().as_ref(), |send_listing_to| {
      Receptionist::find(&key, send_listing_to)
    })
    .try_await_result(timeout)
    .expect("not what I wanted");
  assert!(listing.is_for_key(&key));
  let outside = Services::from([service.clone()]);
  assert_eq!(services(&listing, &key), outside);

  let seen = kit.create_test_probe::<Seen>();
  kit.spawn(api_user(key, timeout, seen.actor_ref().clone()));

  // The ask, the two first listings, the ack, and the two listings that its registration causes.
  let messages = seen.receive_messages(6);
  let own_service = messages
    .iter()
    .find_map(|message| match message {
      | Seen::Registered(service) => Some(service.clone()),
      | _ => None,
    })
    .expect("the registration inside the actor is acknowledged");
  own_service.tell(String::from("hello"));
  seen.expect_message(Seen::Service(String::from("hello")));

  let mut all = outside.clone();
  all.insert(own_service);
  assert!(messages.contains(&Seen::Asked(outside.clone())), "{messages:?}");
  assert!(messages.contains(&Seen::Listing(outside.clone())), "{messages:?}");
  assert!(messages.contains(&Seen::Listing(all.clone())), "{messages:?}");
  assert!(messages.contains(&Seen::Adapted(outside)), "{messages:?}");
  assert!(messages.contains(&Seen::Adapted(all)), "{messages:?}");
}

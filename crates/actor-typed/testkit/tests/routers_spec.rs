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

//! Ported from Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/RoutersSpec.scala`
//! (#134): all 4 pool cases and 5 group cases.
//!
//! Pekko runs the spec with `pekko.loglevel=debug`; the port sets the event
//! stream of the test kit's system to `Debug`. A router is a behavior in
//! Pekko; here it converts into one with `Behavior::from`.

use std::{
  collections::BTreeSet,
  sync::{
    atomic::{AtomicI32, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::actor::{actor_path::ActorPath, logging::LogLevel as KernelLogLevel};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  receptionist::{Listing, Receptionist, Registered, ServiceKey},
  routing::Routers,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn debug_kit(name: &str) -> ActorTestKit {
  let kit = ActorTestKit::new(name);
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);
  kit
}

#[derive(Clone, Debug, PartialEq)]
enum Event {
  Started(i32),
  Ack(String, i32),
}

// "The router pool" must "create n children and route messages to"
// (RoutersSpec.scala:50-84).
#[test]
fn the_router_pool_must_create_n_children_and_route_messages_to() {
  let kit = debug_kit("RoutersSpecCreate");
  let child_counter = Arc::new(AtomicI32::new(0));
  let probe = kit.create_test_probe::<Event>();
  let reply = probe.actor_ref().clone();
  let pool = kit.spawn(
    Routers::pool(
      4,
      Behaviors::setup(move |_: &mut dyn ActorContext<String>| {
        let id = child_counter.fetch_add(1, Ordering::SeqCst);
        reply.tell(Event::Started(id));
        let reply = reply.clone();
        Behaviors::receive_message(move |message: String| {
          reply.tell(Event::Ack(message, id));
          Behaviors::same()
        })
      }),
    )
    .into(),
  );

  // ordering of these msgs is not guaranteed
  let started: BTreeSet<i32> = probe
    .receive_messages(4)
    .into_iter()
    .map(|event| match event {
      | Event::Started(id) => id,
      | other => panic!("expected Started, got {other:?}"),
    })
    .collect();
  assert_eq!(started, (0..4).collect());

  // send one message at a time and see we rotate over all children, note that
  // we don't necessarily know what order the logic is rotating over the
  // children, so we just check we reach all of them
  let sent: BTreeSet<String> = (0..9)
    .map(|n| {
      let message = format!("message-{n}");
      pool.tell(message.clone());
      message
    })
    .collect();

  let mut recipients = BTreeSet::new();
  let mut messages = BTreeSet::new();
  for _ in 0..9 {
    match probe.receive_message() {
      | Event::Ack(message, recipient) => {
        recipients.insert(recipient);
        messages.insert(message);
      },
      | other => panic!("expected Ack, got {other:?}"),
    }
  }
  assert_eq!(recipients, (0..4).collect());
  assert_eq!(messages, sent);
}

fn stops_on_stop(probe: ActorRef<String>) -> Behavior<String> {
  Behaviors::receive_message(move |message: String| {
    if message == "stop" {
      Behaviors::stopped()
    } else {
      probe.tell(message);
      Behaviors::same()
    }
  })
}

// "The router pool" must "keep routing to the rest of the children if some
// children stops" (RoutersSpec.scala:86-112).
#[test]
fn the_router_pool_must_keep_routing_to_the_rest_of_the_children_if_some_children_stops() {
  let kit = debug_kit("RoutersSpecKeepRouting");
  let probe = kit.create_test_probe::<String>();
  let pool = kit.spawn(Routers::pool(4, stops_on_stop(probe.actor_ref().clone())).into());

  LoggingTestKit::debug("Pool child stopped").with_occurrences(2).expect(kit.system(), || {
    pool.tell("stop".to_owned());
    pool.tell("stop".to_owned());
  });

  // there is a race here where the child stopped but the router did not see
  // that message yet, and may deliver messages to it, which will end up in
  // dead letters. this test protects against that by waiting for the log
  // entry to show up

  let responses: Vec<String> = (0..5)
    .map(|n| {
      pool.tell(format!("message-{n}"));
      probe.receive_message()
    })
    .collect();

  for n in 0..5 {
    assert!(responses.contains(&format!("message-{n}")), "missing message-{n} in {responses:?}");
  }
}

// "The router pool" must "stops if all children stops" (RoutersSpec.scala:114-126).
#[test]
fn the_router_pool_must_stop_if_all_children_stops() {
  let kit = debug_kit("RoutersSpecAllStop");
  let probe = kit.create_test_probe::<String>();
  let pool = kit.spawn(Routers::pool(4, Behaviors::receive_message(|_: String| Behaviors::stopped())).into());

  LoggingTestKit::info("Last pool child stopped, stopping pool").expect(kit.system(), || {
    for _ in 0..4 {
      pool.tell("stop".to_owned());
    }
    probe.expect_terminated(&pool);
  });
}

#[derive(Clone, Debug, PartialEq)]
enum Cmd {
  ReplyWithAck,
  BCast,
}

// "The router pool" must "support broadcast" (RoutersSpec.scala:128-155).
#[test]
fn the_router_pool_must_support_broadcast() {
  let kit = debug_kit("RoutersSpecBroadcast");
  let probe = kit.create_test_probe::<ActorPath>();
  let reply_to = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |ctx: &mut dyn ActorContext<Cmd>| {
    let self_path = ctx.self_ref().path().clone();
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |_: Cmd| {
      reply_to.tell(self_path.clone());
      Behaviors::same()
    })
  });
  let pool = kit.spawn(Routers::pool(4, behavior).with_broadcast_predicate(|message| *message == Cmd::BCast).into());

  pool.tell(Cmd::BCast);
  let messages = probe.receive_messages(4);
  let distinct: BTreeSet<String> = messages.iter().map(ToString::to_string).collect();
  assert_eq!(distinct.len(), messages.len(), "every routee replies once: {messages:?}");
  probe.expect_no_message();

  pool.tell(Cmd::ReplyWithAck);
  let _path = probe.receive_message();
  probe.expect_no_message();
}

// "The router group" must "route messages across routees registered to the
// receptionist" (RoutersSpec.scala:163-186).
#[test]
fn the_router_group_must_route_messages_across_routees_registered_to_the_receptionist() {
  let kit = debug_kit("RoutersSpecGroupRoute");
  let service_key = ServiceKey::<String>::new("group-routing-1");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let routee_behavior: Behavior<String> = Behaviors::receive_message(move |message: String| {
    reply.tell(message);
    Behaviors::same()
  });

  for n in 0..4 {
    let routee = kit.spawn_named(routee_behavior.clone(), &format!("group-1-routee-{n}"));
    kit.system().receptionist().tell(Receptionist::register(&service_key, routee));
  }

  let group = kit.spawn_named(Routers::group(service_key).into(), "group-router-1");

  // ok to do right away
  for n in 0..4 {
    let message = format!("message-{n}");
    group.tell(message.clone());
    probe.expect_message(message);
  }

  kit.stop(&group);
}

// "The router group" must "publish Dropped messages when there are no routees
// available" (RoutersSpec.scala:188-200).
#[test]
fn the_router_group_must_publish_dropped_messages_when_there_are_no_routees_available() {
  let kit = debug_kit("RoutersSpecGroupDropped");
  let service_key = ServiceKey::<String>::new("group-routing-2");
  let group = kit.spawn_named(Routers::group(service_key).into(), "group-router-2");
  let probe = kit.create_dropped_message_probe();

  for n in 0..4 {
    group.tell(format!("message-{n}"));
    let _dropped = probe.receive_message();
  }

  kit.stop(&group);
}

// "The router group" must "handle a changing set of routees"
// (RoutersSpec.scala:202-246).
#[test]
fn the_router_group_must_handle_a_changing_set_of_routees() {
  let kit = debug_kit("RoutersSpecGroupChanging");
  let service_key = ServiceKey::<String>::new("group-routing-3");
  let probe = kit.create_test_probe::<String>();
  let reg_probe = kit.create_test_probe::<Registered>();
  let routee_behavior = stops_on_stop(probe.actor_ref().clone());

  let ref1 = kit.spawn_named(routee_behavior.clone(), "group-3-routee-1");
  kit.system().receptionist().tell(Receptionist::register_with_reply(
    &service_key,
    ref1,
    reg_probe.actor_ref().clone(),
  ));
  let _ = reg_probe.receive_message();

  let ref2 = kit.spawn_named(routee_behavior.clone(), "group-3-routee-2");
  kit.system().receptionist().tell(Receptionist::register_with_reply(
    &service_key,
    ref2.clone(),
    reg_probe.actor_ref().clone(),
  ));
  let _ = reg_probe.receive_message();

  let ref3 = kit.spawn_named(routee_behavior, "group-3-routee-3");
  kit.system().receptionist().tell(Receptionist::register_with_reply(
    &service_key,
    ref3,
    reg_probe.actor_ref().clone(),
  ));
  let _ = reg_probe.receive_message();

  let group = kit.spawn_named(Routers::group(service_key).into(), "group-router-3");

  for n in 0..4 {
    let message = format!("message-{n}");
    group.tell(message.clone());
    probe.expect_message(message);
  }

  // Drive the system until the group router has applied the updated listing
  // removing ref2 before routing further messages.
  LoggingTestKit::debug("Update from receptionist:").expect(kit.system(), || {
    ref2.tell("stop".to_owned());
  });

  for n in 0..4 {
    let message = format!("message-{n}");
    group.tell(message.clone());
    probe.expect_message(message);
  }

  kit.stop(&group);
}

fn spawn_active_round_robin_group(kit: &ActorTestKit, service_key: &ServiceKey<String>) -> ActorRef<String> {
  let dropped = kit.create_dropped_message_probe();
  let router = kit.spawn(Routers::group(service_key.clone()).with_round_robin_routing().into());
  router.tell("__warmup__".to_owned());
  let _ = dropped.receive_message();
  router
}

// "The router group" must "not route to unreachable when there are reachable"
// (RoutersSpec.scala:248-261).
#[test]
fn the_router_group_must_not_route_to_unreachable_when_there_are_reachable() {
  let kit = debug_kit("RoutersSpecGroupReachable");
  let service_key = ServiceKey::<String>::new("group-routing-4");
  let router = spawn_active_round_robin_group(&kit, &service_key);

  let reachable_probe = kit.create_test_probe::<String>();
  let unreachable_probe = kit.create_test_probe::<String>();
  router.unsafe_upcast::<Listing>().tell(Listing::with_reachability(
    &service_key,
    [reachable_probe.actor_ref().clone()],
    [unreachable_probe.actor_ref().clone()],
    false,
  ));
  router.tell("one".to_owned());
  router.tell("two".to_owned());
  reachable_probe.expect_message("one".to_owned());
  reachable_probe.expect_message("two".to_owned());
}

// "The router group" must "route to unreachable when there are no reachable"
// (RoutersSpec.scala:263-277).
#[test]
fn the_router_group_must_route_to_unreachable_when_there_are_no_reachable() {
  let kit = debug_kit("RoutersSpecGroupUnreachable");
  let service_key = ServiceKey::<String>::new("group-routing-4");
  let router = spawn_active_round_robin_group(&kit, &service_key);

  let unreachable_probe = kit.create_test_probe::<String>();
  router.unsafe_upcast::<Listing>().tell(Listing::with_reachability(
    &service_key,
    Vec::<ActorRef<String>>::new(),
    [unreachable_probe.actor_ref().clone()],
    true,
  ));
  router.tell("one".to_owned());
  router.tell("two".to_owned());
  unreachable_probe.expect_message("one".to_owned());
  unreachable_probe.expect_message("two".to_owned());
}

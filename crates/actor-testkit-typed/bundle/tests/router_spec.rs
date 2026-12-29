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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/RouterSpec.scala`
//! (3 cases).
//!
//! The original's `pekko.loglevel=warning` is the `LoggingSettings` of the
//! test kit. Its dispatchers run on threads of their own, as on the JVM. The
//! original's `DoBroadcastLog` extends `DoLog`; here it is a variant that the
//! worker handles in the same way.
//!
//! The systems use Pekko's `pekko://` scheme, as the original's do. The ring of
//! a consistent hashing router hashes the full address of each routee, and the
//! last case needs its two keys on different routees. They are with
//! `pekko://RouterSpec/user/$a` and `$b`, but with the default scheme
//! `fraktor://` both keys lead to `$a`.

use std::num::NonZeroU32;

use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings,
  logging::LogLevel,
  setup::{ActorProtocol, BootstrapSetup},
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  props::{DispatcherSelector, Props},
  receptionist::{Receptionist, Registered, ServiceKey},
  routing::Routers,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::support::{dispatchers, setup};

/// `Worker.Command` and `DoBroadcastLog` (`RouterSpec.scala:30-31,47-50`).
#[derive(Clone, Debug)]
enum Command {
  DoLog(String),
  DoBroadcastLog(String),
}

/// `RouterSpec.Worker` (`RouterSpec.scala:33-41`).
fn worker() -> Behavior<Command> {
  Behaviors::setup(|context| {
    context.log().info("Starting worker");

    Behaviors::receive(|context, command| {
      let (Command::DoLog(text) | Command::DoBroadcastLog(text)) = command;
      context.log().info(&format!("Got message {text}"));
      Behaviors::same()
    })
  })
}

/// The `Worker` of the first two cases, which tells `probe` of each message
/// (`RouterSpec.scala:69-74,125-130`).
fn monitored_worker(probe: ActorRef<Command>) -> Behavior<Command> {
  Behaviors::monitor(probe, worker())
}

fn routing_test_kit() -> ActorTestKit {
  let setup = setup(dispatchers())
    .with_setup(LoggingSettings::defaults().with_log_level(LogLevel::Warning))
    .with_setup(BootstrapSetup::new().with_protocol(ActorProtocol::Pekko));
  ActorTestKit::with_setup("RouterSpec", setup)
}

// "The routing sample" must "show pool routing" (RouterSpec.scala:66-120).
#[test]
fn the_routing_sample_must_show_pool_routing() {
  let kit = routing_test_kit();
  let probe = kit.create_test_probe::<Command>();
  let monitor = probe.actor_ref().clone();

  let _guardian = kit.spawn(Behaviors::setup::<(), _>(move |ctx| {
    // make sure the workers are restarted if they fail
    let worker = Behaviors::supervise(monitored_worker(monitor.clone())).on_failure_any(SupervisorStrategy::restart());
    let pool = || Routers::pool(4, worker.clone());
    let router = ctx.spawn(pool().into(), "worker-pool");

    for n in 0..=10 {
      router.tell(Command::DoLog(format!("msg {n}")));
    }

    // make sure workers use the default blocking IO dispatcher
    let blocking_pool = pool().with_routee_props(DispatcherSelector::blocking());
    // spawn head router using the same executor as the parent
    let blocking_router =
      ctx.spawn_with_props(blocking_pool.into(), "blocking-pool", Props::from(DispatcherSelector::same_as_parent()));
    blocking_router.tell(Command::DoLog("msg".to_owned()));

    let alternative_pool = pool().with_pool_size(2).with_round_robin_routing();
    let alternative_router = ctx.spawn(alternative_pool.into(), "alternative-pool");
    alternative_router.tell(Command::DoLog("msg".to_owned()));

    let pool_with_broadcast = pool().with_broadcast_predicate(|command| matches!(command, Command::DoBroadcastLog(_)));
    let router_with_broadcast = ctx.spawn(pool_with_broadcast.into(), "pool-with-broadcast");
    // this will be sent to all 4 routees
    router_with_broadcast.tell(Command::DoBroadcastLog("msg".to_owned()));
    Behaviors::empty()
  }));

  assert_eq!(probe.receive_messages(15).len(), 15);
}

// "The routing sample" must "show group routing" (RouterSpec.scala:122-155).
#[test]
fn the_routing_sample_must_show_group_routing() {
  let kit = routing_test_kit();
  let probe = kit.create_test_probe::<Command>();
  let monitor = probe.actor_ref().clone();
  let service_key = ServiceKey::<Command>::new("log-worker");

  let _guardian = kit.spawn(Behaviors::setup::<(), _>(move |ctx| {
    // this would likely happen elsewhere - if we create it locally we
    // can just as well use a pool
    let worker = ctx.spawn(monitored_worker(monitor.clone()), "worker");
    ctx.system().receptionist().tell(Receptionist::register(&service_key, worker));

    let group = Routers::group(service_key.clone());
    let router = ctx.spawn(group.into(), "worker-group");

    // the group router will stash messages until it sees the first listing of registered
    // services from the receptionist, so it is safe to send messages right away
    for n in 0..=10 {
      router.tell(Command::DoLog(format!("msg {n}")));
    }

    Behaviors::empty()
  }));

  assert_eq!(probe.receive_messages(10).len(), 10);
}

/// `Proxy.Message` (`RouterSpec.scala:167`).
struct Message {
  id: &'static str,
  #[expect(dead_code, reason = "the original's proxy ignores the content of a message too")]
  content: &'static str,
}

/// `Proxy` (`RouterSpec.scala:169-174`).
fn proxy(monitor: ActorRef<&'static str>) -> Behavior<Message> {
  Behaviors::receive_message_with_same(move |message: Message| monitor.tell(message.id))
}

// "The routing sample" must "show group routing with consistent hashing"
// (RouterSpec.scala:156-203).
#[test]
fn the_routing_sample_must_show_group_routing_with_consistent_hashing() {
  let kit = routing_test_kit();
  let probe1 = kit.create_test_probe::<&'static str>();
  let probe2 = kit.create_test_probe::<&'static str>();
  let registering_key = ServiceKey::<Message>::new("aggregator-key");

  // registering proxies
  let proxy1 = kit.spawn(proxy(probe1.actor_ref().clone()));
  let proxy2 = kit.spawn(proxy(probe2.actor_ref().clone()));
  let waiter_probe = kit.create_test_probe::<Registered>();
  for proxy in [proxy1, proxy2] {
    let register = Receptionist::register_with_reply(&registering_key, proxy, waiter_probe.actor_ref().clone());
    kit.system().receptionist().tell(register);
  }
  // wait until both registrations get Receptionist.Registered
  waiter_probe.receive_messages(2);

  // messages sent to a router with consistent hashing
  let virtual_nodes = NonZeroU32::new(10).expect("a positive factor");
  let router = kit.spawn(
    Routers::group(registering_key)
      .with_consistent_hashing_routing(virtual_nodes, |message: &Message| message.id.to_owned())
      .into(),
  );

  router.tell(Message { id: "123", content: "Text1" });
  router.tell(Message { id: "123", content: "Text2" });

  router.tell(Message { id: "zh3", content: "Text3" });
  router.tell(Message { id: "zh3", content: "Text4" });
  // the hash is calculated over the id of the message
  // Then messages with equal ids reach the same actor
  // so the first message in each probe queue is equal to its second
  assert_eq!(probe1.receive_message(), probe1.receive_message());
  assert_eq!(probe2.receive_message(), probe2.receive_message());
}

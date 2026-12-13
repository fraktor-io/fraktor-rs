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

//! Additional coverage for [`Routers::group`] options (#134): round-robin,
//! random, consistent hashing, `prefer_local_routees`, non-`Clone` messages,
//! and supervision resume after a failing hash-key mapping.

use std::{collections::BTreeSet, sync::Arc};

use fraktor_actor_kernel::kernel::actor::{
  actor_path::{ActorPath, RootActorPath},
  actor_ref::ActorRef as ClassicActorRef,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
  internal::{
    actor_ref::ActorRefImpl,
    routing::{GroupRouterImpl, RoundRobinLogic},
  },
  receptionist::{Listing, Receptionist, Registered, ServiceKey},
  routing::Routers,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// A routee that acknowledges each message with its own reference.
fn acking(probe: ActorRef<(String, ActorRef<String>)>) -> Behavior<String> {
  Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let probe = probe.clone();
    let self_ref = ctx.self_ref();
    Behaviors::receive_message(move |message: String| {
      probe.tell((message, self_ref.clone()));
      Behaviors::same()
    })
  })
}

/// Wraps a probe reference with a synthetic remote address so
/// `prefer_local_routees` can be exercised without starting a cluster.
struct RemoteAddressRef {
  delegate: ActorRef<String>,
  path: ActorPath,
}

impl RemoteAddressRef {
  fn wrap(delegate: ActorRef<String>, host: &str, port: u16, name: &str) -> ActorRef<String> {
    let address = Address::with_host_port("pekko", "RemoteSystem", host, port);
    let path = RootActorPath::new(address).with_child("user").with_child(name);
    ActorRef::new(Arc::new(Self { delegate, path }))
  }
}

impl ActorRefImpl<String> for RemoteAddressRef {
  fn tell(&self, message: String) {
    self.delegate.tell(message);
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.delegate.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    self.delegate.classic_ref()
  }
}

#[test]
fn a_round_robin_group_router_rotates_across_registered_routees() {
  let kit = ActorTestKit::new("GroupRouterRoundRobin");
  let key = ServiceKey::<String>::new("rr-group");
  let probe = kit.create_test_probe::<(String, ActorRef<String>)>();
  let reg_probe = kit.create_test_probe::<Registered>();

  for n in 0..3 {
    let routee = kit.spawn_named(acking(probe.actor_ref().clone()), &format!("rr-{n}"));
    kit.system().receptionist().tell(Receptionist::register_with_reply(&key, routee, reg_probe.actor_ref().clone()));
    let _registered = reg_probe.receive_message();
  }

  let group = kit.spawn(Routers::group(key).with_round_robin_routing().into());
  let mut routees = BTreeSet::new();
  for n in 0..6 {
    group.tell(format!("msg-{n}"));
    let (_msg, routee) = probe.receive_message();
    routees.insert(routee.path().name().to_owned());
  }
  assert_eq!(routees, ["rr-0", "rr-1", "rr-2"].into_iter().map(str::to_owned).collect());
}

#[test]
fn a_consistent_hashing_group_router_routes_one_key_to_one_routee_and_resumes_on_mapping_failure() {
  let kit = ActorTestKit::new("GroupRouterConsistentHashing");
  let key = ServiceKey::<String>::new("ch-group");
  let probe = kit.create_test_probe::<(String, ActorRef<String>)>();
  let reg_probe = kit.create_test_probe::<Registered>();

  for n in 0..3 {
    let routee = kit.spawn_named(acking(probe.actor_ref().clone()), &format!("ch-{n}"));
    kit.system().receptionist().tell(Receptionist::register_with_reply(&key, routee, reg_probe.actor_ref().clone()));
    let _registered = reg_probe.receive_message();
  }

  let group_behavior: Behavior<String> = Routers::group(key)
    .with_consistent_hashing_routing(4, |message: &String| {
      assert!(message != "fail", "mapping rejects fail");
      message.split('-').next().unwrap_or_default().to_owned()
    })
    .into();
  let group = kit.spawn(Behaviors::supervise(group_behavior).on_failure_any(SupervisorStrategy::resume()));

  for n in 0..4 {
    group.tell(format!("keyA-{n}"));
  }
  let owners: BTreeSet<String> =
    probe.receive_messages(4).into_iter().map(|(_, routee)| routee.path().to_string()).collect();
  assert_eq!(owners.len(), 1, "all keyA messages must hit one routee: {owners:?}");

  group.tell("fail".to_owned());
  group.tell("keyA-after".to_owned());
  let (msg, routee) = probe.receive_message();
  assert_eq!(msg, "keyA-after");
  assert!(owners.contains(&routee.path().to_string()));
}

#[test]
fn prefer_local_routees_uses_local_when_present_and_falls_back_to_remote_when_absent() {
  let kit = ActorTestKit::new("GroupRouterPreferLocal");
  let key = ServiceKey::<String>::new("local-pref");
  let local_probe = kit.create_test_probe::<String>();
  let remote_probe = kit.create_test_probe::<String>();
  let remote_ref = RemoteAddressRef::wrap(remote_probe.actor_ref().clone(), "10.0.0.2", 25520, "remote-1");

  let router = kit.spawn(GroupRouterImpl::behavior(key.clone(), true, Box::new(RoundRobinLogic::new()), true));

  // Both local and remote reachable: only local receives messages.
  router.unsafe_upcast::<Listing>().tell(Listing::new(&key, [local_probe.actor_ref().clone(), remote_ref.clone()]));
  router.tell("m1".to_owned());
  router.tell("m2".to_owned());
  local_probe.expect_message("m1".to_owned());
  local_probe.expect_message("m2".to_owned());
  remote_probe.expect_no_message();

  // Only remote reachable: falls back to remote.
  router.unsafe_upcast::<Listing>().tell(Listing::new(&key, [remote_ref]));
  router.tell("m3".to_owned());
  remote_probe.expect_message("m3".to_owned());
  local_probe.expect_no_message();
}

#[test]
fn group_router_routes_non_clone_messages() {
  struct NonCloneMsg(u32);

  let kit = ActorTestKit::new("GroupRouterNonClone");
  let key = ServiceKey::<NonCloneMsg>::new("non-clone");
  let probe = kit.create_test_probe::<u32>();
  let reply = probe.actor_ref().clone();
  let reg_probe = kit.create_test_probe::<Registered>();

  let routee = kit.spawn(Behaviors::receive_message(move |msg: NonCloneMsg| {
    reply.tell(msg.0);
    Behaviors::same()
  }));
  kit.system().receptionist().tell(Receptionist::register_with_reply(&key, routee, reg_probe.actor_ref().clone()));
  let _registered = reg_probe.receive_message();

  let group = kit.spawn(Routers::group(key).with_random_routing_prefer_local(true).into());
  group.tell(NonCloneMsg(42));
  probe.expect_message(42);
}

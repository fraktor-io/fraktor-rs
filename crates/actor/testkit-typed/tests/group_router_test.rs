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
//! `Box<dyn Any + Send>` and intercepted `Listing` protocols, and supervision
//! resume during initial unstash and active routing.

use std::{any::Any, collections::BTreeSet, num::NonZeroU32, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::ActorRef as ClassicActorRef,
    supervision::ActorError,
  },
  message::Message,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, SupervisorStrategy},
  context::ActorContext,
  internal::actor_ref::ActorRefImpl,
  receptionist::{Listing, Receptionist, Registered, ServiceKey},
  routing::Routers,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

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

struct IdentityListingInterceptor;

impl BehaviorInterceptor<Listing, Listing> for IdentityListingInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Listing>,
    message: Listing,
    target: &ReceiveTarget<'_, Listing>,
  ) -> Result<PartialReceive<Listing>, ActorError> {
    target.apply(ctx, message)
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
    .with_consistent_hashing_routing(NonZeroU32::new(4).unwrap(), |message: &String| {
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

  let dropped = kit.create_dropped_message_probe();
  let router = kit.spawn(Routers::group(key.clone()).with_round_robin_routing_prefer_local(true).into());
  router.tell("__warmup__".to_owned());
  let _ = dropped.receive_message();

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

#[test]
fn group_router_supports_boxed_any_protocol() {
  let kit = ActorTestKit::new("GroupRouterBoxedAny");
  let key = ServiceKey::<Box<dyn Any + Send>>::new("boxed-any");
  let probe = kit.create_test_probe::<u32>();
  let reply = probe.actor_ref().clone();
  let reg_probe = kit.create_test_probe::<Registered>();

  let routee = kit.spawn(Behaviors::receive_message(move |msg: Box<dyn Any + Send>| {
    if let Some(value) = msg.downcast_ref::<u32>() {
      reply.tell(*value);
    }
    Behaviors::same()
  }));
  kit.system().receptionist().tell(Receptionist::register_with_reply(&key, routee, reg_probe.actor_ref().clone()));
  let _registered = reg_probe.receive_message();

  let group = kit.spawn(Routers::group(key).with_round_robin_routing().into());
  group.tell(Box::new(7_u32));
  probe.expect_message(7);
}

#[test]
fn group_router_supports_listing_protocol_through_interceptor() {
  let kit = ActorTestKit::new("GroupRouterInterceptedListing");
  let key = ServiceKey::<Listing>::new("listing-protocol");
  let other_key = ServiceKey::<String>::new("payload-listing");
  let probe = kit.create_test_probe::<Listing>();
  let reply = probe.actor_ref().clone();
  let reg_probe = kit.create_test_probe::<Registered>();

  let routee = kit.spawn(Behaviors::receive_message(move |msg: Listing| {
    reply.tell(msg);
    Behaviors::same()
  }));
  kit.system().receptionist().tell(Receptionist::register_with_reply(&key, routee, reg_probe.actor_ref().clone()));
  let _registered = reg_probe.receive_message();

  let group_behavior: Behavior<Listing> =
    Behaviors::intercept(|| IdentityListingInterceptor, Routers::group(key).with_round_robin_routing().into());
  let group = kit.spawn(group_behavior);

  let payload = Listing::new(&other_key, Vec::<ActorRef<String>>::new());
  group.tell(payload.clone());
  probe.expect_message(payload);
}

#[test]
fn initial_group_router_resumes_cleanly_after_unstash_failure() {
  let kit = ActorTestKit::new("GroupRouterInitialUnstashResume");
  let key = ServiceKey::<String>::new("unstash-resume");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let reg_probe = kit.create_test_probe::<Registered>();

  let routee = kit.spawn(Behaviors::receive_message(move |msg: String| {
    reply.tell(msg);
    Behaviors::same()
  }));
  kit.system().receptionist().tell(Receptionist::register_with_reply(&key, routee, reg_probe.actor_ref().clone()));
  let _registered = reg_probe.receive_message();

  let router_probe = kit.create_test_probe::<ActorRef<String>>();
  let router_reply = router_probe.actor_ref().clone();
  let key_for_setup = key;
  let group = LoggingTestKit::error("mapping rejects fail during unstash").expect(kit.system(), || {
    let _launcher = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let group_behavior: Behavior<String> = Routers::group(key_for_setup.clone())
        .with_consistent_hashing_routing(NonZeroU32::new(2).unwrap(), |message: &String| {
          assert!(message != "fail", "mapping rejects fail during unstash");
          message.clone()
        })
        .into();
      let group =
        ctx.spawn_anonymous(Behaviors::supervise(group_behavior).on_failure_any(SupervisorStrategy::resume()));
      // Queue messages while the router is still in InitialGroupRouterImpl so
      // the first Listing triggers unstash and hits the failing mapping.
      group.tell("fail".to_owned());
      group.tell("after-fail".to_owned());
      router_reply.tell(group);
      Behaviors::empty()
    }));
    router_probe.receive_message()
  });

  // After the failing stashed message triggers ResumeSupervisor, the router
  // resumes as active GroupRouterImpl and routes subsequent messages cleanly.
  group.tell("later".to_owned());
  probe.expect_message("later".to_owned());
}

#[test]
fn group_router_accepts_raw_matching_listing_through_classic_delivery() {
  let kit = ActorTestKit::new("GroupRouterRawListing");
  let key = ServiceKey::<String>::new("raw-listing");
  let probe1 = kit.create_test_probe::<String>();
  let probe2 = kit.create_test_probe::<String>();
  let reply1 = probe1.actor_ref().clone();
  let reply2 = probe2.actor_ref().clone();

  let routee1 = kit.spawn(Behaviors::receive_message(move |msg: String| {
    reply1.tell(msg);
    Behaviors::same()
  }));
  let routee2 = kit.spawn(Behaviors::receive_message(move |msg: String| {
    reply2.tell(msg);
    Behaviors::same()
  }));

  let group = kit.spawn(Routers::group(key.clone()).with_round_robin_routing().into());
  // Synchronize after the router's own subscription so the receptionist's
  // initial empty Listing is already queued ahead of our raw Listing updates.
  let sync_probe = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, sync_probe.actor_ref().clone()));
  let _initial = sync_probe.receive_message();

  let classic_group = group.to_classic().expect("spawned group router has a classic ref");
  let listing1 = Listing::new(&key, vec![routee1]);
  classic_group.tell(Message::new(listing1), classic_group.no_sender());
  group.tell("first".to_owned());
  probe1.expect_message("first".to_owned());

  let listing2 = Listing::new(&key, vec![routee2]);
  classic_group.tell(Message::new(listing2), classic_group.no_sender());
  group.tell("second".to_owned());
  probe2.expect_message("second".to_owned());
}

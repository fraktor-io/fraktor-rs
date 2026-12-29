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

//! Pekko v2.0.0 parity tests for `ConsistentHash`, `ConsistentHashingPool`,
//! and `ConsistentHashingGroup` (`ConsistentHashingRouterSpec.scala`, #1254).

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::{
  Deployer, DeploymentSection, GroupKind, NumberOfInstances, RouterSelection,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::consistent_hashing::{
  ConsistentHashKey, ConsistentHashMapping, ConsistentHashable, ConsistentHashableEnvelope,
};
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{management::GetRoutees, management::Routees, Broadcast, ConsistentHash};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct EchoActor;

impl Actor for EchoActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    if message.is::<ConsistentHashableEnvelope>() {
      context.tell(&sender, String::from("Unexpected envelope"));
    } else {
      context.tell(&sender, context.self_ref());
    }
    Ok(())
  }
}

struct KeyedMsg {
  key: ConsistentHashKey,
}

impl ConsistentHashable for KeyedMsg {
  fn consistent_hash_key(&self) -> ConsistentHashKey {
    self.key.clone()
  }
}

struct MappedMsg {
  key: String,
}

/// The original's `MsgKey`, a key that is neither bytes nor a string. Pekko
/// writes it with Java serialization; here the key says how it is written.
struct MsgKey {
  name: &'static str,
}

impl From<MsgKey> for ConsistentHashKey {
  fn from(key: MsgKey) -> Self {
    Self::from(format!("MsgKey({})", key.name))
  }
}

type TestWorld = (ActorSystem, ActorRef, Arc<Mutex<Vec<Message>>>, Arc<Mutex<Vec<DeadLetter>>>);

fn new_system(name: &str, deployments: &[(&str, DeploymentSection)]) -> TestWorld {
  let mut system = if deployments.is_empty() {
    ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
  } else {
    let deployer =
      Deployer::from_sections(deployments.iter().map(|(path, section)| (String::from(*path), section.clone())))
        .expect("valid deployments");
    ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().with_setup(deployer))
  };
  let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
  let probe = system.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  let letters: Arc<Mutex<Vec<DeadLetter>>> = Arc::default();
  let collector = system.function_ref("dead-letter-collector", {
    let letters = letters.clone();
    move |_, message| letters.lock().unwrap().push(message.downcast_ref::<DeadLetter>().unwrap().clone())
  });
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()));
  (system, probe, replies, letters)
}

// Pekko's `virtualNodesFactor must be >= 1` (ConsistentHash.scala:43): the
// parameter is a `NonZeroU32`, so no ring with a factor of 0 can be built, and
// the smallest factor is accepted.
#[test]
fn consistent_hash_accepts_the_smallest_virtual_nodes_factor() {
  let ring = ConsistentHash::new(["node-a"], NonZeroU32::MIN);
  assert_eq!(ring.virtual_nodes_factor(), NonZeroU32::MIN);
  assert_eq!(ring.node_for_str("alpha"), Some(&"node-a"));
}

#[test]
fn consistent_hash_is_order_independent_and_updates_on_add_remove() {
  let ring_ab = ConsistentHash::new(["node-a", "node-b", "node-c"], NonZeroU32::new(10).unwrap());
  let ring_cb = ConsistentHash::new(["node-c", "node-b", "node-a"], NonZeroU32::new(10).unwrap());
  for key in ["alpha", "beta", "gamma", "delta", "epsilon"] {
    assert_eq!(ring_ab.node_for_str(key), ring_cb.node_for_str(key));
  }
  let shrunk = ring_ab.remove(&"node-b");
  for key in ["alpha", "beta", "gamma", "delta", "epsilon"] {
    assert_ne!(shrunk.node_for_str(key), Some(&"node-b"));
  }
  let grown = shrunk.add("node-b");
  for key in ["alpha", "beta", "gamma", "delta", "epsilon"] {
    assert_eq!(grown.node_for_str(key), ring_ab.node_for_str(key));
  }
}

#[test]
fn consistent_hashing_pool_selects_by_hashable_and_unwraps_envelope() {
  let (mut system, probe, replies, letters) = new_system("ConsistentHashPoolSpec", &[]);
  let router = system.actor_of(
    Props::new(|| EchoActor)
      .with_router(RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 17 }, 3)),
  );
  system.run_until_idle();

  router.tell(GetRoutees, probe.clone());
  system.run_until_idle();
  let routees = replies.lock().unwrap().pop().expect("GetRoutees reply");
  assert_eq!(routees.downcast_ref::<Routees>().expect("Routees").routees().len(), 3);

  router.tell(Message::from_hashable(KeyedMsg { key: ConsistentHashKey::from("a") }), probe.clone());
  system.run_until_idle();
  let dest_a = replies.lock().unwrap().pop().expect("reply A").downcast_ref::<ActorRef>().expect("ActorRef").clone();

  router.tell(ConsistentHashableEnvelope::new("AA", "a"), probe.clone());
  system.run_until_idle();
  let dest_env = replies
    .lock()
    .unwrap()
    .pop()
    .expect("envelope reply")
    .downcast_ref::<ActorRef>()
    .expect("envelope stripped before routee")
    .clone();
  assert_eq!(dest_a, dest_env);

  router.tell("unmapped-plain-message", probe);
  system.run_until_idle();
  assert!(replies.lock().unwrap().is_empty());
  assert_eq!(letters.lock().unwrap().len(), 1);
}

#[test]
fn consistent_hashing_pool_uses_hash_mapping_and_deployment_fallback() {
  let section = DeploymentSection {
    router: RouterSelection::ConsistentHashingPool.into(),
    nr_of_instances: NumberOfInstances::Value(5).into(),
    ..DeploymentSection::empty()
  };
  let (mut system, probe, replies, _letters) = new_system("ConsistentHashMappingSpec", &[("/router2", section)]);

  let mapping = ConsistentHashMapping::new(|message| {
    message.downcast_ref::<MappedMsg>().map(|msg| ConsistentHashKey::from(msg.key.as_str()))
  });
  let router = system
    .actor_of_named(
      Props::new(|| EchoActor).with_router(
        RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 0 }, 1).with_hash_mapping(mapping),
      ),
      "router2",
    )
    .expect("router2 created");
  system.run_until_idle();

  router.tell(GetRoutees, probe.clone());
  system.run_until_idle();
  let routees = replies.lock().unwrap().pop().expect("GetRoutees reply");
  assert_eq!(routees.downcast_ref::<Routees>().expect("Routees").routees().len(), 5);

  router.tell(MappedMsg { key: String::from("key-1") }, probe.clone());
  system.run_until_idle();
  let dest_mapped = replies.lock().unwrap().pop().expect("mapped reply").downcast_ref::<ActorRef>().unwrap().clone();

  router.tell(ConsistentHashableEnvelope::new("payload", "key-1"), probe);
  system.run_until_idle();
  let dest_env = replies.lock().unwrap().pop().expect("env reply").downcast_ref::<ActorRef>().unwrap().clone();
  assert_eq!(dest_mapped, dest_env);
}

#[test]
fn consistent_hashing_group_routes_and_broadcasts_and_from_config_works() {
  let group_section = DeploymentSection {
    router: RouterSelection::ConsistentHashingGroup.into(),
    routees_paths: vec![String::from("/user/w1"), String::from("/user/w2"), String::from("/user/w3")].into(),
    ..DeploymentSection::empty()
  };
  let (mut system, probe, replies, _letters) =
    new_system("ConsistentHashGroupSpec", &[("/group-from-config", group_section)]);
  let w1 = system.actor_of_named(Props::new(|| EchoActor), "w1").expect("w1");
  let w2 = system.actor_of_named(Props::new(|| EchoActor), "w2").expect("w2");
  let w3 = system.actor_of_named(Props::new(|| EchoActor), "w3").expect("w3");
  system.run_until_idle();

  let paths = vec![w1.path().to_string(), w2.path().to_string(), w3.path().to_string()];
  let mapping = ConsistentHashMapping::new(|message| {
    message.downcast_ref::<MappedMsg>().map(|msg| ConsistentHashKey::from(msg.key.as_str()))
  });
  let group = system.actor_of(Props::empty().with_group_router(
    GroupRouterConfig::new(GroupKind::ConsistentHashing { virtual_nodes_factor: 10 }, paths).with_hash_mapping(mapping),
  ));
  system.run_until_idle();

  group.tell(MappedMsg { key: String::from("group-k") }, probe.clone());
  group.tell(ConsistentHashableEnvelope::new("v", "group-k"), probe.clone());
  system.run_until_idle();
  let items = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(items.len(), 2);
  assert_eq!(items[0].downcast_ref::<ActorRef>().unwrap(), items[1].downcast_ref::<ActorRef>().unwrap());

  group.tell(Broadcast::new("ping"), probe.clone());
  system.run_until_idle();
  assert_eq!(replies.lock().unwrap().drain(..).count(), 3);

  let from_cfg = system
    .actor_of_named(Props::empty().with_from_config(FromConfig::default()), "group-from-config")
    .expect("from_cfg");
  system.run_until_idle();
  from_cfg.tell(ConsistentHashableEnvelope::new("hello", "k"), probe);
  system.run_until_idle();
  assert_eq!(replies.lock().unwrap().len(), 1);
}

#[test]
fn consistent_hashing_unwraps_only_outer_envelope_preserving_inner_broadcast() {
  let (mut system, probe, replies, _letters) = new_system("ConsistentHashNestedBroadcastSpec", &[]);
  struct InspectActor;
  impl Actor for InspectActor {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let sender = context.sender();
      context.tell(&sender, message.is::<Broadcast>());
      Ok(())
    }
  }
  let router = system.actor_of(
    Props::new(|| InspectActor)
      .with_router(RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 10 }, 2)),
  );
  system.run_until_idle();

  router.tell(ConsistentHashableEnvelope::new(Broadcast::new("inner"), "key-b"), probe);
  system.run_until_idle();

  let got = replies.lock().unwrap().pop().expect("routee reply");
  assert_eq!(got.downcast_ref::<bool>(), Some(&true));
}

/// Asks `router` for its routees and returns how many it has.
fn routee_count(system: &mut ActorSystem, router: &ActorRef, probe: &ActorRef, replies: &Mutex<Vec<Message>>) -> usize {
  router.tell(GetRoutees, probe.clone());
  system.run_until_idle();
  let reply = replies.lock().unwrap().pop().expect("a reply to GetRoutees");
  reply.downcast_ref::<Routees>().expect("Routees").routees().len()
}

/// Sends `message` to `router` and returns the routee that answers.
fn destination(
  system: &mut ActorSystem,
  router: &ActorRef,
  message: Message,
  probe: &ActorRef,
  replies: &Mutex<Vec<Message>>,
) -> ActorRef {
  router.tell(message, probe.clone());
  system.run_until_idle();
  let mut received = replies.lock().unwrap();
  assert_eq!(received.len(), 1, "one routee answers");
  let reply = received.pop().expect("one reply");
  reply.downcast_ref::<ActorRef>().expect("the routee, not a report of an unexpected envelope").clone()
}

/// The system of the original's configuration with `router1`.
fn upstream_world() -> (TestWorld, ActorRef) {
  let section = |instances, virtual_nodes_factor| DeploymentSection {
    router: RouterSelection::ConsistentHashingPool.into(),
    nr_of_instances: NumberOfInstances::Value(instances).into(),
    virtual_nodes_factor,
    ..DeploymentSection::empty()
  };
  let deployments =
    [("/router1", section(3, 17.into())), ("/router2", section(5, DeploymentSection::empty().virtual_nodes_factor))];
  let mut world = new_system("ConsistentHashingRouterSpec", &deployments);
  let props = Props::new(|| EchoActor).with_from_config(FromConfig::default());
  let router1 = world.0.actor_of_named(props, "router1").expect("router1");
  world.0.run_until_idle();
  (world, router1)
}

/// The keys of the original, each with the message that its envelope carries.
fn upstream_keys() -> [(ConsistentHashKey, &'static str); 3] {
  [("a".into(), "AA"), (17.into(), "BB"), (MsgKey { name: "c" }.into(), "CC")]
}

// consistent hashing router must "create routees from configuration"
#[test]
fn create_routees_from_configuration() {
  let ((mut system, probe, replies, _letters), router1) = upstream_world();
  assert_eq!(routee_count(&mut system, &router1, &probe, &replies), 3);
}

// consistent hashing router must "select destination based on consistentHashKey of the message"
#[test]
fn select_destination_based_on_consistent_hash_key_of_the_message() {
  let ((mut system, probe, replies, _letters), router1) = upstream_world();
  for (key, data) in upstream_keys() {
    let hashable = Message::from_hashable(KeyedMsg { key: key.clone() });
    let expected = destination(&mut system, &router1, hashable, &probe, &replies);
    let envelope = Message::new(ConsistentHashableEnvelope::new(data, key));
    assert_eq!(destination(&mut system, &router1, envelope, &probe, &replies), expected, "{data}");
  }
}

// consistent hashing router must "select destination with defined hashMapping"
#[test]
fn select_destination_with_defined_hash_mapping() {
  struct Msg2 {
    key: ConsistentHashKey,
  }
  let ((mut system, probe, replies, _letters), _router1) = upstream_world();
  let mapping = ConsistentHashMapping::new(|message| message.downcast_ref::<Msg2>().map(|msg| msg.key.clone()));
  let pool = RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 0 }, 1).with_hash_mapping(mapping);
  let router2 = system.actor_of_named(Props::new(|| EchoActor).with_router(pool), "router2").expect("router2");
  system.run_until_idle();
  assert_eq!(routee_count(&mut system, &router2, &probe, &replies), 5, "the configuration wins over the pool");

  for (key, data) in upstream_keys() {
    let expected = destination(&mut system, &router2, Message::new(Msg2 { key: key.clone() }), &probe, &replies);
    let envelope = Message::new(ConsistentHashableEnvelope::new(data, key));
    assert_eq!(destination(&mut system, &router2, envelope, &probe, &replies), expected, "{data}");
  }
}

// Pekko hashes a key that is neither bytes nor a string over the bytes its
// serializer writes (`ConsistentHashing.scala:236`). `LongSerializer` and
// `IntSerializer` write the low byte first (`PrimitiveSerializers.scala:42-52, 80-90`).
#[test]
fn an_integer_key_is_hashed_over_the_bytes_of_pekkos_primitive_serializers() {
  let bytes = |key: ConsistentHashKey| match key {
    | ConsistentHashKey::Bytes(bytes) => bytes,
    | ConsistentHashKey::String(text) => panic!("an integer key became the string {text:?}"),
  };
  assert_eq!(bytes(17_i32.into()), [17, 0, 0, 0]);
  assert_eq!(bytes(0x0102_0304_i32.into()), [4, 3, 2, 1]);
  assert_eq!(bytes((-2_i32).into()), [0xfe, 0xff, 0xff, 0xff]);
  assert_eq!(bytes(0x0102_0304_u32.into()), [4, 3, 2, 1]);
  assert_eq!(bytes(0x0102_0304_0506_0708_i64.into()), [8, 7, 6, 5, 4, 3, 2, 1]);
  assert_eq!(bytes((-2_i64).into()), [0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
  assert_eq!(bytes(0x0102_0304_0506_0708_u64.into()), [8, 7, 6, 5, 4, 3, 2, 1]);
}

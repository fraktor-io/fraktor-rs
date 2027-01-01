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

//! The text that places a routee in the ring of a consistent-hashing router (`ConsistentHashing.scala:443-457`), and
//! where a router takes the address in it from (`:173-184`).

use std::{
  collections::BTreeSet,
  num::NonZeroU32,
  sync::{Arc, Mutex},
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{deploy::GroupKind, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
  routing::{
    consistent_hashing::{
      ConsistentHashMapping, ConsistentHashableEnvelope, ConsistentHashingRoutingLogic, ConsistentRoutee,
    },
    router_config::{GroupRouterConfig, PoolKind, RouterConfig},
    selection::SelectedRoutee,
    ConsistentHash, Routee, RoutingLogic,
  },
};

use super::{
  consistent_hashing_router_spec::{client, ring, selections, KEYS},
  ProviderHost,
};
use crate::{local_system, LOCAL_ECHO};

/// `ConsistentHashing.scala:446-456`, `ActorSelection.scala:130`. The anchor of a remote selection is a root, whose
/// path ends with a `/`.
#[test]
fn a_remote_routee_is_named_by_its_own_address() {
  let host = local_system();
  let names: BTreeSet<String> =
    selections(&host).into_iter().map(|routee| ConsistentRoutee::new(routee, client("client1")).to_string()).collect();
  let expected = [1, 2, 3].map(|server| format!("fraktor://Sys@server{server}:7355//user/a/b"));
  assert_eq!(names, expected.into());
}

/// `ConsistentHashing.scala:447, 453`. Without the address, routers on two nodes would name the local routee of one
/// and the remote one of the other differently, and their rings would differ.
#[test]
fn a_local_routee_is_named_by_the_address_of_its_system() {
  let host = local_system();
  let own = ProviderHost::own_address();
  let named = |routee, address: &Address| ConsistentRoutee::new(routee, address.clone()).to_string();
  assert_eq!(host.echo.path().to_string(), "fraktor://own/user/echo");
  assert_eq!(named(Routee::ActorRef(host.echo.clone()), &own), LOCAL_ECHO);
  let selection = host.system.actor_selection_from_string("/user/echo");
  assert_eq!(named(Routee::ActorSelection(selection), &own), "fraktor://own@127.0.0.1:25520//user/echo");
}

/// A router in this system and one elsewhere that knows the same routees choose alike.
#[test]
fn a_local_routee_has_the_same_place_in_the_ring_of_another_system() {
  let host = local_system();
  let peer = local_system();
  let far = |host: &ProviderHost, name: &str| {
    Routee::ActorRef(host.provider().resolve_actor_ref_str(&format!("fraktor://peer@{name}:25521/user/echo")))
  };
  // The peer reaches the echo of `host` by a reference with an address.
  let here = [Routee::ActorRef(host.echo.clone()), far(&host, "a"), far(&host, "b")];
  let texts = |routees: &[Routee], address: &Address| -> Vec<String> {
    routees.iter().map(|routee| ConsistentRoutee::new(routee.clone(), address.clone()).to_string()).collect()
  };
  let own = host.provider().default_address().expect("the transport listens").clone();
  assert_eq!(texts(&here, &own)[0], LOCAL_ECHO);
  assert_eq!(texts(&here[1..], &own), texts(&[far(&peer, "a"), far(&peer, "b")], &client("client2")));

  let logic = ConsistentHashingRoutingLogic::new(&host.system, 10, ConsistentHashMapping::empty());
  let ring = ring(&here, &own);
  for key in KEYS {
    let message = Message::new(ConsistentHashableEnvelope::new((), key));
    let SelectedRoutee::Owned(chosen) = logic.select(&message, &here) else { panic!("`{key}` has a routee") };
    assert_eq!(Some(&chosen), ring.node_for_str(key).map(ConsistentRoutee::routee), "{key}");
  }
}

/// Notes its name for each message.
struct Named(Arc<Mutex<Vec<String>>>);

impl Actor for Named {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("no panic").push(context.self_ref().path().name().to_owned());
    Ok(())
  }
}

/// The routers of a system take its address from the provider. Each key goes to the routee that a ring of the full
/// texts gives, and the texts without the address would give another one for some key.
#[test]
fn a_pool_and_a_group_place_their_routees_by_the_address_of_the_provider() {
  let mut host = local_system();
  let told = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&told);
  let props = Props::new(move || Named(Arc::clone(&noted)));
  let hashing = PoolKind::ConsistentHashing { virtual_nodes_factor: 10 };
  let pool = host.system.actor_of_named(props.with_router(RouterConfig::new(hashing, 4)), "pool").expect("a free name");
  let names = ["$a", "$b", "$c", "$d"];
  let paths = names.map(|name| format!("/user/pool/{name}")).to_vec();
  let hashing = GroupKind::ConsistentHashing { virtual_nodes_factor: 10 };
  let group = Props::empty().with_group_router(GroupRouterConfig::new(hashing, paths));
  let group = host.system.actor_of_named(group, "group").expect("a free name");
  let keys: Vec<String> = (0..20).map(|key| format!("key-{key}")).collect();

  for (router, own, bare) in [
    (pool, "fraktor://own@127.0.0.1:25520/", "fraktor://own/"),
    (group, "fraktor://own@127.0.0.1:25520//", "fraktor://own//"),
  ] {
    for key in &keys {
      router.tell(ConsistentHashableEnvelope::new((), key.as_str()), router.no_sender());
    }
    host.settle("remoting-terminator");
    let chosen = told.lock().expect("no panic").split_off(0);
    let expected = |address: &str| -> Vec<String> {
      let texts = names.map(|name| format!("{address}user/pool/{name}"));
      let ring = ConsistentHash::new(texts, NonZeroU32::new(10).expect("a positive factor"));
      let name = |text: &String| text.rsplit('/').next().expect("a name").to_owned();
      keys.iter().map(|key| name(ring.node_for_str(key).expect("a routee"))).collect()
    };
    // The routees run one after another, so only the number of messages for each of them is known.
    let count = |all: &[String]| names.map(|name| all.iter().filter(|chosen| *chosen == name).count());
    assert_eq!(count(&chosen), count(&expected(own)));
    assert_ne!(count(&chosen), count(&expected(bare)), "the keys tell the two texts apart");
  }
}

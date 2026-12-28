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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/RemoteConsistentHashingRouterSpec.scala`.
//!
//! The transport of these tests speaks `fraktor`, so the addresses have that protocol and not `pekko`.

use std::num::NonZeroU32;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::routing::{consistent_hashing::ConsistentRoutee, ConsistentHash, Routee};

use super::ProviderHost;
use crate::local_system;

pub(super) const KEYS: [&str; 7] = ["A", "B", "C", "D", "E", "F", "G"];

pub(super) fn client(host: &str) -> Address {
  Address::with_host_port("fraktor", "Sys", host, 7355)
}

pub(super) fn ring(routees: &[Routee], self_address: &Address) -> ConsistentHash<ConsistentRoutee> {
  let entries = routees.iter().map(|routee| ConsistentRoutee::new(routee.clone(), self_address.clone()));
  ConsistentHash::new(entries, NonZeroU32::new(10).expect("a positive factor"))
}

pub(super) fn selections(host: &ProviderHost) -> Vec<Routee> {
  let path = |server: u32| format!("fraktor://Sys@server{server}:7355/user/a/b");
  (1..=3).map(|server| Routee::ActorSelection(host.system.actor_selection_from_string(&path(server)))).collect()
}

/// "use same hash ring independent of self address" (`:36-52`).
#[test]
fn use_same_hash_ring_independent_of_self_address() {
  let host = local_system();
  let routees = selections(&host);
  let (ring1, ring2) = (ring(&routees, &client("client1")), ring(&routees, &client("client2")));
  let chosen = |ring: &ConsistentHash<ConsistentRoutee>| {
    KEYS.map(|key| ring.node_for_str(key).expect("a routee").routee().clone())
  };
  assert_eq!(chosen(&ring1), chosen(&ring2));
}

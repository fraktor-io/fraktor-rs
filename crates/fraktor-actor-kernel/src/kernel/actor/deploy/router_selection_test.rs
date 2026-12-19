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

use alloc::string::ToString;

use super::RouterSelection;

const ROUTER_MAPPINGS: &[(RouterSelection, &str, &str)] = &[
  (RouterSelection::FromCode, "from-code", "org.apache.pekko.routing.NoRouter"),
  (RouterSelection::RoundRobinPool, "round-robin-pool", "org.apache.pekko.routing.RoundRobinPool"),
  (RouterSelection::RoundRobinGroup, "round-robin-group", "org.apache.pekko.routing.RoundRobinGroup"),
  (RouterSelection::RandomPool, "random-pool", "org.apache.pekko.routing.RandomPool"),
  (RouterSelection::RandomGroup, "random-group", "org.apache.pekko.routing.RandomGroup"),
  (RouterSelection::BalancingPool, "balancing-pool", "org.apache.pekko.routing.BalancingPool"),
  (RouterSelection::SmallestMailboxPool, "smallest-mailbox-pool", "org.apache.pekko.routing.SmallestMailboxPool"),
  (RouterSelection::BroadcastPool, "broadcast-pool", "org.apache.pekko.routing.BroadcastPool"),
  (RouterSelection::BroadcastGroup, "broadcast-group", "org.apache.pekko.routing.BroadcastGroup"),
  (
    RouterSelection::ScatterGatherPool,
    "scatter-gather-pool",
    "org.apache.pekko.routing.ScatterGatherFirstCompletedPool",
  ),
  (
    RouterSelection::ScatterGatherGroup,
    "scatter-gather-group",
    "org.apache.pekko.routing.ScatterGatherFirstCompletedGroup",
  ),
  (RouterSelection::TailChoppingPool, "tail-chopping-pool", "org.apache.pekko.routing.TailChoppingPool"),
  (RouterSelection::TailChoppingGroup, "tail-chopping-group", "org.apache.pekko.routing.TailChoppingGroup"),
  (RouterSelection::ConsistentHashingPool, "consistent-hashing-pool", "org.apache.pekko.routing.ConsistentHashingPool"),
  (
    RouterSelection::ConsistentHashingGroup,
    "consistent-hashing-group",
    "org.apache.pekko.routing.ConsistentHashingGroup",
  ),
];

#[test]
fn short_names_and_fqcns_keep_the_builtin_router_mapping() {
  for (selection, short, fqcn) in ROUTER_MAPPINGS {
    assert_eq!(&RouterSelection::from_setting(short), selection, "short name {short}");
    assert_eq!(selection.fqcn(), *fqcn, "fqcn of {short}");
    if *selection == RouterSelection::FromCode {
      assert_eq!(&RouterSelection::from_setting(fqcn), &RouterSelection::Custom(fqcn.to_string()));
    } else {
      assert_eq!(&RouterSelection::from_setting(fqcn), selection, "fqcn {fqcn}");
    }
  }
}

#[test]
fn unknown_router_names_stay_custom() {
  assert_eq!(RouterSelection::from_setting("my.Router"), RouterSelection::Custom("my.Router".to_string()));
  assert_eq!(RouterSelection::Custom("my.Router".to_string()).fqcn(), "my.Router");
}

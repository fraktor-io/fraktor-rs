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

use super::RouterFallback;
use crate::routing::RouterFamily;

const ALL: [RouterFamily; 8] = [
  RouterFamily::NoRouter,
  RouterFamily::Pool,
  RouterFamily::BalancingPool,
  RouterFamily::ConsistentHashingPool,
  RouterFamily::FromConfig,
  RouterFamily::Group,
  RouterFamily::ConsistentHashingGroup,
  RouterFamily::Custom,
];

#[test]
fn no_router_gives_the_fallback_whatever_it_is() {
  for fallback in ALL {
    assert_eq!(RouterFallback::decide(RouterFamily::NoRouter, fallback), RouterFallback::TakeFallback);
  }
}

#[test]
fn a_pool_fills_what_it_leaves_unset_only_from_a_pool() {
  for fallback in ALL {
    let expected = if fallback.is_pool() {
      RouterFallback::FillUnset { resizer: true, hash_mapping: false }
    } else {
      RouterFallback::KeepPreferred
    };
    assert_eq!(RouterFallback::decide(RouterFamily::Pool, fallback), expected, "{fallback:?}");
  }
}

#[test]
fn a_balancing_pool_takes_no_resizer() {
  assert_eq!(
    RouterFallback::decide(RouterFamily::BalancingPool, RouterFamily::Pool),
    RouterFallback::FillUnset { resizer: false, hash_mapping: false }
  );
  assert_eq!(RouterFallback::decide(RouterFamily::BalancingPool, RouterFamily::Group), RouterFallback::KeepPreferred);
}

#[test]
fn consistent_hashing_refuses_a_router_of_another_kind() {
  for fallback in [RouterFamily::Pool, RouterFamily::BalancingPool, RouterFamily::Group, RouterFamily::Custom] {
    assert_eq!(RouterFallback::decide(RouterFamily::ConsistentHashingPool, fallback), RouterFallback::Refuse);
    assert_eq!(RouterFallback::decide(RouterFamily::ConsistentHashingGroup, fallback), RouterFallback::Refuse);
  }
  assert_eq!(
    RouterFallback::decide(RouterFamily::ConsistentHashingPool, RouterFamily::ConsistentHashingPool),
    RouterFallback::FillUnset { resizer: true, hash_mapping: true }
  );
  assert_eq!(
    RouterFallback::decide(RouterFamily::ConsistentHashingGroup, RouterFamily::ConsistentHashingGroup),
    RouterFallback::TakeHashMapping
  );
  assert_eq!(
    RouterFallback::decide(RouterFamily::ConsistentHashingGroup, RouterFamily::FromConfig),
    RouterFallback::KeepPreferred
  );
}

#[test]
fn from_config_groups_and_custom_routers_keep_themselves() {
  for preferred in [RouterFamily::FromConfig, RouterFamily::Group, RouterFamily::Custom] {
    for fallback in ALL {
      assert_eq!(RouterFallback::decide(preferred, fallback), RouterFallback::KeepPreferred);
    }
  }
}

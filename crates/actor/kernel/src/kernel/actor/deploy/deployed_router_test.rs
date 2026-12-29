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

use alloc::{
  format,
  string::{String, ToString},
  vec,
};

use super::DeployedRouter;
use crate::kernel::actor::deploy::DefaultResizer;
use crate::kernel::actor::deploy::Deploy;
use crate::kernel::actor::deploy::DeployedResizer;
use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::actor::deploy::OptimalSizeExploringResizerSection;
use crate::kernel::actor::supervision::RestartLimit;
use crate::kernel::actor::supervision::RestartWindow;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::Props;
use crate::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use crate::kernel::routing::router_config::FromConfig;
use crate::kernel::routing::router_config::GroupRouterConfig;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::router_config::RouterConfig;
use crate::kernel::routing::DefaultOptimalSizeExploringResizer;
use crate::kernel::sync::Arc;

fn section_pool(nr_of_instances: i32) -> DeployedRouter {
  DeployedRouter::Pool {
    kind: PoolKind::RoundRobin,
    nr_of_instances,
    resizer: None,
    use_pool_dispatcher: false,
    routee_placement: None,
  }
}

fn code_pool(nr_of_instances: usize) -> RouterConfig {
  RouterConfig::new(PoolKind::RoundRobin, nr_of_instances)
}

// A section's `RoundRobinPool(3)` is the `RoundRobinPool(3)` built in code: the
// default strategy and head dispatcher, whether the code names the default
// dispatcher or none (`Dispatchers.DefaultDispatcherId`).
#[test]
fn a_section_pool_equals_the_pool_built_in_code_and_equality_is_transitive() {
  let read = section_pool(3);
  let unnamed = DeployedRouter::PoolConfig(code_pool(3));
  let named = DeployedRouter::PoolConfig(code_pool(3).with_router_dispatcher(DEFAULT_DISPATCHER_ID));

  for (left, right) in [(&read, &unnamed), (&read, &named), (&unnamed, &named)] {
    assert_eq!(left, right);
    assert_eq!(right, left);
  }
  assert_eq!(read, read.clone());
}

#[test]
fn another_head_dispatcher_strategy_size_or_resizer_is_another_pool() {
  let read = section_pool(3);
  let others = [
    code_pool(3).with_router_dispatcher("other-dispatcher"),
    code_pool(3).with_supervisor_strategy(SupervisorStrategy::one_for_one_with_window(
      RestartLimit::new(3),
      RestartWindow::Unbounded,
    )),
    code_pool(4),
    code_pool(3).with_resizer(DefaultResizer::defaults()),
    code_pool(3).with_pool_dispatcher(true),
  ];
  for other in others {
    let other = DeployedRouter::PoolConfig(other);
    assert_ne!(read, other);
    assert_ne!(other, read);
  }
}

#[test]
fn a_section_resizer_equals_the_same_resizer_built_in_code() {
  let read = DeployedRouter::Pool {
    kind: PoolKind::Random,
    nr_of_instances: 2,
    resizer: Some(DeployedResizer::Default(DefaultResizer::defaults())),
    use_pool_dispatcher: true,
    routee_placement: None,
  };
  let built =
    RouterConfig::new(PoolKind::Random, 2).with_resizer(DefaultResizer::defaults()).with_pool_dispatcher(true);

  assert_eq!(read, DeployedRouter::PoolConfig(built));
}

// A size below zero is kept as written in both shapes, and is not zero.
#[test]
fn a_negative_size_reads_back_as_written() {
  let DeployedRouter::PoolConfig(pool) = section_pool(-1).in_code() else {
    panic!("a section pool turns into a pool built in code");
  };

  assert_eq!((pool.nr_of_instances, pool.negative_nr_of_instances()), (0, Some(-1)));
  assert_eq!(section_pool(-1), DeployedRouter::PoolConfig(pool));
  assert_ne!(section_pool(-1), section_pool(0));
  assert_ne!(section_pool(-1), section_pool(-2));
  assert_ne!(DeployedRouter::PoolConfig(code_pool(0)), section_pool(-1));
}

#[test]
fn a_section_group_equals_the_group_built_in_code() {
  let paths = vec![String::from("/user/a"), String::from("/user/b")];
  let read = DeployedRouter::Group { kind: GroupKind::RoundRobin, paths: paths.clone() };
  let unnamed = DeployedRouter::GroupConfig(GroupRouterConfig::new(GroupKind::RoundRobin, paths.clone()));
  let named = DeployedRouter::GroupConfig(
    GroupRouterConfig::new(GroupKind::RoundRobin, paths.clone()).with_router_dispatcher(DEFAULT_DISPATCHER_ID),
  );
  let other = DeployedRouter::GroupConfig(
    GroupRouterConfig::new(GroupKind::RoundRobin, paths).with_router_dispatcher("other-dispatcher"),
  );

  for (left, right) in [(&read, &unnamed), (&read, &named), (&unnamed, &named)] {
    assert_eq!(left, right);
    assert_eq!(right, left);
  }
  assert_ne!(read, other);
}

#[test]
fn routers_of_different_kinds_differ() {
  let kinds = [
    DeployedRouter::NoRouter,
    section_pool(3),
    DeployedRouter::Group { kind: GroupKind::RoundRobin, paths: vec![] },
    DeployedRouter::FromConfig(FromConfig::default()),
  ];
  for (i, left) in kinds.iter().enumerate() {
    for (j, right) in kinds.iter().enumerate() {
      assert_eq!(left == right, i == j, "{left:?} {right:?}");
    }
  }
}

fn exploring_pool() -> DeployedRouter {
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection::default())
    .expect("the default section is valid");
  DeployedRouter::Pool {
    kind: PoolKind::RoundRobin,
    nr_of_instances: 2,
    resizer: Some(DeployedResizer::OptimalSizeExploring(resizer)),
    use_pool_dispatcher: false,
    routee_placement: None,
  }
}

// A section pool with an optimal-size-exploring resizer reads back equal from
// the props it was layered over, and each layering takes a fresh resizer, as
// each router the section heads explores on its own.
#[test]
fn an_exploring_resizer_reads_back_equal_and_is_fresh_for_each_layering() {
  let deploy = Deploy { router: exploring_pool(), ..Deploy::default() };

  let first = Props::empty().with_deploy(&deploy).expect("the routers layer");
  let second = Props::empty().with_deploy(&deploy).expect("the routers layer");
  let shared = first.clone();

  assert_eq!(first.deploy().router, deploy.router);
  let resizer = |props: &Props| props.router().and_then(RouterConfig::shared_resizer).cloned().expect("a resizer");
  assert!(!Arc::ptr_eq(&resizer(&first), &resizer(&second)), "each layering explores on its own");
  assert!(Arc::ptr_eq(&resizer(&first), &resizer(&shared)), "one recipe shares its pool");
}

// `ConsistentHashingPool.withFallback` and `ConsistentHashingGroup.withFallback` take `FromConfig`,
// `NoRouter` and their own kind, and refuse every other router (`ConsistentHashing.scala:357-361, 427-431`).
#[test]
fn a_consistent_hashing_router_layers_over_its_own_kind_only() {
  let hashing_pool = || RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 0 }, 2);
  let group = |kind| GroupRouterConfig::new(kind, vec![String::from("/user/a")]);
  let hashing_group = || group(GroupKind::ConsistentHashing { virtual_nodes_factor: 0 });
  let pool = Deploy { router: DeployedRouter::PoolConfig(hashing_pool()), ..Deploy::default() };
  let paths = Deploy { router: DeployedRouter::GroupConfig(hashing_group()), ..Deploy::default() };
  let refusal = |props: &Props, deploy: &Deploy| props.clone().with_deploy(deploy).err().map(|error| error.to_string());

  for props in [Props::empty(), Props::empty().with_from_config(FromConfig::default())] {
    assert_eq!((refusal(&props, &pool), refusal(&props, &paths)), (None, None));
  }
  let others = [
    Props::empty().with_router(code_pool(2)),
    Props::empty().with_router(RouterConfig::new(PoolKind::Balancing, 2)),
    Props::empty().with_group_router(group(GroupKind::RoundRobin)),
  ];
  for props in &others {
    for (deploy, expected) in [(&pool, "ConsistentHashingPool"), (&paths, "ConsistentHashingGroup")] {
      let refusal = refusal(props, deploy).expect("another kind of router is refused");
      assert!(refusal.starts_with(&format!("Expected {expected}, got [")), "{refusal}");
      assert_eq!(props.clone().with_replaced_deploy(deploy).deploy().router, deploy.router);
    }
  }
  let own_pool = Props::empty().with_router(hashing_pool());
  let own_group = Props::empty().with_group_router(hashing_group());
  assert_eq!((refusal(&own_pool, &pool), refusal(&own_group, &paths)), (None, None));
  assert!(refusal(&own_pool, &paths).is_some_and(|message| message.starts_with("Expected ConsistentHashingGroup")));
  assert!(refusal(&own_group, &pool).is_some_and(|message| message.starts_with("Expected ConsistentHashingPool")));
}

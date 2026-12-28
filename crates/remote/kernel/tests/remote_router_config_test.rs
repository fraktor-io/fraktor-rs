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

//! What `RemoteRouterConfig.scala` does with the nodes of a pool.

extern crate fraktor_remote_testkit;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{DefaultResizer, Deploy, DeployedRouter},
    Props,
  },
  routing::router_config::{FromConfig, PoolKind, RouterConfig},
};
use fraktor_remote_kernel::kernel::{remote_deployer::RemoteScope, routing::RemoteRouterConfig};

fn on(host: &str) -> Address {
  Address::with_host_port("pekko", "sys", host, 7355)
}

fn local() -> RouterConfig {
  RouterConfig::new(PoolKind::RoundRobin, 3)
}

fn remote(local: RouterConfig, hosts: &[&str]) -> RouterConfig {
  RemoteRouterConfig::new(local, hosts.iter().copied().map(on).collect()).expect("there are nodes").into()
}

/// The name and the host of the next routee.
fn next(pool: &RouterConfig) -> (String, String) {
  let placement = pool.routee_placement().expect("a remote pool");
  let (name, deploy) = placement.next_routee_deploy(DeployedRouter::NoRouter);
  let scope = deploy.scope.given().expect("a scope").downcast_ref::<RemoteScope>().expect("a remote scope");
  (name, scope.node.host().expect("a host").to_owned())
}

fn layered(preferred: RouterConfig, recipe: Props) -> Result<RouterConfig, String> {
  let deploy = Deploy { router: DeployedRouter::PoolConfig(preferred), ..Deploy::default() };
  let props = recipe.with_deploy(&deploy).map_err(|error| error.to_string())?;
  Ok(props.router().expect("a pool").clone())
}

fn over(preferred: RouterConfig, fallback: RouterConfig) -> Result<RouterConfig, String> {
  layered(preferred, Props::empty().with_router(fallback))
}

/// `:44`.
#[test]
fn a_remote_pool_needs_a_node() {
  let error = RemoteRouterConfig::new(local(), Vec::new()).expect_err("no nodes");
  assert_eq!(error.to_string(), "Must specify list of remote target.nodes");
}

/// `:49-68`. The names count on, and the nodes come again in their order.
#[test]
fn routees_take_the_nodes_in_turn_and_clones_share_the_turn() {
  let pool = remote(local(), &["b", "a", "b"]);
  let clone = pool.clone();
  let made: Vec<_> = [&pool, &pool, &clone, &pool, &clone].into_iter().map(next).collect();
  let expected = [("c1", "b"), ("c2", "a"), ("c3", "b"), ("c4", "b"), ("c5", "a")];
  assert_eq!(made, expected.map(|(name, host)| (name.to_owned(), host.to_owned())));
}

/// `:60-63`: the deployment has the router of the recipe, and nothing else.
#[test]
fn the_deployment_of_a_routee_keeps_the_router_of_its_recipe() {
  let router = DeployedRouter::PoolConfig(local());
  let pool = remote(local(), &["a"]);
  let (_, deploy) = pool.routee_placement().expect("a remote pool").next_routee_deploy(router.clone());
  assert_eq!(deploy, Deploy { router, scope: RemoteScope { node: on("a") }.into(), ..Deploy::default() });
}

#[test]
fn remote_pools_are_equal_by_their_local_pool_and_their_nodes() {
  let pool = remote(local(), &["a", "b"]);
  let same = remote(local(), &["a", "b"]);
  next(&pool);
  assert_eq!(pool, same, "the routees that were made do not count");
  assert_ne!(pool, remote(local(), &["b", "a"]));
  assert_ne!(pool, remote(RouterConfig::new(PoolKind::Random, 3), &["a", "b"]));
  assert_ne!(pool, local());
  assert_ne!(local(), pool);
}

/// `:91-92`. A remote pool stays one, takes what the other pool sets, and begins at its first node again.
#[test]
fn a_remote_pool_is_layered_over_the_local_pool_of_the_other_router() {
  let resized = || local().with_resizer(DefaultResizer::defaults());
  for fallback in [resized(), remote(resized(), &["z"])] {
    let pool = remote(local(), &["a", "b"]);
    next(&pool);
    let result = over(pool.clone(), fallback).expect("they layer");
    assert_eq!(result, remote(resized(), &["a", "b"]));
    assert_eq!(next(&result), ("c1".to_owned(), "a".to_owned()));
    assert_eq!(next(&pool), ("c2".to_owned(), "b".to_owned()), "the first pool goes on");
  }
  let plain = layered(remote(local(), &["a"]), Props::empty()).expect("they layer");
  assert_eq!(plain, remote(local(), &["a"]));
}

/// `:88-89`.
#[test]
fn a_remote_pool_around_a_remote_pool_is_no_fallback() {
  let nested = || remote(remote(local(), &["a"]), &["b"]);
  let reason = "RemoteRouterConfig is not allowed to wrap a RemoteRouterConfig".to_owned();
  assert_eq!(over(remote(local(), &["a"]), nested()), Err(reason.clone()));
  assert_eq!(over(nested(), nested()), Err(reason));
  assert_eq!(over(nested(), remote(local(), &["z"])), Ok(nested()), "the preferred router may be one");
  assert_eq!(over(local(), nested()), Ok(local()), "a local pool does not look at it");
}

/// Every other pool sees a remote pool as a `Pool` (`RouterConfig.scala:116-133`, `ConsistentHashing.scala:357-361`).
#[test]
fn a_local_pool_over_a_remote_one_stays_local() {
  let fallback = remote(local().with_resizer(DefaultResizer::defaults()), &["a"]);
  let result = over(local(), fallback).expect("they layer");
  assert_eq!(result, local().with_resizer(DefaultResizer::defaults()));
  assert!(RemoteRouterConfig::from_pool(&result).is_none());
  let hashing = || RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 0 }, 3);
  let refused = over(hashing(), remote(hashing(), &["a"])).expect_err("a remote pool is no ConsistentHashingPool");
  assert!(refused.starts_with("Expected ConsistentHashingPool, got ["), "{refused}");
  assert_eq!(over(remote(hashing(), &["a"]), remote(hashing(), &["b"])), Ok(remote(hashing(), &["a"])));
}

/// The section of a path over a recipe with `FromConfig` (`ActorRefProvider.scala:729-731`).
#[test]
fn a_remote_pool_fills_in_for_from_config() {
  let recipe = Props::empty()
    .with_deploy(&Deploy { router: DeployedRouter::FromConfig(FromConfig::default()), ..Deploy::default() })
    .expect("they layer");
  assert_eq!(layered(remote(local(), &["a"]), recipe), Ok(remote(local(), &["a"])));
}

#[test]
fn a_pool_gives_its_remote_pool_back() {
  let outer = remote(remote(local(), &["a"]), &["b"]);
  let read = RemoteRouterConfig::from_pool(&outer).expect("a remote pool");
  assert_eq!((read.nodes(), read.local()), (&[on("b")][..], &remote(local(), &["a"])));
  assert_eq!(RouterConfig::from(read), outer);
  assert!(RemoteRouterConfig::from_pool(&local()).is_none());
}

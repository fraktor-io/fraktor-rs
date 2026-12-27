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

//! The scope of a deployment on another node (`RemoteDeployer.scala:27-30`), over the scope of a recipe
//! (`Deployer.scala:109-117`) and in the paths of a deployer (`Deployer.scala:252-262`).

extern crate fraktor_remote_testkit;

use fraktor_actor_kernel::kernel::actor::{
  deploy::{Deploy, Deployer, LocalScope},
  Props,
};
use fraktor_actor_kernel_domain::actor::{Address, DeploySetting};
use fraktor_remote_kernel::kernel::remote_deployer::RemoteScope;

fn on(host: &str) -> RemoteScope {
  RemoteScope { node: Address::with_host_port("pekko", "Test", host, 1921) }
}

#[test]
fn a_remote_scope_wins_over_every_scope_before_it() {
  for before in [LocalScope.into(), on("host2").into(), DeploySetting::NotGiven] {
    let recipe = Props::empty().with_deploy(&Deploy { scope: before, ..Deploy::default() }).expect("the routers layer");
    let layered =
      recipe.with_deploy(&Deploy { scope: on("host1").into(), ..Deploy::default() }).expect("the routers layer");
    assert_eq!(layered.deploy().scope, on("host1").into());
  }
}

#[test]
fn a_remote_scope_gives_way_to_a_local_one_and_stays_under_none() {
  let recipe =
    Props::empty().with_deploy(&Deploy { scope: on("host1").into(), ..Deploy::default() }).expect("the routers layer");
  assert_eq!(
    recipe.clone().with_deploy(&Deploy::default()).expect("the routers layer").deploy().scope,
    on("host1").into()
  );
  let local = Deploy { scope: LocalScope.into(), ..Deploy::default() };
  assert_eq!(recipe.with_deploy(&local).expect("the routers layer").deploy().scope, LocalScope.into());
}

#[test]
fn remote_scopes_are_equal_by_their_node() {
  let scope = |host| Deploy { scope: on(host).into(), ..Deploy::default() };
  assert_eq!(scope("host1"), scope("host1"));
  assert_ne!(scope("host1"), scope("host2"));
  assert_ne!(scope("host1"), Deploy { scope: LocalScope.into(), ..Deploy::default() });
}

#[test]
fn a_deployer_keeps_the_remote_scope_of_a_path() {
  let mut deployer = Deployer::default();
  let deploy = Deploy { path: String::from("/service"), scope: on("host1").into(), ..Deploy::default() };
  deployer.deploy(deploy).expect("a valid path");
  let found = deployer.lookup_path("/service").expect("deployed");
  let scope = found.scope.given().expect("a scope");
  assert_eq!(scope.downcast_ref::<RemoteScope>(), Some(&on("host1")));
}

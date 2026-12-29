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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/RemoteDeployerSpec.scala`, and what `RemoteDeployer.scala`
//! does beyond it.
//!
//! Left out is line 63: the provider refuses a remote deployment for local-only `Props`, and no provider creates an
//! actor on another node yet (#455).

extern crate fraktor_remote_testkit;

use std::{collections::BTreeMap, ptr, time::Duration};

use fraktor_actor_domain::actor::{Address, DeploySetting};
use fraktor_actor_kernel::kernel::{
  actor::deploy::{
    CustomRouterRegistry, Deploy, DeployError, DeployedRouter, Deployer, DeploymentSection, DeploymentValue,
    NumberOfInstances, OptimalSizeExploringResizerSection, RouterSelection,
  },
  actor::Props,
  routing::{
    router_config::{PoolKind, RouterConfig},
    DefaultOptimalSizeExploringResizer,
  },
};
use fraktor_remote_kernel::kernel::{
  remote_deployer::{RemoteDeployer, RemoteScope},
  routing::RemoteRouterConfig,
};

const WALLACE: &str = "pekko://sys@wallace:7355";
const GROMIT: &str = "pekko://sys@gromit:7355";

fn on(host: &str) -> Address {
  Address::with_host_port("pekko", "sys", host, 7355)
}

fn text(value: &str) -> DeploymentValue {
  DeploymentValue::Text(value.to_owned())
}

fn texts(values: &[&str]) -> DeploymentValue {
  DeploymentValue::List(values.iter().copied().map(text).collect())
}

fn section(router: RouterSelection, settings: &[(&str, DeploymentValue)]) -> DeploymentSection {
  DeploymentSection {
    router: router.into(),
    nr_of_instances: NumberOfInstances::Value(3).into(),
    settings: settings.iter().map(|(key, value)| ((*key).to_owned(), value.clone())).collect::<BTreeMap<_, _>>(),
    ..DeploymentSection::empty()
  }
}

fn read(section: DeploymentSection) -> Result<Deployer, DeployError> {
  RemoteDeployer::from_sections([("/service2".to_owned(), section)], &CustomRouterRegistry::new())
}

fn deployed(section: DeploymentSection) -> Deploy {
  read(section).expect("a valid section").lookup_path("/service2").expect("deployed").clone()
}

fn refused(section: DeploymentSection) -> String {
  match read(section) {
    | Err(DeployError::Configuration(error)) => error.to_string(),
    | other => panic!("the section is refused for its nodes: {other:?}"),
  }
}

/// "be able to parse 'pekko.actor.deployment._' with specified remote nodes" (`:50-61`).
#[test]
fn be_able_to_parse_deployment_with_specified_remote_nodes() {
  let written = DeploymentSection {
    dispatcher: "mydispatcher".to_owned().into(),
    ..section(RouterSelection::RoundRobinPool, &[("remote", text(WALLACE))])
  };
  let deployment = deployed(written);
  let expected = Deploy {
    path: "/service2".to_owned(),
    section: deployment.section.clone(),
    router: DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::RoundRobin, 3)),
    scope: RemoteScope { node: on("wallace") }.into(),
    dispatcher: DeploySetting::Given("mydispatcher".to_owned()),
    ..Deploy::default()
  };
  assert_eq!(deployment, expected);
}

#[test]
fn target_nodes_wrap_a_pool_and_keep_their_order_and_repeats() {
  let nodes = texts(&[GROMIT, WALLACE, GROMIT]);
  let deployment = deployed(section(RouterSelection::RandomPool, &[("target.nodes", nodes)]));
  let DeployedRouter::PoolConfig(pool) = deployment.router.in_code() else { panic!("a pool: {:?}", deployment.router) };
  let remote = RemoteRouterConfig::from_pool(&pool).expect("a remote pool");
  assert_eq!(remote.local(), &RouterConfig::new(PoolKind::Random, 3));
  assert_eq!(remote.nodes(), [on("gromit"), on("wallace"), on("gromit")]);
  assert_eq!(deployment.scope, DeploySetting::NotGiven);
}

/// A pool with target nodes keeps what a pool of a section does with an exploring resizer: each router that the section
/// heads explores on its own, and begins at the first node.
#[test]
fn an_exploring_resizer_is_fresh_for_each_layering_of_a_pool_with_target_nodes() {
  let exploring = OptimalSizeExploringResizerSection { enabled: true.into(), ..Default::default() };
  let written = DeploymentSection {
    optimal_size_exploring_resizer: exploring.into(),
    ..section(RouterSelection::RoundRobinPool, &[("target.nodes", texts(&[WALLACE, GROMIT]))])
  };
  let deployer = RemoteDeployer::from_sections([("/service/*".to_owned(), written)], &CustomRouterRegistry::new());
  let deployer = deployer.expect("a valid section");
  let layered = |path: &str| {
    let deploy = deployer.lookup_path(path).expect("the wildcard names the path");
    let props = Props::empty().with_deploy(deploy).expect("the routers layer");
    assert_eq!(props.deploy().router, deploy.router, "the pool reads back equal");
    props
  };
  let (first, second) = (layered("/service/a"), layered("/service/b"));
  let shared = first.clone();

  let pool = |props: &Props| props.router().expect("a pool").clone();
  let resizer = |props: &Props| {
    let pool = pool(props);
    let resizer = pool.resizer().and_then(|resizer| resizer.downcast_ref::<DefaultOptimalSizeExploringResizer>());
    ptr::from_ref(resizer.expect("an exploring resizer"))
  };
  assert!(!ptr::eq(resizer(&first), resizer(&second)), "each layering explores on its own");
  assert!(ptr::eq(resizer(&first), resizer(&shared)), "one recipe shares its pool");
  for props in [&first, &second] {
    let pool = pool(props);
    assert_eq!(RemoteRouterConfig::from_pool(&pool).expect("a remote pool").nodes(), [on("wallace"), on("gromit")]);
    let (name, _) = pool.routee_placement().expect("a remote pool").next_routee_deploy(DeployedRouter::NoRouter);
    assert_eq!(name, "c1");
  }
}

/// `RemoteDeployer.scala:42`.
#[test]
fn a_remote_node_wins_over_target_nodes_that_are_not_even_read() {
  let settings = [("remote", text(WALLACE)), ("target.nodes", texts(&["no address"]))];
  let deployment = deployed(section(RouterSelection::RoundRobinPool, &settings));
  assert_eq!(deployment.scope, RemoteScope { node: on("wallace") }.into());
  assert_eq!(deployment.router, DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::RoundRobin, 3)));
}

/// `RemoteDeployer.scala:43`.
#[test]
fn a_remote_that_is_no_address_is_refused_with_target_nodes_too() {
  let settings = [("remote", text("nowhere")), ("target.nodes", texts(&[WALLACE]))];
  for router in [RouterSelection::RoundRobinPool, RouterSelection::RoundRobinGroup, RouterSelection::FromCode] {
    assert_eq!(refused(section(router, &settings)), "unparseable remote node name [nowhere]");
  }
}

/// `RemoteDeployer.scala:46, 50`.
#[test]
fn a_group_and_no_router_keep_their_deployment() {
  let targets = [("target.nodes", texts(&[WALLACE]))];
  for router in [RouterSelection::RoundRobinGroup, RouterSelection::FromCode] {
    let read = deployed(section(router.clone(), &targets));
    let local = Deployer::from_sections([("/service2".to_owned(), section(router, &targets))]).expect("valid");
    assert_eq!(Some(&read), local.lookup_path("/service2"));
  }
}

/// `RemoteDeployer.scala:45` reads the addresses before `:46` looks at the router.
#[test]
fn a_target_node_that_is_no_address_is_refused_for_every_router() {
  let targets = [("target.nodes", texts(&[WALLACE, "nowhere"]))];
  for router in [RouterSelection::RoundRobinPool, RouterSelection::RoundRobinGroup, RouterSelection::FromCode] {
    assert_eq!(refused(section(router, &targets)), "Malformed URL: nowhere");
  }
}

/// The values that `reference.conf` gives both keys, and none at all.
#[test]
fn blank_values_deploy_locally() {
  let blank = [("remote", text("")), ("target.nodes", texts(&[]))];
  for settings in [&blank[..], &[]] {
    let deployment = deployed(section(RouterSelection::RoundRobinPool, settings));
    assert_eq!(deployment.scope, DeploySetting::NotGiven);
    assert_eq!(deployment.router, DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::RoundRobin, 3)));
  }
}

/// `getString` and `getStringList` throw for these values.
#[test]
fn values_of_another_type_are_refused() {
  let list = DeploymentValue::List(vec![DeploymentValue::Null]);
  for (key, value) in [
    ("remote", texts(&[WALLACE])),
    ("remote", DeploymentValue::Null),
    ("target.nodes", text(WALLACE)),
    ("target.nodes", list),
  ] {
    let reason = refused(section(RouterSelection::RoundRobinPool, &[(key, value)]));
    assert!(reason.starts_with(&format!("[{key}] of [/service2] has a type other than ")), "{reason}");
  }
}

/// What the local deployer refuses, and the values that it alone reads.
#[test]
fn the_rest_of_a_section_is_read_as_the_local_deployer_reads_it() {
  let within = Duration::from_secs(5);
  let gathering = DeploymentSection { within: within.into(), ..section(RouterSelection::ScatterGatherPool, &[]) };
  let kind = PoolKind::ScatterGatherFirstCompleted { within };
  assert_eq!(deployed(gathering).router, DeployedRouter::PoolConfig(RouterConfig::new(kind, 3)));
  let unknown = section(RouterSelection::Custom("unknown".to_owned()), &[("remote", text("nowhere"))]);
  assert!(matches!(read(unknown), Err(DeployError::UnsupportedRouter { .. })), "the router is read first");
  let default = section(RouterSelection::RoundRobinPool, &[("remote", text("nowhere"))]);
  let deployer = RemoteDeployer::from_sections([("default".to_owned(), default)], &CustomRouterRegistry::new());
  assert!(deployer.expect("the default section is not read").lookup_path("/default").is_none());
}

/// `RemoteActorRefProvider.scala:456-471`.
#[test]
fn a_path_is_looked_up_behind_the_hops_that_it_took() {
  let deployer = read(section(RouterSelection::RoundRobinPool, &[("remote", text(WALLACE))])).expect("valid");
  let found = |path: &str| {
    let elements: Vec<&str> = path.split('/').collect();
    RemoteDeployer::lookup_remotes(&deployer, &elements).map(|deploy| deploy.path.as_str())
  };
  for path in [
    "user/service2",
    "system/service2",
    "remote/pekko/sys@wallace:7355/user/service2",
    "remote/pekko/sys@wallace:7355/remote/pekko/sys@gromit:7355/user/service2",
  ] {
    assert_eq!(found(path), Some("/service2"), "{path}");
  }
  for path in [
    "",
    "user/other",
    "remote",
    "remote/pekko",
    "remote/pekko/sys@wallace:7355",
    "remote/pekko/sys@wallace:7355/system/service2",
    "remote/pekko/user/service2",
    "temp/service2",
  ] {
    assert_eq!(found(path), None, "{path}");
  }
}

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

//! Replay of `specs/interface/remote_deployer_contract.qnt` on `RemoteDeployer`, `RemoteRouterConfig` and
//! `MiscMessageSerializer`.

extern crate fraktor_remote_testkit;

mod support {
  mod every_walk;
  mod quint_replay;
  mod serializing_system;

  pub(super) use every_walk::drive_every_walk;
  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use serializing_system::start_system;
}

use std::sync::Arc;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    deploy::{
      CustomRouterRegistry, Deploy, DeployError, DeployedRouter, DeploymentSection, DeploymentValue, NumberOfInstances,
      RouterSelection,
    },
    Props,
  },
  message::Message,
  routing::router_config::{PoolKind, RouterConfig},
  serialization::{Serialization, SerializationExtension, Serializers},
};
use fraktor_remote_kernel::kernel::{
  remote_deployer::{RemoteDeployer, RemoteScope},
  routing::RemoteRouterConfig,
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};
use support::{drive, drive_every_walk, is_cache_mode, replay_cached, start_system, Picks, Replayed};

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Node {
  Wallace,
  Gromit,
}

impl Node {
  const fn host(self) -> &'static str {
    match self {
      | Self::Wallace => "wallace",
      | Self::Gromit => "gromit",
    }
  }

  fn address(self) -> Address {
    Address::with_host_port("pekko", "sys", self.host(), 7355)
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum RemoteKey {
  NoRemote,
  Blank,
  At(Node),
  Unparseable,
  RemoteObject,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum TargetNodes {
  NoTarget,
  Addresses(Vec<Node>),
  Malformed,
  IndexedNodes(Vec<Node>),
  NodesObject,
  TargetText,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum RouterKind {
  NoRouter,
  Pool,
  Group,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Fallback {
  PlainPool,
  RemoteOverPlain,
  RemoteOverRemote,
}

const PATH: &str = "/service";

fn unit(variant: &str) -> Value {
  json!({ "tag": variant, "value": null })
}

fn tagged(variant: &str, value: &Value) -> Value {
  json!({ "tag": variant, "value": value })
}

/// The node of the model that has this address.
fn node(address: &Address) -> Value {
  match [Node::Wallace, Node::Gromit].into_iter().find(|node| node.address() == *address) {
    | Some(node) => unit(&format!("{node:?}")),
    | None => panic!("no node has the address {address:?}"),
  }
}

fn plain() -> RouterConfig {
  RouterConfig::new(PoolKind::RoundRobin, 3)
}

fn remote_over(local: RouterConfig) -> RouterConfig {
  RemoteRouterConfig::new(local, vec![Node::Gromit.address()]).expect("there is a node").into()
}

struct Walk {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  section: Value,
  outcome: Value,
  /// The remote pool that the deployment gave, or that came of it.
  pool: Option<RouterConfig>,
  /// The name and the node of the last routee, as the code gave them.
  routee: Option<(i64, Value)>,
  layering: Value,
}

impl Default for Walk {
  fn default() -> Self {
    let system = start_system();
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    let section = Self::section(RemoteKey::Blank, &TargetNodes::Addresses(Vec::new()), RouterKind::NoRouter);
    let (outcome, layering) = (unit("NotRead"), unit("NotLayered"));
    Self { system, serialization, section, outcome, pool: None, routee: None, layering }
  }
}

impl Drop for Walk {
  fn drop(&mut self) {
    drop(self.system.terminate());
  }
}

impl Walk {
  fn section(remote: RemoteKey, nodes: &TargetNodes, router: RouterKind) -> Value {
    let remote = match remote {
      | RemoteKey::At(at) => tagged("At", &node(&at.address())),
      | other => unit(&format!("{other:?}")),
    };
    let list = |nodes: &[Node]| nodes.iter().map(|target| node(&target.address())).collect();
    let nodes = match nodes {
      | TargetNodes::Addresses(nodes) => tagged("Addresses", &list(nodes)),
      | TargetNodes::IndexedNodes(nodes) => tagged("IndexedNodes", &list(nodes)),
      | other => unit(&format!("{other:?}")),
    };
    json!({ "remote": remote, "nodes": nodes, "router": unit(&format!("{router:?}")) })
  }

  /// Writes the section, reads it with the deployer, and looks the deployment up.
  fn read(&mut self, remote: RemoteKey, nodes: &TargetNodes, router: RouterKind) {
    let text = |value: &str| DeploymentValue::Text(value.to_owned());
    let uri = |node: &Node| text(&format!("pekko://sys@{}:7355", node.host()));
    let list = |items| vec![("target.nodes".to_owned(), DeploymentValue::List(items))];
    let mut settings = match nodes {
      | TargetNodes::NoTarget => Vec::new(),
      | TargetNodes::Addresses(nodes) => list(nodes.iter().map(uri).collect()),
      | TargetNodes::Malformed => list(vec![uri(&Node::Wallace), text("nowhere")]),
      | TargetNodes::IndexedNodes(nodes) => {
        nodes.iter().enumerate().map(|(index, node)| (format!("target.nodes.{index}"), uri(node))).collect()
      },
      | TargetNodes::NodesObject => vec![("target.nodes.a".to_owned(), text("b"))],
      | TargetNodes::TargetText => vec![("target".to_owned(), text("not-an-object"))],
    };
    settings.extend(match &remote {
      | RemoteKey::NoRemote => None,
      | RemoteKey::Blank => Some(("remote".to_owned(), text(""))),
      | RemoteKey::At(node) => Some(("remote".to_owned(), uri(node))),
      | RemoteKey::Unparseable => Some(("remote".to_owned(), text("nowhere"))),
      | RemoteKey::RemoteObject => Some(("remote.host".to_owned(), text("wallace"))),
    });
    let selection = match router {
      | RouterKind::NoRouter => RouterSelection::FromCode,
      | RouterKind::Pool => RouterSelection::RoundRobinPool,
      | RouterKind::Group => RouterSelection::RoundRobinGroup,
    };
    let written = DeploymentSection {
      router: selection.into(),
      nr_of_instances: NumberOfInstances::Value(3).into(),
      settings: settings.into_iter().collect(),
      ..DeploymentSection::empty()
    };
    let deployer = RemoteDeployer::from_sections([(PATH.to_owned(), written)], &CustomRouterRegistry::new());
    (self.section, self.routee, self.layering) = (Self::section(remote, nodes, router), None, unit("NotLayered"));
    (self.outcome, self.pool) = match deployer {
      | Ok(deployer) => Self::deployed(deployer.lookup_path(PATH).expect("the section names the path")),
      | Err(DeployError::Configuration(error)) => (unit(Self::refusal(&error.to_string())), None),
      | Err(other) => panic!("the model has no such failure: {other}"),
    };
  }

  /// The outcome of the model that a section refused for `reason` has.
  fn refusal(reason: &str) -> &'static str {
    match reason {
      | "unparseable remote node name [nowhere]" => "UnparseableNodeName",
      | "Malformed URL: nowhere" => "MalformedTargetNode",
      | "[remote] of [/service] has a type other than STRING" => "RemoteWrongType",
      | "[target.nodes] of [/service] has a type other than list of STRING" => "TargetNodesWrongType",
      | other => panic!("the model has no such failure: {other}"),
    }
  }

  fn deployed(deploy: &Deploy) -> (Value, Option<RouterConfig>) {
    let kind = |kind: &str| tagged("Plain", &unit(kind));
    let (router, pool) = match deploy.router.in_code() {
      | DeployedRouter::NoRouter => (kind("NoRouter"), None),
      | DeployedRouter::GroupConfig(_) => (kind("Group"), None),
      | DeployedRouter::PoolConfig(pool) => match RemoteRouterConfig::from_pool(&pool) {
        | None => (kind("Pool"), None),
        | Some(remote) => {
          assert_eq!(remote.local(), &plain(), "the pool of the section is the local one");
          (tagged("RemotePool", &remote.nodes().iter().map(node).collect()), Some(pool))
        },
      },
      | other => panic!("no section of the walk has the router {other:?}"),
    };
    let scope = match deploy.scope.given() {
      | None => unit("NoScope"),
      | Some(scope) => tagged("RemoteScope", &node(&scope.downcast_ref::<RemoteScope>().expect("a remote scope").node)),
    };
    (tagged("Deployed", &json!({ "router": router, "scope": scope })), pool)
  }

  fn pool(&self) -> &RouterConfig {
    self.pool.as_ref().expect("the walk has a remote pool")
  }

  fn new_routee(&mut self) {
    let placement = self.pool().routee_placement().expect("a remote pool");
    let (name, deploy) = placement.next_routee_deploy(DeployedRouter::NoRouter);
    let number = name.strip_prefix('c').and_then(|number| number.parse().ok()).expect("`c` and a number");
    let scope = deploy.scope.given().and_then(|scope| scope.downcast_ref::<RemoteScope>()).expect("a remote scope");
    self.routee = Some((number, node(&scope.node)));
  }

  /// Layers the pool, as the router of a deployment, over the router of a recipe.
  fn layer(&mut self, fallback: Fallback) {
    let other = match fallback {
      | Fallback::PlainPool => plain(),
      | Fallback::RemoteOverPlain => remote_over(plain()),
      | Fallback::RemoteOverRemote => remote_over(remote_over(plain())),
    };
    let deploy = Deploy { router: DeployedRouter::PoolConfig(self.pool().clone()), ..Deploy::default() };
    match Props::empty().with_router(other).with_deploy(&deploy) {
      | Ok(props) => {
        let layered = props.router().expect("a pool").clone();
        self.take_copy(layered);
        self.layering = tagged("LayeredOver", &unit(&format!("{fallback:?}")));
      },
      | Err(error) => {
        assert_eq!(error.to_string(), "RemoteRouterConfig is not allowed to wrap a RemoteRouterConfig");
        self.layering = unit("NestedRefused");
      },
    }
  }

  fn cross_the_wire(&mut self) {
    let message = Message::new(self.pool().clone());
    let serializer = self.serialization.find_serializer_for(&message).expect("a bound serializer");
    let bytes = serializer.to_binary(&message).expect("a pool that the wire knows");
    let manifest = Serializers::manifest_for(serializer.as_ref(), &message, self.serialization.types());
    let manifest = manifest.expect("a manifest").into_owned();
    assert_eq!((serializer.identifier().value(), manifest.as_str()), (16, "RORRC"));
    let read = self.serialization.deserialize(&bytes, serializer.identifier(), &manifest).expect("readable bytes");
    self.take_copy(read.downcast_ref::<RouterConfig>().expect("a pool").clone());
    self.layering = unit("NotLayered");
  }

  /// Goes on with a pool that has the nodes of the one before, and no routees.
  fn take_copy(&mut self, pool: RouterConfig) {
    let nodes = |pool: &RouterConfig| RemoteRouterConfig::from_pool(pool).map(|remote| remote.nodes().to_vec());
    assert_eq!(nodes(&pool), nodes(self.pool()), "the copy keeps the nodes");
    (self.pool, self.routee) = (Some(pool), None);
  }
}

impl Replayed for Walk {
  /// A mutant changes what the walk expects. The code gets the case that the mutant is about.
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => *self = Self::default(),
      | "read" | "readOtherShape" => self.read(picks.get("remote"), &picks.get("nodes"), picks.get("router")),
      | "readRemotePool" => {
        self.read(RemoteKey::Blank, &TargetNodes::Addresses(picks.get("targets")), RouterKind::Pool);
      },
      | "newRoutee" | "mutantWrongNodeCycleOrder" => self.new_routee(),
      | "layer" => self.layer(picks.get("fallback")),
      | "crossTheWire" => self.cross_the_wire(),
      | "mutantWrapGroupInRemoteRouter" => {
        self.read(RemoteKey::Blank, &TargetNodes::Addresses(vec![Node::Wallace]), RouterKind::Group);
      },
      | "mutantAllowNestedRemoteRouter" => self.layer(Fallback::RemoteOverRemote),
      | "mutantRemoteObjectIsNotWritten" => {
        self.read(RemoteKey::RemoteObject, &TargetNodes::NoTarget, RouterKind::Pool);
      },
      | "mutantNodesObjectIsNotWritten" => {
        self.read(RemoteKey::NoRemote, &TargetNodes::NodesObject, RouterKind::Pool);
      },
      | "mutantTargetTextIsNotWritten" => self.read(RemoteKey::NoRemote, &TargetNodes::TargetText, RouterKind::Pool),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let (routees, routee) = match &self.routee {
      | None => (0, unit("NoRoutee")),
      | Some((number, node)) => (*number, tagged("Child", &json!({ "number": number, "node": node }))),
    };
    json!({ "state": {
      "section": self.section, "outcome": self.outcome, "routees": routees, "routee": routee, "layering": self.layering,
    } })
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_deployer {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_deployer_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: "0x455".to_owned(),
    },
  }
}

const SAMPLES: usize = 20;
const STEPS: usize = 20;

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_deployer_matches_quint_spec() {
  let (driver, log) = drive("step", Walk::default());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_deployer_contract/step")
  } else {
    run_test(driver, config("step"))
  };
  let actions = ["init", "read", "readOtherShape", "readRemotePool", "newRoutee", "layer", "crossTheWire"];
  assert_eq!(log.assert_followed(outcome), actions.map(str::to_owned).into());
}

/// Each mutant breaks one rule. The replay takes all of its walks. A walk must part from the code at the action the
/// rule is about, and the test names the value on both sides. A walk that never takes the mutant must follow the code.
/// The seed is fixed, so the number of walks that take the mutant is too.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_deployer_rejects_each_mutant() {
  let deployed = |router: Value| tagged("Deployed", &json!({ "router": router, "scope": unit("NoScope") }));
  let wrapped = deployed(tagged("RemotePool", &json!([unit("Wallace")])));
  let group = deployed(tagged("Plain", &unit("Group")));
  let not_written = deployed(tagged("Plain", &unit("Pool")));
  let layered = tagged("LayeredOver", &unit("RemoteOverRemote"));
  for (action, governed, diverging, expected) in [
    ("mutantWrapGroupInRemoteRouter", &["state.outcome"][..], SAMPLES, Some(("outcome", wrapped, group))),
    (
      "mutantAllowNestedRemoteRouter",
      &["state.layering", "state.routees", "state.routee"],
      SAMPLES,
      Some(("layering", layered, unit("NestedRefused"))),
    ),
    // It needs a pool with two nodes and one routee, and eight of the walks never take it there.
    ("mutantWrongNodeCycleOrder", &["state.routee"], SAMPLES - 8, None),
    (
      "mutantRemoteObjectIsNotWritten",
      &["state.outcome"],
      SAMPLES,
      Some(("outcome", not_written.clone(), unit("RemoteWrongType"))),
    ),
    (
      "mutantNodesObjectIsNotWritten",
      &["state.outcome"],
      SAMPLES,
      Some(("outcome", not_written.clone(), unit("TargetNodesWrongType"))),
    ),
    (
      "mutantTargetTextIsNotWritten",
      &["state.outcome"],
      SAMPLES,
      Some(("outcome", not_written, unit("TargetNodesWrongType"))),
    ),
  ] {
    let step = format!("{action}Step");
    let (driver, walks) = drive_every_walk::<Walk>(&step);
    let outcome = if is_cache_mode() {
      replay_cached(driver, &format!("remote_deployer_contract/{step}"))
    } else {
      run_test(driver, config(&step))
    };
    let walks = walks.finish(outcome);
    assert_eq!(walks.len(), SAMPLES, "the walks of `{action}`");
    let mut diverged = 0;
    for (log, outcome) in walks {
      if !log.actions.borrow().contains(action) {
        log.assert_followed(outcome);
        continue;
      }
      log.assert_rejected(outcome, &[action], governed);
      diverged += 1;
      let (at, model, code) = log.first_mismatch.take().expect("a mismatch");
      assert_eq!(at, action);
      let (model, code) = (&model["state"], &code["state"]);
      if let Some((field, model_value, code_value)) = &expected {
        assert_eq!((&model[field], &code[field]), (model_value, code_value), "`{action}`");
      } else {
        // The model keeps the second routee on the first node, and the code takes the second one.
        let nodes = &code["outcome"]["value"]["router"]["value"];
        let child = |place: usize| tagged("Child", &json!({ "number": 2, "node": nodes[place] }));
        assert_eq!((&model["routee"], &code["routee"]), (&child(0), &child(1)), "`{action}`");
      }
    }
    assert_eq!(diverged, diverging, "the walks of `{action}` that diverge");
  }
}

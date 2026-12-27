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

//! #1358: replays the runs of `../kernel/specs/interface/deploy_fallback_contract.qnt` (written by
//! scripts/quint_run_fixtures.py) on a real recipe and real systems. Each
//! `withRouter` and `withDeploy` is applied to one `Props`, whose `deploy()` must
//! be the model's props after the step; each `spawnAt` creates the recipe at that
//! name in a system with the model's sections, and the refusal and the number of
//! routees the router head reports must be the model's. The dispatcher a plain
//! actor takes from its section is the path `dispatcher_inheritance_mbt_test`
//! replays.

use core::time::Duration;
use std::{
  collections::BTreeMap,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::CustomRouterRegistry;
use fraktor_actor_kernel::kernel::actor::deploy::DefaultResizer;
use fraktor_actor_kernel::kernel::actor::deploy::Deploy;
use fraktor_actor_kernel::kernel::actor::deploy::DeployError;
use fraktor_actor_kernel::kernel::actor::deploy::DeployedResizer;
use fraktor_actor_kernel::kernel::actor::deploy::DeployedRouter;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::deploy::NumberOfInstances;
use fraktor_actor_kernel::kernel::actor::deploy::OptimalSizeExploringResizerSection;
use fraktor_actor_kernel::kernel::actor::deploy::ResizerSection;
use fraktor_actor_kernel::kernel::actor::deploy::RouterSelection;
use fraktor_actor_kernel::kernel::actor::deploy::Scope;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxDefinition;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::RestartLimit;
use fraktor_actor_kernel::kernel::actor::supervision::RestartWindow;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::consistent_hashing::ConsistentHashMapping;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::CustomRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_kernel::kernel::routing::Router;
use fraktor_actor_kernel::kernel::routing::RoutingLogic;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use itf::de::decode_value;
use serde::Deserialize;

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ModelRouter {
  kind: String,
  logic: String,
  #[serde(with = "itf::de::As::<itf::de::Integer>")]
  size: i64,
  strategy: String,
  resizer: String,
  router_dispatcher: String,
  use_pool_dispatcher: bool,
  hash_mapping: String,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ModelObj {
  held: bool,
  enabled: String,
  has_lower: bool,
  #[serde(with = "itf::de::As::<itf::de::Integer>")]
  lower: i64,
  has_upper: bool,
  #[serde(with = "itf::de::As::<itf::de::Integer>")]
  upper: i64,
}

#[derive(Deserialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelParsed {
  parsed: bool,
  resizer: String,
  factory_sees_enabled: bool,
  kept_enabled: String,
}

#[derive(Deserialize, Debug)]
struct ModelDeployment {
  path: String,
  config: Vec<(String, String)>,
  resizer: ModelObj,
  exploring: ModelObj,
  router: ModelRouter,
  scope: String,
  dispatcher: String,
  mailbox: String,
}

#[derive(Deserialize, Debug)]
struct ModelCreated {
  refused: bool,
  router: ModelRouter,
}

#[derive(Deserialize, Debug)]
struct State {
  action: String,
  props: ModelDeployment,
  given: ModelDeployment,
  created: ModelCreated,
  parsed: ModelParsed,
  last: String,
}

type Traces = BTreeMap<String, Vec<State>>;

const DEFAULT_HEAD: &str = "default-dispatcher";

const SEEN_ROUTER: &str = "com.example.SeenRouter";

struct Silent;

impl Actor for Silent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct NoRoutees;

impl RoutingLogic for NoRoutees {
  fn select<'a>(&self, _message: &Message, _routees: &'a [Routee]) -> SelectedRoutee<'a> {
    SelectedRoutee::None
  }
}

struct MyRouter;

impl CustomRouterConfig for MyRouter {
  fn create_router(&self) -> Result<Router, ActorError> {
    Ok(Router::new(Arc::new(NoRoutees), Vec::new()))
  }
}

/// The values the model names, built once per replay so that the user's
/// router and the hash mappings, which compare by identity, are the same
/// objects in every step.
struct World {
  custom: Arc<dyn CustomRouterConfig>,
  mappings: BTreeMap<&'static str, ConsistentHashMapping>,
}

impl World {
  fn new() -> Self {
    let mappings =
      ["code-mapping", "group-mapping"].into_iter().map(|name| (name, ConsistentHashMapping::new(|_| None))).collect();
    Self { custom: Arc::new(MyRouter), mappings }
  }

  fn strategy(name: &str) -> Option<SupervisorStrategy> {
    let limit = match name {
      | "" => return None,
      | "stop" => 1,
      | "restart" => 2,
      | other => panic!("unknown strategy {other}"),
    };
    Some(SupervisorStrategy::one_for_one_with_window(RestartLimit::new(limit), RestartWindow::Unbounded))
  }

  fn resizer(name: &str) -> Option<DefaultResizer> {
    match name {
      | "" => None,
      | "default-resizer" => Some(DefaultResizer::defaults()),
      | "code-resizer" => Some(DefaultResizer::new(2, 8, 1, 0.2, 0.3, 0.1, 10).expect("valid resizer")),
      | other => panic!("unknown resizer {other}"),
    }
  }

  fn pool_kind(router: &ModelRouter) -> PoolKind {
    match (router.kind.as_str(), router.logic.as_str()) {
      | ("pool", "roundRobin") => PoolKind::RoundRobin,
      | ("pool", "random") => PoolKind::Random,
      | ("pool", "smallestMailbox") => PoolKind::SmallestMailbox,
      | ("balancingPool", _) => PoolKind::Balancing,
      | ("chPool", _) => PoolKind::ConsistentHashing { virtual_nodes_factor: 10 },
      | other => panic!("unknown pool {other:?}"),
    }
  }

  fn router(&self, router: &ModelRouter) -> DeployedRouter {
    let size = usize::try_from(router.size).expect("the model's sizes are not negative");
    match router.kind.as_str() {
      | "none" => DeployedRouter::NoRouter,
      | "pool" | "balancingPool" | "chPool" => {
        let mut pool =
          RouterConfig::new(Self::pool_kind(router), size).with_pool_dispatcher(router.use_pool_dispatcher);
        if router.router_dispatcher != DEFAULT_HEAD {
          pool = pool.with_router_dispatcher(&router.router_dispatcher);
        }
        if let Some(strategy) = Self::strategy(&router.strategy) {
          pool = pool.with_supervisor_strategy(strategy);
        }
        if let Some(resizer) = Self::resizer(&router.resizer) {
          pool = pool.with_resizer(resizer);
        }
        if let Some(mapping) = self.mappings.get(router.hash_mapping.as_str()) {
          pool = pool.with_hash_mapping(mapping.clone());
        }
        DeployedRouter::PoolConfig(pool)
      },
      | "fromConfig" => {
        let mut from_config = FromConfig::default();
        if let Some(strategy) = Self::strategy(&router.strategy) {
          from_config = from_config.with_supervisor_strategy(strategy);
        }
        if let Some(resizer) = Self::resizer(&router.resizer) {
          from_config = from_config.with_resizer(resizer);
        }
        DeployedRouter::FromConfig(from_config)
      },
      | "group" | "chGroup" => {
        let kind = if router.kind == "group" {
          GroupKind::RoundRobin
        } else {
          GroupKind::ConsistentHashing { virtual_nodes_factor: 10 }
        };
        let paths = (0..size).map(|n| format!("/user/routee{n}")).collect();
        let mut group = GroupRouterConfig::new(kind, paths);
        if let Some(mapping) = self.mappings.get(router.hash_mapping.as_str()) {
          group = group.with_hash_mapping(mapping.clone());
        }
        DeployedRouter::GroupConfig(group)
      },
      | "custom" => DeployedRouter::Custom(Arc::clone(&self.custom)),
      | other => panic!("unknown router kind {other}"),
    }
  }

  fn deployment(&self, deployment: &ModelDeployment) -> Deploy {
    Deploy {
      path: deployment.path.clone(),
      section: DeploymentSection {
        settings: deployment.config.iter().map(|(key, value)| (key.clone(), value.as_str().into())).collect(),
        resizer: resizer_object(&deployment.resizer).map_or_else(Default::default, Into::into),
        optimal_size_exploring_resizer: exploring_object(&deployment.exploring)
          .map_or_else(Default::default, Into::into),
        ..DeploymentSection::empty()
      },
      router: self.router(&deployment.router),
      scope: if deployment.scope == "local" { Scope::Local.into() } else { Default::default() },
      dispatcher: name(&deployment.dispatcher),
      mailbox: name(&deployment.mailbox),
      ..Deploy::default()
    }
  }
}

/// The model's `resizer` object: `lower` and `upper` are `lower-bound` and
/// `upper-bound`, 0 when the object does not hold the key.
fn resizer_object(object: &ModelObj) -> Option<ResizerSection> {
  object.held.then(|| ResizerSection {
    enabled: enabled(&object.enabled),
    lower_bound: bound(object.has_lower, object.lower),
    upper_bound: bound(object.has_upper, object.upper),
    ..ResizerSection::empty()
  })
}

/// The model's `optimal-size-exploring-resizer` object, as [`resizer_object`].
fn exploring_object(object: &ModelObj) -> Option<OptimalSizeExploringResizerSection> {
  object.held.then(|| OptimalSizeExploringResizerSection {
    enabled: enabled(&object.enabled),
    lower_bound: bound(object.has_lower, object.lower),
    upper_bound: bound(object.has_upper, object.upper),
    ..OptimalSizeExploringResizerSection::empty()
  })
}

/// The model's `enabled`: `""` unset, `"on"` or `"off"`.
fn enabled<T: From<bool> + Default>(value: &str) -> T {
  match value {
    | "" => T::default(),
    | "on" => T::from(true),
    | "off" => T::from(false),
    | other => panic!("unknown enabled {other}"),
  }
}

/// A bound the model's object holds or leaves unset.
fn bound<T: From<u32> + Default>(held: bool, value: i64) -> T {
  if held {
    T::from(u32::try_from(value).expect("a bound"))
  } else {
    T::default()
  }
}

/// What the deployer makes of the model's section: the resizer of a pool
/// section, the `resizer.enabled` a user's router factory is given, and the
/// one the deployment keeps (`Deployer.scala:271-305`).
fn parse(section: &ModelDeployment) -> ModelParsed {
  let written = |router: RouterSelection| DeploymentSection {
    router: router.into(),
    resizer: resizer_object(&section.resizer).map_or_else(Default::default, Into::into),
    optimal_size_exploring_resizer: exploring_object(&section.exploring).map_or_else(Default::default, Into::into),
    ..DeploymentSection::empty()
  };
  let resizer = match Deployer::from_sections([(String::from("/pool"), written(RouterSelection::RoundRobinPool))]) {
    | Err(DeployError::ResizerInitialization { .. }) => "refused",
    | Err(other) => panic!("the model's sections are valid: {other:?}"),
    | Ok(deployer) => match &deployer.lookup_path("/pool").expect("deployed").router {
      | DeployedRouter::Pool { resizer: None, .. } => "none",
      | DeployedRouter::Pool { resizer: Some(DeployedResizer::Default(_)), .. } => "default",
      | DeployedRouter::Pool { resizer: Some(DeployedResizer::OptimalSizeExploring(_)), .. } => "exploring",
      | other => panic!("a pool section deploys a pool, not {other:?}"),
    },
  };
  let seen = Arc::new(Mutex::new(None));
  let routers = CustomRouterRegistry::new().with_router(SEEN_ROUTER, {
    let seen = Arc::clone(&seen);
    move |section: &DeploymentSection| {
      *seen.lock().unwrap() = Some(section.resizer.given().and_then(|resizer| resizer.enabled.given().copied()));
      Arc::new(MyRouter) as Arc<dyn CustomRouterConfig>
    }
  });
  let deployer = Deployer::from_sections_with_routers(
    [(String::from("/custom"), written(RouterSelection::from_setting(SEEN_ROUTER)))],
    &routers,
  )
  .expect("a user's router reads no resizer");
  let kept = deployer
    .lookup_path("/custom")
    .expect("deployed")
    .section
    .resizer
    .given()
    .and_then(|resizer| resizer.enabled.given().copied());
  let factory_seen = seen.lock().unwrap().take().expect("the factory is called");
  ModelParsed {
    parsed: true,
    resizer: String::from(resizer),
    factory_sees_enabled: factory_seen == Some(true),
    kept_enabled: String::from(match kept {
      | Some(true) => "on",
      | Some(false) => "off",
      | None => "",
    }),
  }
}

/// The model's name, where `""` is `NoDispatcherGiven` or `NoMailboxGiven`, as a deployment setting.
fn name<T: From<String> + Default>(name: &str) -> T {
  if name.is_empty() {
    T::default()
  } else {
    T::from(String::from(name))
  }
}

/// The system of the model's sections: `/config` a RandomPool(4) with a
/// pool-dispatcher, `/hashing` a ConsistentHashingPool(6), `/plain` a dispatcher.
fn system() -> ActorSystem {
  let config = DeploymentSection {
    router: RouterSelection::RandomPool.into(),
    nr_of_instances: NumberOfInstances::Value(4).into(),
    pool_dispatcher_given: true,
    ..DeploymentSection::empty()
  };
  let hashing = DeploymentSection {
    router: RouterSelection::ConsistentHashingPool.into(),
    nr_of_instances: NumberOfInstances::Value(6).into(),
    ..DeploymentSection::empty()
  };
  let plain = DeploymentSection { dispatcher: String::from("section-dispatcher").into(), ..DeploymentSection::empty() };
  let deployer = Deployer::from_sections([
    (String::from("/config"), config),
    (String::from("/hashing"), hashing),
    (String::from("/plain"), plain),
  ])
  .expect("the sections are valid");
  let mut settings = DispatchSettings::new();
  for dispatcher in ["deploy-dispatcher", "other-dispatcher", "section-dispatcher", "head-dispatcher"] {
    settings.define_dispatcher(dispatcher, MailboxDefinition::default());
  }
  settings.define_mailbox("deploy-mailbox", MailboxDefinition::default());
  ActorSystem::with_setup_and_failure_catcher(
    "DeployFallbackReplay",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer).with_setup(settings),
    Arc::new(UnwindCatcher),
  )
}

/// What a spawn made: refused, a plain actor, or a router head with routees.
#[derive(PartialEq, Debug)]
enum Spawned {
  Refused,
  Plain,
  Routees(usize),
}

fn spawn(props: &Props, name: &str, router: bool) -> Spawned {
  let mut system = system();
  let created = catch_unwind(AssertUnwindSafe(|| system.try_actor_of(props.clone(), Some(name))));
  let Ok(Ok(actor)) = created else {
    return Spawned::Refused;
  };
  system.run_until_idle();
  if !router {
    return Spawned::Plain;
  }
  let ask = actor.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the router answers");
  Spawned::Routees(reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().len())
}

/// The routees the model's router head starts with. A pool with a resizer
/// resizes once as it starts, with no routee busy (`ResizablePoolCell.preSuperStart`),
/// so it starts with the size its resizer's `capacity` proposes for that.
fn expected_spawn(created: &ModelCreated) -> Spawned {
  if created.refused {
    return Spawned::Refused;
  }
  if created.router.kind == "none" {
    return Spawned::Plain;
  }
  let size = usize::try_from(created.router.size).expect("a size");
  let Some(resizer) = World::resizer(&created.router.resizer) else {
    return Spawned::Routees(size);
  };
  let delta = resizer.capacity(&vec![Routee::NoRoutee; size]);
  Spawned::Routees(size.checked_add_signed(isize::try_from(delta).expect("a delta")).expect("a size within the bounds"))
}

/// Replays one run and returns where the real recipe and systems first part
/// from it.
fn difference(run: &str, states: &[State]) -> Result<(), String> {
  let world = World::new();
  let mut props = Props::new(|| Silent);
  for (index, state) in states.iter().enumerate() {
    let action = state.action.split('(').next().expect("an action name");
    let last = match action {
      | "init" => "init",
      | "withRouter" => {
        props = with_router(props, &world, &state.props.router);
        "withRouter"
      },
      | "withDeploy" => {
        let deployment = world.deployment(&state.given);
        match catch_unwind(AssertUnwindSafe(|| props.clone().with_deploy(&deployment))) {
          | Ok(layered) => {
            props = layered;
            "withDeploy"
          },
          | Err(_) => "thrown",
        }
      },
      | "parseSection" => {
        let observed = parse(&state.given);
        if observed != state.parsed {
          return Err(format!(
            "{run} step {index} {}: the model parses {:?}, the deployer {observed:?}",
            state.action, state.parsed
          ));
        }
        "parse"
      },
      | "spawnAt" => {
        let name = state.action.trim_start_matches("spawnAt(\"").trim_end_matches("\")");
        let observed = spawn(&props, name, state.props.router.kind != "none");
        let expected = expected_spawn(&state.created);
        if observed != expected {
          return Err(format!(
            "{run} step {index} {}: the model makes {expected:?}, the system {observed:?}",
            state.action
          ));
        }
        "spawnAt"
      },
      | other => panic!("unknown action {other}"),
    };
    if last != state.last {
      return Err(format!(
        "{run} step {index} {}: the model ends in {}, the recipe in {last}",
        state.action, state.last
      ));
    }
    let expected = world.deployment(&state.props);
    let observed = props.deploy();
    if observed != expected {
      return Err(format!(
        "{run} step {index} {}: the model holds {expected:?}, the recipe {observed:?}",
        state.action
      ));
    }
  }
  Ok(())
}

/// `withRouter(r)`: the recipe's router becomes `r` whole.
fn with_router(props: Props, world: &World, router: &ModelRouter) -> Props {
  match world.router(router) {
    | DeployedRouter::PoolConfig(pool) => props.with_router(pool),
    | DeployedRouter::GroupConfig(group) => props.with_group_router(group),
    | DeployedRouter::FromConfig(from_config) => props.with_from_config(from_config),
    | other => panic!("the runs give withRouter a pool, a group or FromConfig, not {other:?}"),
  }
}

/// The runs of a fixture, by name: the fixture is a record of runs.
fn traces(fixture: &str) -> Traces {
  let itf::Value::Record(runs) = itf::from_str::<itf::Value>(fixture).expect("decode the deploy fallback traces")
  else {
    panic!("the fixture is a record of runs");
  };
  runs
    .iter()
    .map(|(run, states)| (run.clone(), decode_value::<Vec<State>>(states.clone()).expect("decode a run")))
    .collect()
}

#[test]
fn deploy_fallback_replay() {
  for (run, states) in traces(include_str!("deploy_fallback_traces.json")) {
    if let Err(difference) = difference(&run, &states) {
      panic!("{difference}");
    }
  }
}

// Negative control: in the mutant, the code deployment wins over the section
// of `/config` at the spawn and makes `RoundRobinPool(12)`; the system makes the
// section's four routees.
#[test]
fn deploy_fallback_replay_rejects_the_code_beats_section_mutant() {
  let traces = traces(include_str!("deploy_fallback_code_beats_section_traces.json"));
  let (run, states) = traces.iter().next().expect("one run");
  let found = difference(run, states).err();
  assert_eq!(
    found.as_deref(),
    Some(
      "overridableInConfigEvenWithExplicitDeploymentTest step 3 spawnAt(\"config\"): the model makes Routees(12), the \
       system Routees(4)"
    )
  );
}

/// The step, the model's value and the system's value of a departure.
fn parts<'a>(found: &'a str, separator: &str) -> (&'a str, &'a str) {
  found.split_once(separator).unwrap_or_else(|| panic!("a departure names both sides: {found}"))
}

// Negative control: in the mutant, a deployment that names no dispatcher
// empties the props' dispatcher; the recipe keeps it.
#[test]
fn deploy_fallback_replay_rejects_the_empty_name_overrides_mutant() {
  let traces = traces(include_str!("deploy_fallback_empty_name_overrides_traces.json"));
  let (run, states) = traces.iter().next().expect("one run");
  let Err(found) = difference(run, states) else {
    panic!("the mutant departs from the recipe");
  };
  let (model, recipe) = parts(&found, ", the recipe ");
  assert!(model.starts_with("consecutiveNamesTest step 2 withDeploy(mailboxDeployment): the model holds"), "{found}");
  assert!(model.contains("dispatcher: NotGiven"), "{found}");
  assert!(recipe.contains("dispatcher: Given(\"deploy-dispatcher\")"), "{found}");
}

// Negative control: in the mutant, the upper `resizer` object is taken whole,
// so the lower `upper-bound = 9` is lost; the recipe keeps it.
#[test]
fn deploy_fallback_replay_rejects_the_nested_whole_mutant() {
  let traces = traces(include_str!("deploy_fallback_nested_whole_traces.json"));
  let (run, states) = traces.iter().next().expect("one run");
  let Err(found) = difference(run, states) else {
    panic!("the mutant departs from the recipe");
  };
  let (model, recipe) = parts(&found, ", the recipe ");
  assert!(
    model.starts_with("resizerObjectsLayerKeyByKeyTest step 2 withDeploy(lower2Deployment): the model holds"),
    "{found}"
  );
  assert!(model.contains("upper_bound: NotGiven"), "{found}");
  assert!(recipe.contains("upper_bound: Given(9)"), "{found}");
}

// Negative control: in the mutant, a user's router is built from the kept
// section and sees `resizer.enabled` off for a section that writes part of
// `resizer`; the deployer gives it on.
#[test]
fn deploy_fallback_replay_rejects_the_factory_sees_kept_mutant() {
  let traces = traces(include_str!("deploy_fallback_factory_sees_kept_traces.json"));
  let (run, states) = traces.iter().next().expect("one run");
  let Err(found) = difference(run, states) else {
    panic!("the mutant departs from the deployer");
  };
  let (model, deployer) = parts(&found, ", the deployer ");
  assert!(
    model.starts_with("resizerSelectionTest step 2 parseSection(\"partialResizer\"): the model parses"),
    "{found}"
  );
  assert!(model.contains("factory_sees_enabled: false"), "{found}");
  assert!(deployer.contains("factory_sees_enabled: true"), "{found}");
}

// Negative control: in the mutant, a section enabling both `resizer` and
// `optimal-size-exploring-resizer` takes the default one; the deployer refuses
// it (`Resizer.scala:80-90`).
#[test]
fn deploy_fallback_replay_rejects_the_both_enabled_not_refused_mutant() {
  let traces = traces(include_str!("deploy_fallback_both_enabled_not_refused_traces.json"));
  let (run, states) = traces.iter().next().expect("one run");
  let Err(found) = difference(run, states) else {
    panic!("the mutant departs from the deployer");
  };
  let (model, deployer) = parts(&found, ", the deployer ");
  assert!(model.starts_with("resizerSelectionTest step 6 parseSection(\"both\"): the model parses"), "{found}");
  assert!(model.contains("resizer: \"default\""), "{found}");
  assert!(deployer.contains("resizer: \"refused\""), "{found}");
}

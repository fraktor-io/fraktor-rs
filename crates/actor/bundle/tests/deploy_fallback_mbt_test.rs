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

//! Replays the walks of `../kernel/specs/interface/deploy_fallback_contract.qnt` on a real recipe, a real
//! deployer and real systems (#1358, #2501).
//!
//! Each `withRouter` and `withDeploy` is applied to one `Props`, whose `deploy()` must be the props of the model
//! after the step. Each `parseSection` gives the section to a deployer. Each `spawnAt` creates the recipe under that
//! name in a system with the sections of the model, and the refusal and the number of routees that the head of the
//! router reports must be those of the model. The dispatcher that a plain actor takes from its section is what
//! `dispatcher_inheritance_mbt_test` replays.

use core::time::Duration;
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fmt::{Debug, Formatter, Result as FmtResult},
  io,
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::{
  actor::actor_system::ActorSystem,
  actor::deploy::{
    CustomRouterRegistry, DefaultResizer, Deploy, DeployError, DeployedResizer, DeployedRouter, Deployer,
    DeploymentSection, GroupKind, LocalScope, NumberOfInstances, OptimalSizeExploringResizerSection, ResizerSection,
    RouterSelection, Scope,
  },
  actor::dispatch_settings::{DispatchSettings, MailboxDefinition},
  actor::setup::ActorSystemSetup,
  actor::supervision::{ActorError, RestartLimit, RestartWindow, SupervisorStrategy},
  actor::{Actor, ActorContext, Props},
  message::Message,
  routing::consistent_hashing::ConsistentHashMapping,
  routing::management::{GetRoutees, Routees},
  routing::router_config::{CustomRouterConfig, FromConfig, GroupRouterConfig, PoolKind, RouterConfig},
  routing::selection::SelectedRoutee,
  routing::{Routee, Router, RoutingLogic},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/deploy_fallback_contract.qnt";
const MAIN: &str = "deploy_fallback_contract";
/// The props without a deployment. The `init` of the model is props with any deployment, for its proof by induction.
const START: &str = "start";
const WALKS: (usize, usize) = (60, 12);
const BROKEN_WALKS: (usize, usize) = (10, 6);

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Name {
  Unset,
  Named(String),
}

impl Name {
  fn get(&self) -> Option<&str> {
    match self {
      | Self::Unset => None,
      | Self::Named(name) => Some(name),
    }
  }

  fn setting<T: From<String> + Default>(&self) -> T {
    self.get().map_or_else(T::default, |name| T::from(String::from(name)))
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum RouterKind {
  NoRouter,
  Pool,
  BalancingPool,
  HashingPool,
  FromConfig,
  Group,
  HashingGroup,
  CustomRouter,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Logic {
  #[serde(rename = "NoLogic")]
  Absent,
  #[serde(rename = "RoundRobinLogic")]
  RoundRobin,
  #[serde(rename = "RandomLogic")]
  Random,
  #[serde(rename = "SmallestMailboxLogic")]
  SmallestMailbox,
  #[serde(rename = "BalancingLogic")]
  Balancing,
  #[serde(rename = "HashingLogic")]
  Hashing,
  #[serde(rename = "UserLogic")]
  User,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelRouter {
  kind: RouterKind,
  logic: Logic,
  size: usize,
  strategy: Name,
  resizer: Name,
  router_dispatcher: Name,
  use_pool_dispatcher: bool,
  hash_mapping: Name,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Parts {
  first: bool,
  second: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum ModelScope {
  NoScopeGiven,
  LocalScope,
  JoiningScope(Parts),
  YieldingScope,
}

impl ModelScope {
  fn setting<T: From<Arc<dyn Scope>> + Default>(self) -> T {
    match self {
      | Self::NoScopeGiven => T::default(),
      | Self::LocalScope => T::from(Arc::new(LocalScope)),
      | Self::JoiningScope(parts) => T::from(Arc::new(JoiningScope(parts))),
      | Self::YieldingScope => T::from(Arc::new(YieldingScope)),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Switch {
  Unwritten,
  On,
  Off,
}

impl Switch {
  fn setting<T: From<bool> + Default>(self) -> T {
    match self {
      | Self::Unwritten => T::default(),
      | Self::On => T::from(true),
      | Self::Off => T::from(false),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum OptionalBound {
  NoBound,
  Bound(u32),
}

impl OptionalBound {
  fn setting<T: From<u32> + Default>(self) -> T {
    match self {
      | Self::NoBound => T::default(),
      | Self::Bound(bound) => T::from(bound),
    }
  }
}

/// The object `resizer` or `optimal-size-exploring-resizer` of the model.
#[derive(Clone, Copy, Debug, Deserialize)]
struct Object {
  held: bool,
  enabled: Switch,
  lower: OptionalBound,
  upper: OptionalBound,
}

impl Object {
  fn resizer(self) -> Option<ResizerSection> {
    self.held.then(|| ResizerSection {
      enabled: self.enabled.setting(),
      lower_bound: self.lower.setting(),
      upper_bound: self.upper.setting(),
      ..ResizerSection::empty()
    })
  }

  fn exploring(self) -> Option<OptimalSizeExploringResizerSection> {
    self.held.then(|| OptimalSizeExploringResizerSection {
      enabled: self.enabled.setting(),
      lower_bound: self.lower.setting(),
      upper_bound: self.upper.setting(),
      ..OptimalSizeExploringResizerSection::empty()
    })
  }
}

#[derive(Clone, Debug, Deserialize)]
struct ModelDeployment {
  path: String,
  config: BTreeMap<String, String>,
  resizer: Object,
  exploring: Object,
  router: ModelRouter,
  scope: ModelScope,
  dispatcher: Name,
  mailbox: Name,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum SelectedResizer {
  #[serde(rename = "NoResizer")]
  Absent,
  #[serde(rename = "DefaultResizer")]
  Default,
  #[serde(rename = "ExploringResizer")]
  Exploring,
  BothRefused,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Parsed {
  resizer: SelectedResizer,
  factory_sees_enabled: bool,
  kept_enabled: Switch,
}

impl Parsed {
  const NOTHING: Self =
    Self { resizer: SelectedResizer::Absent, factory_sees_enabled: false, kept_enabled: Switch::Unwritten };
}

#[derive(Debug, Deserialize)]
struct Created {
  refused: bool,
  router: ModelRouter,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum LastCall {
  NoCall,
  RouterReplaced,
  DeployLayered,
  LayeringThrown,
  SectionParsed,
  ActorSpawned,
}

#[derive(Debug, Deserialize)]
struct ModelState {
  props: ModelDeployment,
  last: LastCall,
  before: ModelDeployment,
  given: ModelDeployment,
  created: Created,
  parsed: Parsed,
}

/// A scope of a user that takes the parts of the one it falls back to.
#[derive(Clone, Copy, Debug, PartialEq)]
struct JoiningScope(Parts);

impl Scope for JoiningScope {
  fn with_fallback(&self, other: Option<&Arc<dyn Scope>>) -> Option<Arc<dyn Scope>> {
    let Self(own) = *self;
    let joined = match other.and_then(|scope| scope.downcast_ref::<Self>()) {
      | Some(Self(theirs)) => Parts { first: own.first || theirs.first, second: own.second || theirs.second },
      | None => own,
    };
    Some(Arc::new(Self(joined)))
  }

  fn equals(&self, other: &dyn Scope) -> bool {
    other.downcast_ref() == Some(self)
  }

  fn to_message(&self) -> Message {
    Message::new(*self)
  }
}

/// A scope of a user that gives way to every other one.
#[derive(Clone, Copy, Debug, PartialEq)]
struct YieldingScope;

impl Scope for YieldingScope {
  fn with_fallback(&self, other: Option<&Arc<dyn Scope>>) -> Option<Arc<dyn Scope>> {
    other.cloned()
  }

  fn equals(&self, other: &dyn Scope) -> bool {
    other.downcast_ref() == Some(self)
  }

  fn to_message(&self) -> Message {
    Message::new(*self)
  }
}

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

/// The values the model names, built once per driver so that the user's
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

  fn strategy(name: &Name) -> Option<SupervisorStrategy> {
    let limit = match name.get()? {
      | "stop" => 1,
      | "restart" => 2,
      | other => panic!("unknown strategy {other}"),
    };
    Some(SupervisorStrategy::one_for_one_with_window(RestartLimit::new(limit), RestartWindow::Unbounded))
  }

  fn resizer(name: &Name) -> Option<DefaultResizer> {
    Some(match name.get()? {
      | "default-resizer" => DefaultResizer::defaults(),
      | "code-resizer" => DefaultResizer::new(2, 8, 1, 0.2, 0.3, 0.1, 10).expect("valid resizer"),
      | other => panic!("unknown resizer {other}"),
    })
  }

  fn mapping(&self, name: &Name) -> Option<ConsistentHashMapping> {
    name.get().map(|name| self.mappings[name].clone())
  }

  fn pool(&self, router: &ModelRouter) -> RouterConfig {
    let kind = match router.logic {
      | Logic::RoundRobin => PoolKind::RoundRobin,
      | Logic::Random => PoolKind::Random,
      | Logic::SmallestMailbox => PoolKind::SmallestMailbox,
      | Logic::Balancing => PoolKind::Balancing,
      | Logic::Hashing => PoolKind::ConsistentHashing { virtual_nodes_factor: 10 },
      | Logic::Absent | Logic::User => panic!("no pool of the model has this logic: {router:?}"),
    };
    let mut pool = RouterConfig::new(kind, router.size).with_pool_dispatcher(router.use_pool_dispatcher);
    if let Some(dispatcher) = router.router_dispatcher.get() {
      pool = pool.with_router_dispatcher(dispatcher);
    }
    if let Some(strategy) = Self::strategy(&router.strategy) {
      pool = pool.with_supervisor_strategy(strategy);
    }
    if let Some(resizer) = Self::resizer(&router.resizer) {
      pool = pool.with_resizer(resizer);
    }
    if let Some(mapping) = self.mapping(&router.hash_mapping) {
      pool = pool.with_hash_mapping(mapping);
    }
    pool
  }

  fn from_config(router: &ModelRouter) -> FromConfig {
    let mut from_config = FromConfig::default();
    if let Some(strategy) = Self::strategy(&router.strategy) {
      from_config = from_config.with_supervisor_strategy(strategy);
    }
    if let Some(resizer) = Self::resizer(&router.resizer) {
      from_config = from_config.with_resizer(resizer);
    }
    from_config
  }

  fn group(&self, router: &ModelRouter, kind: GroupKind) -> GroupRouterConfig {
    let paths = (0..router.size).map(|n| format!("/user/routee{n}")).collect();
    let group = GroupRouterConfig::new(kind, paths);
    match self.mapping(&router.hash_mapping) {
      | Some(mapping) => group.with_hash_mapping(mapping),
      | None => group,
    }
  }

  fn router(&self, router: &ModelRouter) -> DeployedRouter {
    match router.kind {
      | RouterKind::NoRouter => DeployedRouter::NoRouter,
      | RouterKind::Pool | RouterKind::BalancingPool | RouterKind::HashingPool => {
        DeployedRouter::PoolConfig(self.pool(router))
      },
      | RouterKind::FromConfig => DeployedRouter::FromConfig(Self::from_config(router)),
      | RouterKind::Group => DeployedRouter::GroupConfig(self.group(router, GroupKind::RoundRobin)),
      | RouterKind::HashingGroup => {
        DeployedRouter::GroupConfig(self.group(router, GroupKind::ConsistentHashing { virtual_nodes_factor: 10 }))
      },
      | RouterKind::CustomRouter => DeployedRouter::Custom(Arc::clone(&self.custom)),
    }
  }

  fn deployment(&self, deployment: &ModelDeployment) -> Deploy {
    Deploy {
      path: deployment.path.clone(),
      section: DeploymentSection {
        settings: deployment.config.iter().map(|(key, value)| (key.clone(), value.as_str().into())).collect(),
        ..resizers(deployment)
      },
      router: self.router(&deployment.router),
      scope: deployment.scope.setting(),
      dispatcher: deployment.dispatcher.setting(),
      mailbox: deployment.mailbox.setting(),
      ..Deploy::default()
    }
  }
}

fn resizers(deployment: &ModelDeployment) -> DeploymentSection {
  DeploymentSection {
    resizer: deployment.resizer.resizer().map_or_else(Default::default, Into::into),
    optimal_size_exploring_resizer: deployment.exploring.exploring().map_or_else(Default::default, Into::into),
    ..DeploymentSection::empty()
  }
}

/// The section `name` of the model, as a user writes it.
fn written_section(name: &str) -> DeploymentSection {
  let lower_2 = ResizerSection { lower_bound: 2.into(), ..ResizerSection::empty() };
  let resizer_off = ResizerSection { enabled: false.into(), ..ResizerSection::empty() };
  let exploring = |enabled: bool| OptimalSizeExploringResizerSection {
    enabled: enabled.into(),
    ..OptimalSizeExploringResizerSection::empty()
  };
  let (resizer, exploring) = match name {
    | "none" => (None, None),
    | "partialResizer" => (Some(lower_2), None),
    | "resizerOff" => (Some(resizer_off), None),
    | "exploringOn" => (None, Some(exploring(true))),
    | "exploringOff" => (None, Some(exploring(false))),
    | "both" => (Some(lower_2), Some(exploring(true))),
    | other => panic!("unknown section {other}"),
  };
  DeploymentSection {
    resizer: resizer.map_or_else(Default::default, Into::into),
    optimal_size_exploring_resizer: exploring.map_or_else(Default::default, Into::into),
    ..DeploymentSection::empty()
  }
}

/// The resizer that the deployer gives a pool of `section` (`Resizer.scala:80-90`).
fn selected_resizer(section: DeploymentSection) -> SelectedResizer {
  let pool = DeploymentSection { router: RouterSelection::RoundRobinPool.into(), ..section };
  let deployer = match Deployer::from_sections([(String::from("/pool"), pool)]) {
    | Ok(deployer) => deployer,
    | Err(DeployError::ResizerInitialization { .. }) => return SelectedResizer::BothRefused,
    | Err(other) => panic!("the sections of the model are valid: {other:?}"),
  };
  let deployed = deployer.lookup_path("/pool").expect("deployed");
  match &deployed.router {
    | DeployedRouter::Pool { resizer: None, .. } => SelectedResizer::Absent,
    | DeployedRouter::Pool { resizer: Some(DeployedResizer::Default(_)), .. } => SelectedResizer::Default,
    | DeployedRouter::Pool { resizer: Some(DeployedResizer::OptimalSizeExploring(_)), .. } => {
      SelectedResizer::Exploring
    },
    | other => panic!("a section with a pool deploys a pool, not {other:?}"),
  }
}

/// What the deployer makes of `section`: the resizer of a pool, the `resizer.enabled` that the factory of a user's
/// router is given, and the one that the deployment keeps (`Deployer.scala:270-305`).
fn parse(section: DeploymentSection) -> Parsed {
  let enabled = |section: &DeploymentSection| match section.resizer.given().and_then(|it| it.enabled.given().copied()) {
    | Some(true) => Switch::On,
    | Some(false) => Switch::Off,
    | None => Switch::Unwritten,
  };
  let factory_saw = Arc::new(Mutex::new(None));
  let routers = CustomRouterRegistry::new().with_router(SEEN_ROUTER, {
    let factory_saw = Arc::clone(&factory_saw);
    move |section: &DeploymentSection| {
      *factory_saw.lock().unwrap() = Some(enabled(section));
      Arc::new(MyRouter) as Arc<dyn CustomRouterConfig>
    }
  });
  let custom = DeploymentSection { router: RouterSelection::from_setting(SEEN_ROUTER).into(), ..section.clone() };
  let deployer = Deployer::from_sections_with_routers([(String::from("/custom"), custom)], &routers)
    .expect("the router of a user reads no resizer");
  let factory_saw = factory_saw.lock().unwrap().take().expect("the factory is called");
  Parsed {
    resizer: selected_resizer(section),
    factory_sees_enabled: factory_saw == Switch::On,
    kept_enabled: enabled(&deployer.lookup_path("/custom").expect("deployed").section),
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
  // A pool that asks for the `pool-dispatcher` of its path starts its routees on it (`RouterConfig.scala:217-221`).
  for name in ["config", "hashing", "plain", "someOther"] {
    settings
      .define_dispatcher(&format!("pekko.actor.deployment./{name}.pool-dispatcher"), MailboxDefinition::default());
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
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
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
fn expected_spawn(created: &Created) -> Spawned {
  if created.refused {
    return Spawned::Refused;
  }
  let size = created.router.size;
  match (created.router.kind, World::resizer(&created.router.resizer)) {
    | (RouterKind::NoRouter, _) => Spawned::Plain,
    | (_, None) => Spawned::Routees(size),
    | (_, Some(resizer)) => {
      let delta = resizer.capacity(&vec![Routee::NoRoutee; size]);
      let started = size.checked_add_signed(isize::try_from(delta).expect("a delta"));
      Spawned::Routees(started.expect("a size within the bounds"))
    },
  }
}

/// The first field of a walk that differs, after the action that made it differ.
#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Divergence {
  action: String,
  field: &'static str,
  model: String,
  system: String,
}

#[derive(Debug, Default)]
struct Seen {
  action: String,
  diverged: bool,
  steps: usize,
  found: BTreeSet<Divergence>,
  calls: BTreeSet<LastCall>,
  spawned: BTreeSet<Spawned>,
  /// The scope of each deployment with the one that the recipe had before.
  scopes: BTreeSet<(ModelScope, ModelScope)>,
}

impl Seen {
  /// Notes a difference, unless the walk has left the model before.
  fn compare<T: Debug + PartialEq>(&mut self, field: &'static str, model: &T, system: &T) {
    if self.diverged || model == system {
      return;
    }
    self.diverged = true;
    let (model, system) = (format!("{model:?}"), format!("{system:?}"));
    self.found.insert(Divergence { action: self.action.clone(), field, model, system });
  }
}

/// What the recipe, the deployer and the system show.
struct Real {
  world: Rc<World>,
  deploy: Deploy,
  last: LastCall,
  spawned: Option<Spawned>,
  parsed: Parsed,
  seen: Rc<RefCell<Seen>>,
}

impl Real {
  fn compare(&self, model: &ModelState) {
    let mut seen = self.seen.borrow_mut();
    let (expected, system) = (self.world.deployment(&model.props), &self.deploy);
    seen.compare("last", &model.last, &self.last);
    seen.compare("path", &expected.path, &system.path);
    seen.compare("config", &expected.section.settings, &system.section.settings);
    let upper_bound = |deploy: &Deploy| deploy.section.resizer.given().map(|resizer| resizer.upper_bound.clone());
    seen.compare("upperBound", &upper_bound(&expected), &upper_bound(system));
    seen.compare("resizer", &expected.section.resizer, &system.section.resizer);
    let exploring = &system.section.optimal_size_exploring_resizer;
    seen.compare("exploring", &expected.section.optimal_size_exploring_resizer, exploring);
    seen.compare("section", &expected.section, &system.section);
    seen.compare("router", &expected.router, &system.router);
    seen.compare("scope", &expected.scope, &system.scope);
    seen.compare("dispatcher", &expected.dispatcher, &system.dispatcher);
    seen.compare("mailbox", &expected.mailbox, &system.mailbox);
    seen.compare("deploy", &expected, system);
    seen.compare("parsed", &model.parsed, &self.parsed);
    if let Some(spawned) = &self.spawned {
      seen.compare("created", &expected_spawn(&model.created), spawned);
    }
    if !seen.diverged {
      seen.calls.insert(self.last);
      seen.spawned.extend(self.spawned);
      if self.last == LastCall::DeployLayered {
        seen.scopes.insert((model.given.scope, model.before.scope));
      }
    }
  }
}

enum Side {
  Model(Box<ModelState>),
  Real(Box<Real>),
}

impl Debug for Side {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::Model(model) => model.fmt(formatter),
      | Self::Real(real) => real.deploy.fmt(formatter),
    }
  }
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(|state| Self::Model(Box::new(state)))
  }
}

impl PartialEq for Side {
  /// Notes the differences and goes on, so that every walk is replayed.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Real(real)) | (Self::Real(real), Self::Model(model)) => real.compare(model),
      | _ => panic!("a state of the model is compared with one of the system"),
    }
    true
  }
}

struct DeployFallback {
  world: Rc<World>,
  props: Props,
  last: LastCall,
  spawned: Option<Spawned>,
  parsed: Parsed,
  seen: Rc<RefCell<Seen>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// The deployment that the mutants of `withDeploy` layer: they are fixed in the model.
fn mutant_deployment(action: &str) -> Option<Deploy> {
  let deploy = Deploy::default();
  Some(match action {
    | "bugWithDeployEmptyOverrides" => Deploy { mailbox: "deploy-mailbox".into(), ..deploy },
    | "bugWithDeployWholeObject" => {
      let resizer = ResizerSection { lower_bound: 2.into(), ..ResizerSection::empty() }.into();
      Deploy { section: DeploymentSection { resizer, ..DeploymentSection::empty() }, ..deploy }
    },
    | "bugWithDeployScopeNotAsked" => {
      Deploy { scope: ModelScope::JoiningScope(Parts { first: true, second: false }).setting(), ..deploy }
    },
    | _ => return None,
  })
}

impl DeployFallback {
  fn new(seen: Rc<RefCell<Seen>>) -> Self {
    Self {
      world: Rc::new(World::new()),
      props: Props::new(|| Silent),
      last: LastCall::NoCall,
      spawned: None,
      parsed: Parsed::NOTHING,
      seen,
    }
  }

  fn layer(&mut self, deployment: &Deploy) {
    self.last = match catch_unwind(AssertUnwindSafe(|| self.props.clone().with_deploy(deployment))) {
      | Ok(layered) => {
        self.props = layered;
        LastCall::DeployLayered
      },
      | Err(_) => LastCall::LayeringThrown,
    };
  }

  fn spawn_at(&mut self, name: &str) {
    let spawned = spawn(&self.props, name, self.props.deploy().router != DeployedRouter::NoRouter);
    self.spawned = Some(spawned);
    self.last = LastCall::ActorSpawned;
  }

  fn parse(&mut self, section: DeploymentSection) {
    self.parsed = parse(section);
    self.last = LastCall::SectionParsed;
  }

  /// `withRouter(r)`: the recipe's router becomes `r` whole.
  fn replace_router(&mut self, router: &ModelRouter) {
    let props = self.props.clone();
    self.props = match self.world.router(router) {
      | DeployedRouter::PoolConfig(pool) => props.with_router(pool),
      | DeployedRouter::GroupConfig(group) => props.with_group_router(group),
      | DeployedRouter::FromConfig(from_config) => props.with_from_config(from_config),
      | other => panic!("the model gives withRouter a pool, a group or FromConfig, not {other:?}"),
    };
    self.last = LastCall::RouterReplaced;
  }
}

impl ReplayDriver for DeployFallback {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    {
      let mut seen = self.seen.borrow_mut();
      seen.steps += 1;
      action.clone_into(&mut seen.action);
      if action == START {
        seen.diverged = false;
      }
      if seen.diverged {
        return Ok(());
      }
    }
    match action {
      | START => *self = Self::new(Rc::clone(&self.seen)),
      | "withRouter" => self.replace_router(&pick(step, "router")?),
      | "withDeploy" => {
        let given: ModelDeployment = pick(step, "deploy")?;
        self.layer(&self.world.deployment(&given));
      },
      | "parseSection" => {
        let name: String = pick(step, "section")?;
        self.parse(written_section(&name));
      },
      | "spawnAt" => {
        let name: String = pick(step, "name")?;
        self.spawn_at(&name);
      },
      | "bugSpawnCodeFirst" => self.spawn_at("config"),
      | "bugParseFromKeptSection" => self.parse(written_section("partialResizer")),
      | "bugParseTakesDefaultOfBoth" => self.parse(written_section("both")),
      | other => match mutant_deployment(other) {
        | Some(deployment) => self.layer(&deployment),
        | None => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Side::Real(Box::new(Real {
      world: Rc::clone(&self.world),
      deploy: self.props.deploy(),
      last: self.last,
      spawned: self.spawned,
      parsed: self.parsed,
      seen: Rc::clone(&self.seen),
    })))
  }
}

impl State<DeployFallback> for Side {
  fn from_driver(driver: &DeployFallback) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for DeployFallback {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that take the steps of the action `step`.
fn replay(step: &str, size: (usize, usize), mode: ReplayMode) -> Seen {
  let seen = Rc::<RefCell<Seen>>::default();
  let driver = DeployFallback::new(Rc::clone(&seen));
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: Some(START.to_string()),
      step: Some(step.to_string()),
      max_samples: Some(size.0),
      max_steps: Some(size.1),
      seed: "0x2501".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let seen = seen.take();
  assert_eq!(seen.steps, size.0 * (size.1 + 1), "{step}: every step of every walk is replayed");
  seen
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(mode: ReplayMode) {
  let seen = replay("step", WALKS, mode);
  assert!(seen.found.is_empty(), "the recipe, the deployer or a system left the model: {:#?}", seen.found);
  assert_eq!(seen.calls.len(), 6, "every way in which a call ends: {:?}", seen.calls);
  for spawned in [Spawned::Refused, Spawned::Plain, Spawned::Routees(4), Spawned::Routees(6), Spawned::Routees(12)] {
    assert!(seen.spawned.contains(&spawned), "no walk made {spawned:?}: {:?}", seen.spawned);
  }
  let joining = |first, second| ModelScope::JoiningScope(Parts { first, second });
  for given in [ModelScope::NoScopeGiven, ModelScope::LocalScope, ModelScope::YieldingScope, joining(true, false)] {
    for before_given in [false, true] {
      let layered =
        |pair: &(ModelScope, ModelScope)| pair.0 == given && (pair.1 != ModelScope::NoScopeGiven) == before_given;
      assert!(seen.scopes.iter().any(layered), "no walk layered {given:?}, a scope before: {before_given}");
    }
  }
  let joined = (joining(true, false), joining(false, true));
  assert!(seen.scopes.contains(&joined), "no walk joined two scopes: {:?}", seen.scopes);
}

/// The walks of a broken model leave the recipe, the deployer or the system after `action` alone, and in `field`
/// alone. `difference` has the values of the model and the system.
fn assert_rejects(mode: ReplayMode, step: &str, action: &str, field: &str, differences: &[(&str, &str)]) {
  let found: Vec<_> = replay(step, BROKEN_WALKS, mode)
    .found
    .into_iter()
    .map(|found| (found.action, found.field, found.model, found.system))
    .collect();
  let expected: Vec<_> = differences
    .iter()
    .map(|(model, system)| (action.to_owned(), field, (*model).to_owned(), (*system).to_owned()))
    .collect();
  assert_eq!(found, expected, "{step}: the action, the field, and its values in the model and the system");
}

/// The code wins over the section of `/config` at the spawn, and makes its twelve routees.
fn rejects_code_beats_section(mode: ReplayMode) {
  assert_rejects(mode, "bugStepCodeBeatsSection", "bugSpawnCodeFirst", "created", &[("Routees(12)", "Routees(4)")]);
}

/// A deployment that names no dispatcher empties the one of the recipe.
fn rejects_empty_name_overrides(mode: ReplayMode) {
  assert_rejects(
    mode,
    "bugStepEmptyNameOverrides",
    "bugWithDeployEmptyOverrides",
    "dispatcher",
    &[("NotGiven", "Given(\"deploy-dispatcher\")")],
  );
}

/// The `resizer` of the deployment is taken whole, and the upper bound of the recipe is lost.
fn rejects_nested_whole(mode: ReplayMode) {
  assert_rejects(
    mode,
    "bugStepNestedWhole",
    "bugWithDeployWholeObject",
    "upperBound",
    &[("Some(NotGiven)", "Some(Given(9))")],
  );
}

/// A given scope is kept without being asked for its fallback.
fn rejects_scope_not_asked(mode: ReplayMode) {
  assert_rejects(
    mode,
    "bugStepScopeNotAsked",
    "bugWithDeployScopeNotAsked",
    "scope",
    &[(
      "Given(JoiningScope(Parts { first: true, second: false }))",
      "Given(JoiningScope(Parts { first: true, second: true }))",
    )],
  );
}

/// The router of a user is built from the section that the deployment keeps, with `resizer.enabled` off.
fn rejects_factory_sees_kept(mode: ReplayMode) {
  assert_rejects(
    mode,
    "bugStepFactorySeesKept",
    "bugParseFromKeptSection",
    "parsed",
    &[(
      "Parsed { resizer: Default, factory_sees_enabled: false, kept_enabled: Off }",
      "Parsed { resizer: Default, factory_sees_enabled: true, kept_enabled: Off }",
    )],
  );
}

/// A section that enables both resizers gets the default one.
fn rejects_both_enabled_not_refused(mode: ReplayMode) {
  assert_rejects(
    mode,
    "bugStepBothEnabledNotRefused",
    "bugParseTakesDefaultOfBoth",
    "parsed",
    &[(
      "Parsed { resizer: Default, factory_sees_enabled: true, kept_enabled: Off }",
      "Parsed { resizer: BothRefused, factory_sees_enabled: true, kept_enabled: Off }",
    )],
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_fallback_replay() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_fallback_replay_rejects_the_code_beats_section_mutant() {
  rejects_code_beats_section(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_fallback_replay_rejects_the_empty_name_overrides_mutant() {
  rejects_empty_name_overrides(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_fallback_replay_rejects_the_nested_whole_mutant() {
  rejects_nested_whole(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_fallback_replay_rejects_the_scope_not_asked_mutant() {
  rejects_scope_not_asked(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_fallback_replay_rejects_the_factory_sees_kept_mutant() {
  rejects_factory_sees_kept(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_fallback_replay_rejects_the_both_enabled_not_refused_mutant() {
  rejects_both_enabled_not_refused(mode_of_the_run());
}

#[test]
fn deploy_fallback_cached_replay() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn deploy_fallback_cached_replay_rejects_the_code_beats_section_mutant() {
  rejects_code_beats_section(ReplayMode::Cache);
}

#[test]
fn deploy_fallback_cached_replay_rejects_the_empty_name_overrides_mutant() {
  rejects_empty_name_overrides(ReplayMode::Cache);
}

#[test]
fn deploy_fallback_cached_replay_rejects_the_nested_whole_mutant() {
  rejects_nested_whole(ReplayMode::Cache);
}

#[test]
fn deploy_fallback_cached_replay_rejects_the_scope_not_asked_mutant() {
  rejects_scope_not_asked(ReplayMode::Cache);
}

#[test]
fn deploy_fallback_cached_replay_rejects_the_factory_sees_kept_mutant() {
  rejects_factory_sees_kept(ReplayMode::Cache);
}

#[test]
fn deploy_fallback_cached_replay_rejects_the_both_enabled_not_refused_mutant() {
  rejects_both_enabled_not_refused(ReplayMode::Cache);
}

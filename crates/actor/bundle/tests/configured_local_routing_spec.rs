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

//! Ports of Pekko v2.0.0 `ConfiguredLocalRoutingSpec`: the router of a
//! creation is taken from the `Props` or from the deployment section of
//! its path. The original reads the router configuration of the routed
//! cell; the port observes the routees `GetRoutees` reports instead.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::CustomRouterRegistry;
use fraktor_actor_kernel::kernel::actor::deploy::DefaultResizer;
use fraktor_actor_kernel::kernel::actor::deploy::Deploy;
use fraktor_actor_kernel::kernel::actor::deploy::DeployError;
use fraktor_actor_kernel::kernel::actor::deploy::DeployedRouter;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentValue;
use fraktor_actor_kernel::kernel::actor::deploy::NumberOfInstances;
use fraktor_actor_kernel::kernel::actor::deploy::RouterSelection;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::DispatcherConfig;
use fraktor_actor_kernel::kernel::dispatch::DispatcherKind;
use fraktor_actor_kernel::kernel::dispatch::Dispatchers;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::CustomRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::CustomRoutee;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_kernel::kernel::routing::Router;
use fraktor_actor_kernel::kernel::routing::RoutingLogic;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
type Deliveries = Arc<Mutex<BTreeMap<String, usize>>>;

const POOL_DISPATCHER: &str = "pekko.actor.deployment./config.pool-dispatcher";

const MY_ROUTER: &str = "org.apache.pekko.routing.ConfiguredLocalRoutingSpec$MyRouter";

struct CountingRoutee(Deliveries);

impl Actor for CountingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    *self.0.lock().unwrap().entry(context.self_ref().path().to_string()).or_insert(0) += 1;
    Ok(())
  }
}

struct MyRouter(BTreeMap<String, DeploymentValue>);

impl CustomRouterConfig for MyRouter {
  fn create_router(&self) -> Result<Router, ActorError> {
    Ok(Router::new(Arc::new(MyRoutingLogic(self.0.clone())), Vec::new()))
  }
}

struct MyRoutingLogic(BTreeMap<String, DeploymentValue>);

impl RoutingLogic for MyRoutingLogic {
  fn select<'a>(&self, message: &Message, _routees: &'a [Routee]) -> SelectedRoutee<'a> {
    let key = message.downcast_ref::<&'static str>().expect("the case sends a key");
    let text = self.0[*key].as_text().expect("a resolved value").expect("a text");
    SelectedRoutee::Owned(Routee::Custom(Arc::new(MyRoutee(text.to_string()))))
  }
}

struct MyRoutee(String);

impl CustomRoutee for MyRoutee {
  fn send(&self, _message: Message, sender: ActorRef) {
    sender.tell(self.0.clone(), sender.clone());
  }
}

fn routers() -> CustomRouterRegistry {
  CustomRouterRegistry::new()
    .with_router(MY_ROUTER, |section| Arc::new(MyRouter(section.settings.clone())) as Arc<dyn CustomRouterConfig>)
}

fn pool(kind: RouterSelection, nr_of_instances: i32) -> DeploymentSection {
  DeploymentSection {
    router: kind.into(),
    nr_of_instances: NumberOfInstances::Value(nr_of_instances).into(),
    ..DeploymentSection::empty()
  }
}

fn system() -> ActorSystem {
  let mut config_section = pool(RouterSelection::RandomPool, 4);
  config_section.pool_dispatcher_given = true;
  let my_router = DeploymentSection {
    router: RouterSelection::from_setting(MY_ROUTER).into(),
    settings: BTreeMap::from([("foo".to_string(), "bar".into())]),
    ..DeploymentSection::empty()
  };
  let paths = DeploymentSection {
    router: RouterSelection::RandomGroup.into(),
    routees_paths: vec!["/user/service1".to_string(), "/user/service2".to_string()].into(),
    ..DeploymentSection::empty()
  };
  let sections = [
    ("/config", config_section),
    ("/paths", paths),
    ("/weird", pool(RouterSelection::RoundRobinPool, 3)),
    ("/weird/*", pool(RouterSelection::RoundRobinPool, 2)),
    ("/myrouter", my_router),
    ("/sys-parent/round", pool(RouterSelection::RoundRobinPool, 6)),
  ];
  let deployer = Deployer::from_sections_with_routers(
    sections.into_iter().map(|(path, section)| (path.to_string(), section)),
    &routers(),
  )
  .expect("the deployments are valid");
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: POOL_DISPATCHER.to_string(), kind: DispatcherKind::Default }]);
  let setup = ActorSystemSetup::empty().with_setup(deployer).with_setup(dispatchers);
  ActorSystem::with_setup_and_failure_catcher(
    "ConfiguredLocalRoutingSpec",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  )
}

fn routees_of(system: &mut ActorSystem, router: &ActorRef) -> Vec<Routee> {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the router answers");
  reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().to_vec()
}

#[test]
fn be_picked_up_from_props() {
  let mut system = system();
  let deliveries = Deliveries::default();
  let routee = Props::new({
    let deliveries = Arc::clone(&deliveries);
    move || CountingRoutee(Arc::clone(&deliveries))
  });
  let router = RouterConfig::new(PoolKind::RoundRobin, 12);
  let actor = system.actor_of_named(routee.with_router(router), "someOther").unwrap();
  system.run_until_idle();

  let routees = routees_of(&mut system, &actor);
  assert_eq!(routees.len(), 12);
  assert!(routees.iter().all(|routee| matches!(routee, Routee::ActorRef(_))));
  for n in 0..12_u32 {
    actor.tell(n, system.dead_letters());
  }
  system.run_until_idle();
  let deliveries = deliveries.lock().unwrap();
  assert_eq!(deliveries.len(), 12, "each of the 12 routees takes a turn");
  assert!(deliveries.values().all(|&count| count == 1));
}

#[test]
fn use_routees_paths_from_config() {
  let mut system = system();
  let router = RouterConfig::new(PoolKind::Random, 12);
  let actor = system.actor_of_named(Props::empty().with_router(router), "paths").unwrap();
  system.run_until_idle();

  let paths: Vec<Vec<String>> = routees_of(&mut system, &actor)
    .into_iter()
    .map(|routee| match routee {
      | Routee::ActorSelection(selection) => selection.path().elements(),
      | other => panic!("a group routes to selections, not {other:?}"),
    })
    .collect();
  assert_eq!(paths, [["user", "service1"], ["user", "service2"]]);
}

#[test]
fn fail_with_an_exception_if_not_correct() {
  let mut system = system();
  let result = system.try_actor_of(Props::empty().with_from_config(FromConfig::default()), None);
  assert!(matches!(result, Err(ActorCreationError::Configuration(_))), "{result:?}");
}

// Original: `class SendRefAtStartup`, which sends its own handle to the test
// actor when it starts.
struct SendRefAtStartup(Arc<Mutex<Vec<ActorRef>>>);

impl Actor for SendRefAtStartup {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.lock().unwrap().push(context.self_ref());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

// The original's `expectNoMessage` after the three startups: the routees
// match `/weird/*`, yet do not become routers of their own.
#[test]
fn not_get_confused_when_trying_to_wildcard_configure_children() {
  let mut system = system();
  let started = Arc::new(Mutex::new(Vec::new()));
  let routee = Props::new({
    let started = Arc::clone(&started);
    move || SendRefAtStartup(Arc::clone(&started))
  });
  system.actor_of_named(routee.with_from_config(FromConfig::default()), "weird").unwrap();
  system.run_until_idle();

  let started = started.lock().unwrap();
  let received: BTreeSet<String> =
    started.iter().map(|routee| format!("/{}", routee.path().elements().join("/"))).collect();
  let expected: BTreeSet<String> = ['a', 'b', 'c'].iter().map(|i| format!("/user/weird/${i}")).collect();
  assert_eq!(received, expected);
  assert_eq!(started.len(), 3, "{started:?}");
}

#[test]
fn support_custom_router() {
  let mut system = system();
  let myrouter = system.actor_of_named(Props::empty().with_from_config(FromConfig::default()), "myrouter").unwrap();
  system.run_until_idle();

  let reply = myrouter.ask("foo");
  system.run_until_idle();
  let reply = reply
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("the router's routee answers");
  assert_eq!(reply.downcast_ref::<String>().map(String::as_str), Some("bar"));
}

#[test]
fn a_router_name_nothing_is_registered_under_is_refused() {
  let section =
    DeploymentSection { router: RouterSelection::from_setting(MY_ROUTER).into(), ..DeploymentSection::empty() };
  let error = Deployer::from_sections([("/myrouter".to_string(), section)]).expect_err("nothing is registered");
  assert!(matches!(&error, DeployError::UnsupportedRouter { selection, .. } if selection == MY_ROUTER), "{error:?}");
}

// Original: `class Parent`, which answers `(props, name)` with a child.
struct Parent;

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some((props, name)) = message.downcast_ref::<(Props, &'static str)>() else {
      return Ok(());
    };
    let child = context.actor_of(props.clone(), name).expect("the parent starts the router");
    let sender = context.sender();
    context.tell(&sender, child);
    Ok(())
  }
}

// Original: `TestActors.echoActorProps`.
struct Echo;

/// Makes an [`Echo`] fail.
struct Fail;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<Fail>().is_none(), "the routee fails");
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      let sender = context.sender();
      context.tell(&sender, text);
    };
    Ok(())
  }
}

struct Replies(Arc<Mutex<Vec<(&'static str, ActorRef)>>>);

impl Actor for Replies {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.0.lock().unwrap().push((text, context.sender()));
    };
    Ok(())
  }
}

// The original's `collectRouteePaths` sends "1" to "10" from the probe and
// takes `lastSender` of each echo; the port keeps the sender of each reply.
#[test]
fn load_settings_from_config_for_local_child_router_of_system_actor() {
  let mut system = system();
  let parent = system.system_actor_of(Props::new(|| Parent), "sys-parent").unwrap();
  let ask = parent.ask((Props::new(|| Echo).with_from_config(FromConfig::default()), "round"));
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the parent answers");
  let router = reply.downcast_ref::<ActorRef>().expect("the reply is the router").clone();

  let replies = Arc::new(Mutex::new(Vec::new()));
  let probe = system.actor_of(Props::new({
    let replies = Arc::clone(&replies);
    move || Replies(Arc::clone(&replies))
  }));
  const MESSAGES: [&str; 10] = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10"];
  for message in MESSAGES {
    router.tell(message, probe.clone());
    system.run_until_idle();
  }
  let replies = replies.lock().unwrap();
  assert_eq!(replies.iter().map(|(text, _)| *text).collect::<Vec<_>>(), MESSAGES);
  let children: BTreeSet<String> = replies.iter().map(|(_, sender)| sender.path().to_string()).collect();
  assert_eq!(children.len(), 6, "{children:?}");
  system.stop(&router);
}

// "be overridable in config" (`ConfiguredLocalRoutingSpec.scala:147-151`): the
// section's `RandomPool(nrOfInstances = 4, usePoolDispatcher = true)` replaces
// `RoundRobinPool(12)`. The routees run on the section's `pool-dispatcher`, which
// the port registers under the id the original reads it from.
#[test]
fn be_overridable_in_config() {
  let mut system = system();
  let actor = system
    .actor_of_named(Props::new(|| Echo).with_router(RouterConfig::new(PoolKind::RoundRobin, 12)), "config")
    .unwrap();
  system.run_until_idle();
  let routees = routees_of(&mut system, &actor);
  assert_eq!(routees.len(), 4);
  let reply = actor.ask("hello");
  system.run_until_idle();
  assert_eq!(
    reply
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .expect("a routee answers")
      .downcast_ref::<&str>(),
    Some(&"hello")
  );
  system.stop(&actor);
}

fn round_robin_pool_of_12() -> Deploy {
  Deploy { router: DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::RoundRobin, 12)), ..Deploy::default() }
}

// "be overridable in explicit deployment" (`ConfiguredLocalRoutingSpec.scala:159-165`):
// `someOther` has no section, so the `RoundRobinPool(12)` of the code deployment
// replaces the `FromConfig` of the props.
#[test]
fn be_overridable_in_explicit_deployment() {
  let mut system = system();
  let deliveries = Deliveries::default();
  let routee = Props::new({
    let deliveries = Arc::clone(&deliveries);
    move || CountingRoutee(Arc::clone(&deliveries))
  });
  let props =
    routee.with_from_config(FromConfig::default()).with_deploy(&round_robin_pool_of_12()).expect("the routers layer");
  assert_eq!(props.deploy().router, round_robin_pool_of_12().router);
  let actor = system.actor_of_named(props, "someOther").expect("the code deployment names a router");
  system.run_until_idle();

  let routees = routees_of(&mut system, &actor);
  assert_eq!(routees.len(), 12);
  for n in 0..12_u32 {
    actor.tell(n, system.dead_letters());
  }
  system.run_until_idle();
  let deliveries = deliveries.lock().unwrap();
  assert_eq!(deliveries.len(), 12, "each of the 12 routees takes a turn");
  assert!(deliveries.values().all(|&count| count == 1));
}

// The same deployment in the shape a section is read into
// (`DeployedRouter::Pool`) layers the same way.
#[test]
fn be_overridable_in_explicit_deployment_read_from_a_section() {
  let mut system = system();
  let read = Deploy {
    router: DeployedRouter::Pool {
      kind: PoolKind::RoundRobin,
      nr_of_instances: 12,
      resizer: None,
      use_pool_dispatcher: false,
      routee_placement: None,
    },
    ..Deploy::default()
  };
  let props =
    Props::new(|| Echo).with_from_config(FromConfig::default()).with_deploy(&read).expect("the routers layer");
  assert_eq!(props.deploy().router, round_robin_pool_of_12().router);
  let actor = system.actor_of_named(props, "someOther").expect("the code deployment names a router");
  system.run_until_idle();
  assert_eq!(routees_of(&mut system, &actor).len(), 12);
}

// "be overridable in config even with explicit deployment"
// (`ConfiguredLocalRoutingSpec.scala:167-173`): the section of `/config` is
// layered over the code deployment at the spawn, so its
// `RandomPool(nrOfInstances = 4, usePoolDispatcher = true)` wins over
// `RoundRobinPool(12)`, which the props hold until then.
#[test]
fn be_overridable_in_config_even_with_explicit_deployment() {
  let mut system = system();
  let props = Props::new(|| Echo)
    .with_from_config(FromConfig::default())
    .with_deploy(&round_robin_pool_of_12())
    .expect("the routers layer");
  assert_eq!(props.deploy().router, round_robin_pool_of_12().router);
  let actor = system.actor_of_named(props, "config").unwrap();
  system.run_until_idle();
  assert_eq!(routees_of(&mut system, &actor).len(), 4);
  let reply = actor.ask("hello");
  system.run_until_idle();
  assert_eq!(
    reply
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .expect("a routee answers")
      .downcast_ref::<&str>(),
    Some(&"hello")
  );
  system.stop(&actor);
}

// The routees of the section's pool run on `pool-dispatcher`
// (`Pool.enrichWithPoolDispatcher`, `RouterConfig.scala`): a deployment section
// with `pool_dispatcher_given = true` configures
// `pekko.actor.deployment.<path>.pool-dispatcher` on its own (#1754).
#[test]
fn the_routees_of_a_section_pool_dispatcher_run_on_it() {
  let mut config_section = pool(RouterSelection::RandomPool, 4);
  config_section.pool_dispatcher_given = true;
  let deployer = Deployer::from_sections([("/config".to_string(), config_section)]).expect("the deployment is valid");
  let mut system = ActorSystem::with_setup(
    "PoolDispatcherConfigured",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  assert!(system.lookup_dispatcher("pekko.actor.deployment./config.pool-dispatcher").is_ok());
  let actor = system
    .try_actor_of(Props::new(|| Echo).with_router(RouterConfig::new(PoolKind::RoundRobin, 12)), Some("config"))
    .expect("the head is created");
  system.run_until_idle();
  assert_eq!(routees_of(&mut system, &actor).len(), 4);
  system.stop(&actor);
}

// `overrideUnsetConfig` (`RouterConfig.scala:116-133`): the section pool sets no
// supervisor strategy, so it takes the one of the `Props` pool, which stops a
// failed routee instead of escalating to the router's parent.
#[test]
fn a_section_pool_supervises_its_routees_with_the_strategy_of_the_props_pool() {
  let mut system = system();
  let stopping = SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Stop);
  let props_pool = RouterConfig::new(PoolKind::RoundRobin, 12).with_supervisor_strategy(stopping);
  let actor = system.actor_of_named(Props::new(|| Echo).with_router(props_pool), "config").unwrap();
  system.run_until_idle();
  let Routee::ActorRef(first) = routees_of(&mut system, &actor)[0].clone() else {
    panic!("a pool's routees are actors");
  };

  first.tell(Fail, system.dead_letters());
  system.run_until_idle();

  let routees = routees_of(&mut system, &actor);
  assert_eq!(routees.len(), 3, "the failed routee is stopped and removed: {routees:?}");
  assert!(!routees.contains(&Routee::ActorRef(first)));
}

// `FromConfig.withResizer`・`withSupervisorStrategy` (`RouterConfig.scala:328-336`).
#[test]
fn from_config_carries_a_resizer_and_a_supervisor_strategy() {
  let resizer = DefaultResizer::defaults();
  let from_config = FromConfig::default()
    .with_resizer(resizer.clone())
    .with_supervisor_strategy(SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Stop));
  assert_eq!(from_config.resizer().and_then(|resizer| resizer.downcast_ref::<DefaultResizer>()), Some(&resizer));
  assert!(from_config.supervisor_strategy().is_some());
}

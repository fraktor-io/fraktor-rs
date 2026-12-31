// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The dispatcher and mailbox of a deployment override the `Props` of an
//! actor created at its path, as `LocalActorRefProvider.actorOf` does
//! (Pekko v2.0.0 `ActorRefProvider.scala:691-708`).

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{mpsc, Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::Deploy;
use fraktor_actor_kernel::kernel::actor::deploy::DeployedRouter;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::deploy::NumberOfInstances;
use fraktor_actor_kernel::kernel::actor::deploy::RouterSelection;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxDefinition;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxKind;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::logging::{LogEvent, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::AdjustPoolSize;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;

use fraktor_actor_kernel::kernel::actor::dispatch_settings::PushTimeout;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::mem;
const BOUNDED: &str = "pekko.actor.mailbox.bounded-queue-based";
const UNBOUNDED_DEQUE: &str = "pekko.actor.mailbox.unbounded-deque-based";
const BURST: [&str; 3] = ["first", "second", "third"];

type Received = Arc<Mutex<Vec<&'static str>>>;

struct Recorder(Received);

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.0.lock().unwrap().push(text);
    };
    Ok(())
  }
}

fn recorder() -> (Props, Received) {
  let received = Received::default();
  let sink = Arc::clone(&received);
  (Props::new(move || Recorder(Arc::clone(&sink))), received)
}

fn section(dispatcher: &str, mailbox: &str) -> DeploymentSection {
  DeploymentSection {
    dispatcher: dispatcher.to_string().into(),
    mailbox: mailbox.to_string().into(),
    ..DeploymentSection::empty()
  }
}

fn system(deployments: &[(&str, DeploymentSection)]) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(BOUNDED, MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO))
    .define_dispatcher("bounded-dispatcher", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO))
    .set_dispatcher_mailbox_kind("bounded-dispatcher", MailboxKind::Bounded);
  let deployer = Deployer::from_sections(deployments.iter().map(|(path, section)| (path.to_string(), section.clone())))
    .expect("the deployments are valid");
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(deployer);
  ActorSystem::with_setup("DeploymentWiring", Arc::new(ChannelBoundary::new()), setup)
}

fn burst(system: &mut ActorSystem, actor: &ActorRef, received: &Received) -> Vec<&'static str> {
  for text in BURST {
    actor.tell(text, actor.clone());
  }
  system.run_until_idle();
  mem::take(&mut *received.lock().unwrap())
}

fn is_configuration_error(result: Result<ActorRef, ActorCreationError>) -> bool {
  matches!(result, Err(ActorCreationError::Configuration(_)))
}

#[test]
fn a_deployed_mailbox_bounds_the_actor_at_its_path_only() {
  let mut system = system(&[("/bounded", section("", BOUNDED))]);
  let (props, received) = recorder();
  let deployed = system.actor_of_named(props.clone(), "bounded").unwrap();
  assert_eq!(burst(&mut system, &deployed, &received), ["first", "second"]);
  let undeployed = system.actor_of_named(props, "free").unwrap();
  assert_eq!(burst(&mut system, &undeployed, &received), BURST);
}

#[test]
fn a_deployed_mailbox_overrides_the_mailbox_of_the_props() {
  let mut system = system(&[("/bounded", section("", BOUNDED))]);
  let (props, received) = recorder();
  let actor = system.actor_of_named(props.with_mailbox(UNBOUNDED_DEQUE), "bounded").unwrap();
  assert_eq!(burst(&mut system, &actor, &received), ["first", "second"]);
}

#[test]
fn a_deployed_dispatcher_overrides_the_dispatcher_of_the_props() {
  let mut system =
    system(&[("/via-dispatcher", section("bounded-dispatcher", "")), ("/absent", section("absent", ""))]);
  let (props, received) = recorder();
  let actor = system.actor_of_named(props.clone().with_dispatcher("absent"), "via-dispatcher").unwrap();
  assert_eq!(burst(&mut system, &actor, &received), ["first", "second"]);
  assert!(is_configuration_error(system.actor_of_named(props.clone().with_dispatcher("bounded-dispatcher"), "absent")));
  assert!(system.actor_of_named(props, "elsewhere").is_ok());
}

type SeenProps = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;

/// Records the dispatcher and the mailbox of `ActorContext::props`, and fails on every message.
struct PropsProbe(SeenProps);

impl PropsProbe {
  fn look(&self, context: &ActorContext<'_>) {
    let props = context.props();
    let names = (props.dispatcher().map(str::to_string), props.mailbox().map(str::to_string));
    self.0.lock().unwrap().push(names);
  }
}

impl Actor for PropsProbe {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.look(context);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.look(context);
    Err(ActorError::message("restart"))
  }
}

/// `ActorContext.props` (`ActorCell.scala:73`) returns the `Props` of the cell, which already have
/// the deployment applied (`ActorRefProvider.scala:691-708`), also after a restart.
#[test]
fn an_actor_reads_its_props_with_the_deployment_applied() {
  let mut system = system(&[("/deployed", section("", BOUNDED))]);
  let seen = SeenProps::default();
  let sink = Arc::clone(&seen);
  let props = Props::new(move || PropsProbe(Arc::clone(&sink)));
  let props = props.with_dispatcher("bounded-dispatcher").with_mailbox(UNBOUNDED_DEQUE);
  for (name, mailbox) in [("deployed", BOUNDED), ("free", UNBOUNDED_DEQUE)] {
    let actor = system.actor_of_named(props.clone(), name).unwrap();
    actor.tell("fail", actor.no_sender());
    system.run_until_idle();
    let names = (Some("bounded-dispatcher".to_string()), Some(mailbox.to_string()));
    // Before the first message, on it, and in the instance that replaces the failed one.
    assert_eq!(mem::take(&mut *seen.lock().unwrap()), [names.clone(), names.clone(), names]);
  }
}

#[test]
fn a_dispatcher_same_as_parent_inherits_from_parent() {
  let mut system = system(&[("/inherit", section("..", ""))]);
  let (props, received) = recorder();
  let actor = system.actor_of_named(props, "inherit").expect(".. inherits parent dispatcher");
  assert_eq!(burst(&mut system, &actor, &received), ["first", "second", "third"]);
}

struct Parent {
  child: Props,
  named: bool,
  report: mpsc::Sender<ActorRef>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = if self.named {
      context.actor_of(self.child.clone(), "child").unwrap()
    } else {
      context.actor_of_with_strategy(self.child.clone(), SupervisorStrategy::default_strategy())
    };
    self.report.send(child).unwrap();
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn child_of(system: &mut ActorSystem, child: Props, named: bool) -> ActorRef {
  let (report, children) = mpsc::channel();
  let parent = Props::new(move || Parent { child: child.clone(), named, report: report.clone() });
  system.actor_of_named(parent, "parent").unwrap();
  system.run_until_idle();
  children.try_recv().expect("the parent started its child")
}

#[test]
fn a_named_child_is_deployed_by_its_own_path() {
  let mut system = system(&[("/parent/child", section("", BOUNDED))]);
  let (props, received) = recorder();
  let child = child_of(&mut system, props, true);
  assert_eq!(burst(&mut system, &child, &received), ["first", "second"]);
}

#[test]
fn an_anonymous_child_is_deployed_by_its_generated_path() {
  let mut system = system(&[("/parent/*", section("", BOUNDED))]);
  let (props, received) = recorder();
  let child = child_of(&mut system, props, false);
  assert_eq!(burst(&mut system, &child, &received), ["first", "second"]);
}

#[test]
fn a_router_head_keeps_the_mailbox_of_its_props() {
  let mut system = system(&[("/pool", section("", BOUNDED))]);
  let (props, received) = recorder();
  let head = system.actor_of_named(props.with_router(pool(1)), "pool").unwrap();
  system.run_until_idle();
  assert_eq!(burst(&mut system, &head, &received), BURST);
}

fn pool(instances: usize) -> RouterConfig {
  RouterConfig::new(PoolKind::RoundRobin, instances)
}

#[test]
fn a_pool_routee_is_deployed_by_its_generated_path() {
  let mut system = system(&[("/pool/*", section("", BOUNDED))]);
  let (props, received) = recorder();
  let head = system.actor_of_named(props.with_router(pool(1)), "pool").unwrap();
  system.run_until_idle();
  assert_eq!(burst(&mut system, &head, &received), ["first", "second"]);
}

// The routee of a top-level pool is created when the user guardian starts
// the head, so its refused deployment fails the guardian, which shuts the
// system down (RepointableActorRef.scala L112-131).
#[test]
fn a_top_level_pool_whose_routee_is_refused_fails_the_user_guardian() {
  let mut system = system(&[("/pool/*", section("absent", ""))]);
  let (props, received) = recorder();
  let head = system.actor_of_named(props.with_router(pool(1)), "pool").expect("the handle returns at once");
  head.tell("first", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&head), "the head never starts");
  assert!(system.is_terminated(), "the failed guardian shuts the system down");
  assert!(received.lock().unwrap().is_empty());
}

struct PoolParent {
  pool: Props,
  report: mpsc::Sender<bool>,
}

impl Actor for PoolParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let refused = matches!(context.actor_of(self.pool.clone(), "pool"), Err(ActorCreationError::Configuration(_)));
    self.report.send(refused).unwrap();
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_child_pool_whose_routee_is_refused_is_refused_to_its_parent() {
  let mut system = system(&[("/parent/pool/*", section("absent", ""))]);
  let (report, refusals) = mpsc::channel();
  let pool = recorder().0.with_router(pool(1));
  system
    .actor_of_named(Props::new(move || PoolParent { pool: pool.clone(), report: report.clone() }), "parent")
    .unwrap();
  system.run_until_idle();
  assert!(refusals.try_recv().expect("the parent tried to start the pool"));
}

#[test]
fn a_routee_the_pool_adds_is_deployed_by_its_generated_path() {
  let mut system = system(&[("/pool/*", section("", BOUNDED))]);
  let (props, received) = recorder();
  let head = system.actor_of_named(props.with_router(pool(1)), "pool").unwrap();
  head.tell(AdjustPoolSize::new(1), system.dead_letters());
  let ask = head.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the pool answers");
  assert_eq!(reply.downcast_ref::<Routees>().unwrap().routees().len(), 2);
  for _ in 0..2 {
    for text in BURST {
      head.tell(text, head.clone());
    }
  }
  system.run_until_idle();
  assert_eq!(received.lock().unwrap().len(), 4, "each of the two bounded routees drops its third message");
}

fn spawn_outside(system: &ActorSystem, parent: &ActorRef, props: Props) -> Result<ActorRef, ActorCreationError> {
  system.downgrade().try_spawn_child(parent, props, Some("pool"), SupervisorStrategy::default_strategy())
}

#[test]
fn a_pool_started_from_outside_its_parent_is_deployed_by_its_routees_paths() {
  let mut system = system(&[("/parent/pool/*", section("", BOUNDED))]);
  let parent = system.actor_of_named(recorder().0, "parent").unwrap();
  let (props, received) = recorder();
  let head = spawn_outside(&system, &parent, props.with_router(pool(1))).unwrap();
  system.run_until_idle();
  assert_eq!(burst(&mut system, &head, &received), ["first", "second"]);
}

// `attachChild` returns the handle, and `RoutedActorCell.start` makes the routees when the
// parent handles `Supervise`. The refused routee fails the parent, and the pool keeps its
// name without ever starting (`RepointableActorRef.scala:112-135`, #3039).
#[test]
fn a_pool_started_from_outside_whose_routee_is_refused_never_starts() {
  let mut system = system(&[("/parent/pool/*", section("absent", ""))]);
  let parent = system.actor_of_named(recorder().0, "parent").unwrap();
  let (props, received) = recorder();
  let head = spawn_outside(&system, &parent, props.with_router(pool(1))).expect("the handle returns at once");
  head.tell("first", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&head), "the pool stays unstarted");
  assert!(!system.is_actor_terminated(&parent), "the parent has restarted");
  assert!(received.lock().unwrap().is_empty(), "nobody takes what the pool is sent");
}

// `ConsistentHashingPool.withFallback` and `ConsistentHashingGroup.withFallback`
// (`ConsistentHashing.scala:357-361, 427-431`) accept only `FromConfig`,
// `NoRouter` or the same consistent-hashing router and throw
// `IllegalArgumentException("Expected ConsistentHashingPool, got [...]")`
// otherwise. `LocalActorRefProvider.actorOf` reduces the routers outside the
// `try` that wraps failures into `ConfigurationException`
// (`ActorRefProvider.scala:728-731`), so the creation itself throws. Here the
// creation returns the refusal as a `ConfigurationError`.
fn consistent_hashing(router: RouterSelection) -> DeploymentSection {
  DeploymentSection {
    router: router.into(),
    nr_of_instances: NumberOfInstances::Value(2).into(),
    routees_paths: vec!["/user/a".to_string()].into(),
    ..DeploymentSection::empty()
  }
}

/// Creates `props` under `name` and returns the message of the configuration
/// error that refuses it.
fn refusal(system: &mut ActorSystem, props: &Props, name: &str) -> String {
  match system.try_actor_of(props.clone(), Some(name)) {
    | Err(ActorCreationError::Configuration(error)) => error.to_string(),
    | other => panic!("the creation of {name} must be refused by its configuration: {other:?}"),
  }
}

#[test]
fn a_consistent_hashing_section_refuses_another_kind_of_router() {
  let mut system = system(&[
    ("/pool", consistent_hashing(RouterSelection::ConsistentHashingPool)),
    ("/group", consistent_hashing(RouterSelection::ConsistentHashingGroup)),
  ]);
  let round_robin_pool = Props::empty().with_router(pool(2));
  let round_robin_group =
    Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/a".into()]));

  // The second creation is refused for its router again: the first one left no name behind.
  for _ in 0..2 {
    let pool = refusal(&mut system, &round_robin_pool, "pool");
    let group = refusal(&mut system, &round_robin_group, "group");
    assert!(pool.starts_with("Expected ConsistentHashingPool, got ["), "{pool}");
    assert!(group.starts_with("Expected ConsistentHashingGroup, got ["), "{group}");
  }
  let (props, _) = recorder();
  assert!(system.try_actor_of(props, Some("after")).is_ok(), "the system still creates actors");
}

#[test]
fn a_consistent_hashing_section_takes_from_config_and_the_same_router() {
  let mut system = system(&[
    ("/from-config", consistent_hashing(RouterSelection::ConsistentHashingPool)),
    ("/same", consistent_hashing(RouterSelection::ConsistentHashingPool)),
  ]);
  let same = RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 0 }, 2);

  for (name, props) in [
    ("from-config", Props::empty().with_from_config(FromConfig::default())),
    ("same", Props::empty().with_router(same)),
  ] {
    let created = system.try_actor_of(props, Some(name));
    assert!(created.is_ok(), "the creation of {name} was refused: {created:?}");
  }
}

/// `pekko.actor.debug.router-misconfiguration` (`ActorRefProvider.scala:677-685`).
#[test]
fn a_router_that_the_code_does_not_name_is_warned_of() {
  let deploy = Deploy {
    path: "/plain".to_string(),
    router: DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::RoundRobin, 2)),
    ..Deploy::default()
  };
  let mut deployer = Deployer::default();
  deployer.deploy(deploy).expect("the deployment is valid");
  let setup = ActorSystemSetup::empty()
    .with_setup(DebugSettings::defaults().with_router_misconfiguration(true))
    .with_setup(deployer);
  let mut system = ActorSystem::with_setup("DeploymentWiring", Arc::new(ChannelBoundary::new()), setup);
  let (warn, warnings) = mpsc::channel();
  let listener = system.function_ref("warnings", move |_sender, message| {
    let warning = message.downcast_ref::<Warning>().expect("a warning");
    drop(warn.send((warning.log_source().to_string(), warning.message().map(ToString::to_string))));
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>());

  let (props, received) = recorder();
  let actor = system.actor_of_named(props, "plain").expect("the actor is created all the same");
  let text = format!(
    "Configuration says that [{}] should be a router, but code disagrees. Remove the config or add a routerConfig to \
     its Props.",
    actor.path()
  );
  assert_eq!(warnings.try_iter().collect::<Vec<_>>(), [("LocalActorRefProvider".to_string(), Some(text))]);
  assert_eq!(burst(&mut system, &actor, &received), BURST);
}

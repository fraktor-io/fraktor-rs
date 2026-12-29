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

//! Ports of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/routing/RoutingSpec.scala`.
//!
//! The original's `testActor` receives the replies and the `Terminated`
//! notices; the port collects them with a probe actor, or asks.

use core::error::Error;
use core::time::Duration;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::NumberOfInstances;
use fraktor_actor_kernel::kernel::actor::deploy::RouterSelection;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::ActorKilledError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::RestartLimit;
use fraktor_actor_kernel::kernel::actor::supervision::RestartWindow;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::Resizer;
use fraktor_actor_kernel::kernel::routing::Routee;

use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct TestActor;

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Watcher {
  target: ActorRef,
  terminated: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated.lock().unwrap().push(terminated.target().clone());
    };
    Ok(())
  }
}

fn round_robin_pool(nr_of_instances: i32) -> DeploymentSection {
  DeploymentSection {
    router: RouterSelection::RoundRobinPool.into(),
    nr_of_instances: NumberOfInstances::Value(nr_of_instances).into(),
    ..DeploymentSection::empty()
  }
}

fn setup_with(sections: Vec<(&str, DeploymentSection)>) -> ActorSystemSetup {
  let deployer = Deployer::from_sections(sections.into_iter().map(|(path, section)| (path.to_string(), section)))
    .expect("the deployments are valid");
  ActorSystemSetup::empty().with_setup(deployer)
}

fn system_with(name: &str, sections: Vec<(&str, DeploymentSection)>) -> ActorSystem {
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup_with(sections))
}

/// The deployments of `RoutingSpec.config`.
fn deployments() -> Vec<(&'static str, DeploymentSection)> {
  vec![("/router1", round_robin_pool(3)), ("/router2", round_robin_pool(3)), ("/router3", round_robin_pool(0))]
}

fn system() -> ActorSystem {
  system_with("RoutingSpec", deployments())
}

fn test_actor() -> Props {
  Props::new(|| TestActor)
}

fn routee_count(system: &mut ActorSystem, router: &ActorRef) -> usize {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the router answers");
  reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().len()
}

#[test]
fn use_configured_nr_of_instances_when_from_config() {
  let mut system = system();
  let router = system.actor_of_named(test_actor().with_from_config(FromConfig::default()), "router1").unwrap();
  system.run_until_idle();
  assert_eq!(routee_count(&mut system, &router), 3);

  let terminated = Arc::new(Mutex::new(Vec::new()));
  let _watcher = system.actor_of(Props::new({
    let target = router.clone();
    let terminated = Arc::clone(&terminated);
    move || Watcher { target: target.clone(), terminated: Arc::clone(&terminated) }
  }));
  system.run_until_idle();
  system.stop(&router);
  system.run_until_idle();
  assert_eq!(terminated.lock().unwrap().as_slice(), &[router]);
}

#[test]
fn use_configured_nr_of_instances_when_router_is_specified() {
  let mut system = system();
  let pool = RouterConfig::new(PoolKind::RoundRobin, 2);
  let router = system.actor_of_named(test_actor().with_router(pool), "router2").unwrap();
  system.run_until_idle();
  assert_eq!(routee_count(&mut system, &router), 3);
}

#[test]
fn throw_suitable_exception_when_not_configured() {
  let mut system = system();
  let result = system.actor_of_named(test_actor().with_from_config(FromConfig::default()), "routerNotDefined");
  let Err(ActorCreationError::Configuration(error)) = result else {
    panic!("a router missing from the deployment is a configuration error: {result:?}");
  };
  assert!(error.to_string().contains("routerNotDefined"), "{error}");
  let cause = error.source().expect("the missing router is the cause").to_string();
  assert!(cause.contains("Configuration missing for router"), "{cause}");
}

#[test]
fn allow_external_configuration() {
  let mut system = system_with(
    "FromConfig",
    vec![(
      "/routed",
      DeploymentSection { router: RouterSelection::RoundRobinPool.into(), ..DeploymentSection::empty() },
    )],
  );
  assert!(system.actor_of_named(test_actor().with_from_config(FromConfig::default()), "routed").is_ok());
}

// Original: `class Echo extends Actor { def receive = { case _ => sender() ! self } }`
struct Echo;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    context.tell(&sender, context.self_ref());
    Ok(())
  }
}

/// Stands for the original's `testActor`: keeps every `ActorRef`,
/// `Terminated` and text it receives, in order.
#[derive(Clone, Debug, PartialEq)]
enum Received {
  Ref(ActorRef),
  Terminated(ActorRef, bool),
  Text(String),
}

struct Probe {
  watch: Vec<ActorRef>,
  received: Arc<Mutex<Vec<Received>>>,
}

impl Actor for Probe {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for target in &self.watch {
      context.watch(target)?;
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let received = if let Some(actor_ref) = message.downcast_ref::<ActorRef>() {
      Received::Ref(actor_ref.clone())
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      Received::Terminated(terminated.target().clone(), terminated.existence_confirmed())
    } else if let Some(&text) = message.downcast_ref::<&'static str>() {
      Received::Text(text.to_string())
    } else if let Some(text) = message.downcast_ref::<String>() {
      Received::Text(text.clone())
    } else {
      return Ok(());
    };
    self.received.lock().unwrap().push(received);
    Ok(())
  }
}

fn probe(system: &mut ActorSystem, watch: Vec<ActorRef>) -> (ActorRef, Arc<Mutex<Vec<Received>>>) {
  let received = Arc::new(Mutex::new(Vec::new()));
  let probe = system.actor_of(Props::new({
    let received = Arc::clone(&received);
    move || Probe { watch: watch.clone(), received: Arc::clone(&received) }
  }));
  system.run_until_idle();
  (probe, received)
}

fn take(received: &Arc<Mutex<Vec<Received>>>) -> Vec<Received> {
  mem::take(&mut *received.lock().unwrap())
}

// The original receives `c1` and `c2` with `expectMsgType`; the replies
// come in the order the round robin chose. It then waits with `awaitCond`
// until the router has handled `Terminated(c2)`; the port runs the system
// until it is idle, after which the router has handled it.
#[test]
fn evict_terminated_routees() {
  let mut system = system();
  let router = system.actor_of(Props::new(|| Echo).with_router(RouterConfig::new(PoolKind::RoundRobin, 2)));
  system.run_until_idle();
  let (test_actor, received) = probe(&mut system, vec![router.clone()]);
  router.tell("", test_actor.clone());
  router.tell("", test_actor.clone());
  system.run_until_idle();
  let replies = take(&received);
  let [Received::Ref(c1), Received::Ref(c2)] = replies.as_slice() else {
    panic!("the routees answer with themselves: {replies:?}");
  };
  let (c1, c2) = (c1.clone(), c2.clone());
  assert_ne!(c1, c2, "the round robin takes both routees");

  let (_watch_c2, c2_received) = probe(&mut system, vec![c2.clone()]);
  system.stop(&c2);
  system.run_until_idle();
  assert_eq!(take(&c2_received), [Received::Terminated(c2.clone(), true)]);

  router.tell("", test_actor.clone());
  router.tell("", test_actor);
  system.run_until_idle();
  assert_eq!(take(&received), [Received::Ref(c1.clone()), Received::Ref(c1.clone())]);

  system.stop(&c1);
  system.run_until_idle();
  assert_eq!(take(&received), [Received::Terminated(router, true)]);
}

/// Original: `OneForOneStrategy() { case e => testActor ! e; SupervisorStrategy.Escalate }`
fn escalator(test_actor: ActorRef) -> SupervisorStrategy {
  SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
    move |_, cause| {
      test_actor.tell(cause.clone(), test_actor.clone());
      Directive::Escalate
    },
  )
}

/// Kills the first routee of `router`, and checks that the router's strategy
/// saw the failure and that it was logged once, by the guardian it escalated to.
fn expect_kill_to_reach_the_strategy(spec: &mut FraktorSpec, test_actor: &mut TestProbe, router: &ActorRef) {
  test_actor.send(router, GetRoutees);
  spec.filter_events(&[EventFilter::of::<ActorKilledError>().with_occurrences(1)], |_| {
    let routees = test_actor.expect_msg_type::<Routees>();
    routees.routees()[0].send(Message::new(Kill), test_actor.ref_handle());
  });
  let cause = test_actor.expect_msg_type::<FailureCause>();
  assert!(cause.is::<ActorKilledError>(), "{cause:?}");
}

#[test]
fn set_supplied_supervisor_strategy() {
  let mut spec = FraktorSpec::with_setup("RoutingSpec", setup_with(deployments()));
  let mut test_actor = TestProbe::new(spec.system_mut());
  let escalator = escalator(test_actor.ref_handle());
  // The original sets the strategy as a constructor argument for one router and
  // with `withSupervisorStrategy` for the other. `RouterConfig` has only the
  // latter, so both routers are configured the same way.
  let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_supervisor_strategy(escalator);
  for _ in 0..2 {
    let router = spec.system_mut().actor_of(self::test_actor().with_router(pool.clone()));
    expect_kill_to_reach_the_strategy(&mut spec, &mut test_actor, &router);
  }
  spec.terminate();
}

#[test]
fn set_supplied_supervisor_strategy_for_from_config() {
  let mut spec = FraktorSpec::with_setup("RoutingSpec", setup_with(deployments()));
  let mut test_actor = TestProbe::new(spec.system_mut());
  let from_config = FromConfig::default().with_supervisor_strategy(escalator(test_actor.ref_handle()));
  let router = spec.system_mut().actor_of_named(self::test_actor().with_from_config(from_config), "router1").unwrap();
  expect_kill_to_reach_the_strategy(&mut spec, &mut test_actor, &router);
  spec.terminate();
}

// Original: `class Supervisor(override val supervisorStrategy: SupervisorStrategy)`
// whose `receive` is `case x: Props => sender() ! context.actorOf(x)`. The
// port's `actor_of` takes a name.
struct Supervisor {
  strategy: SupervisorStrategy,
}

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let child = context.actor_of(props.clone(), "router").expect("the router starts");
    context.tell(&context.sender(), child);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

// Original: `case x: String => throw new Exception(x)` and
// `override def postRestart(reason: Throwable): Unit = testActor ! "restarted"`.
struct Dies {
  test_actor: ActorRef,
}

impl Actor for Dies {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      panic!("{text}");
    };
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    context.tell(&self.test_actor, "restarted");
    Ok(())
  }
}

// The original's `restarter` sends the exception to `testActor`; the port
// records its text where the probe keeps what it receives, so the order
// against the probe's "restarted" holds. The original mutes the logged
// failure with `EventFilter`; the port does not read the log.
#[test]
fn default_to_all_for_one_always_escalate_strategy() {
  let mut system = system();
  let (test_actor, received) = probe(&mut system, Vec::new());
  let restarter = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider({
      let received = Arc::clone(&received);
      move |_, cause| {
        received.lock().unwrap().push(Received::Text(cause.message().expect("the failure carries text").to_string()));
        Directive::Restart
      }
    });
  let supervisor = system.actor_of(Props::new(move || Supervisor { strategy: restarter.clone() }));
  let routee_props = Props::new({
    let test_actor = test_actor.clone();
    move || Dies { test_actor: test_actor.clone() }
  });
  supervisor.tell(routee_props.with_router(RouterConfig::new(PoolKind::RoundRobin, 3)), test_actor.clone());
  system.run_until_idle();
  let replies = take(&received);
  let [Received::Ref(router)] = replies.as_slice() else {
    panic!("the supervisor answers with the router: {replies:?}");
  };

  router.tell("die", test_actor);
  system.run_until_idle();
  assert_eq!(
    take(&received),
    [
      Received::Text("die".to_string()),
      Received::Text("restarted".to_string()),
      Received::Text("restarted".to_string()),
      Received::Text("restarted".to_string()),
    ]
  );
}

struct StartsRouter;

impl Actor for StartsRouter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() != Some(&"start") {
      return Ok(());
    }
    let router = context
      .actor_of(Props::new(|| Forwarder).with_router(RouterConfig::new(PoolKind::RoundRobin, 2)), "router")
      .expect("the router starts");
    router.ask("hello").pipe_to(context.sender());
    Ok(())
  }
}

// Original: `def receive = { case x => sender() ! x }`
struct Forwarder;

impl Actor for Forwarder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      let sender = context.sender();
      context.tell(&sender, text);
    };
    Ok(())
  }
}

// The original creates the router with `context.actorOf(props)`; the port
// names it, as `ActorContext::actor_of` takes a name.
#[test]
fn start_in_line_for_context_actor_of() {
  let mut system = system();
  let (test_actor, received) = probe(&mut system, Vec::new());
  let starter = system.actor_of(Props::new(|| StartsRouter));
  starter.tell("start", test_actor);
  system.run_until_idle();
  assert_eq!(take(&received), [Received::Text("hello".to_string())]);
}

// Original: `class Actor1 extends Actor { def receive = { case msg => testActor.forward(msg) } }`
struct Actor1 {
  test_actor: ActorRef,
}

impl Actor for Actor1 {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.test_actor.forward(message, context);
    Ok(())
  }
}

// --- "no router" ---
// The original's `NoRouter.props(routeeProps)` is `routeeProps` itself: a
// `Props` without a router configuration.
#[test]
fn send_message_to_connection() {
  let mut system = system();
  let (test_actor, received) = probe(&mut system, Vec::new());
  let routed_actor = system.actor_of(Props::new({
    let test_actor = test_actor.clone();
    move || Actor1 { test_actor: test_actor.clone() }
  }));
  routed_actor.tell("hello", test_actor.clone());
  routed_actor.tell("end", test_actor);
  system.run_until_idle();
  assert_eq!(take(&received), [Received::Text("hello".to_string()), Received::Text("end".to_string())]);
}

/// The original's anonymous `Resizer`: resizes once, before the first
/// message, by `size` routees, and counts down `latch`.
struct InitialResize {
  size: i32,
  latch: Arc<AtomicUsize>,
}

impl Resizer for InitialResize {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(message_counter == 0)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    self.latch.fetch_add(1, Ordering::SeqCst);
    Ok(self.size)
  }
}

fn resized_pool(size: i32, latch: &Arc<AtomicUsize>) -> RouterConfig {
  RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(InitialResize { size, latch: Arc::clone(latch) })
}

#[test]
fn not_terminate_when_resizer_is_used() {
  let mut system = system();
  let latch = Arc::new(AtomicUsize::new(0));
  let router = system.actor_of(test_actor().with_router(resized_pool(2, &latch)));
  let (probe, received) = probe(&mut system, vec![router.clone()]);
  assert_eq!(latch.load(Ordering::SeqCst), 1);
  let reply = router.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    reply.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the router answers");
  let routees = reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().to_vec();
  assert_eq!(routees.len(), 2);
  for routee in &routees {
    routee.send(Message::new(PoisonPill), probe.clone());
  }
  system.run_until_idle();
  // expect no Terminated
  assert_eq!(take(&received), Vec::new());
  assert_eq!(routee_count(&mut system, &router), 0);
}

#[test]
fn use_specified_resizer_when_resizer_not_configured() {
  let mut system = system();
  let latch = Arc::new(AtomicUsize::new(0));
  let router = system.actor_of_named(test_actor().with_router(resized_pool(3, &latch)), "router3").unwrap();
  system.run_until_idle();
  assert_eq!(latch.load(Ordering::SeqCst), 1);
  assert_eq!(routee_count(&mut system, &router), 3);
  system.stop(&router);
  system.run_until_idle();
}

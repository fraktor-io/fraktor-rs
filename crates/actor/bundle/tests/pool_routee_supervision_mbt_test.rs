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

//! Replays the named runs of `../kernel/specs/interface/pool_routee_supervision_contract.qnt` on round
//! robin pools with a restarting supervisor or the system's user guardian.

use core::{any::Any, time::Duration};
use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::NumberOfInstances;
use fraktor_actor_kernel::kernel::actor::deploy::RouterSelection;
use fraktor_actor_kernel::kernel::actor::error::ActorKilledException;
use fraktor_actor_kernel::kernel::actor::logging::EventSink;
use fraktor_actor_kernel::kernel::actor::logging::LogEvent;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::RestartLimit;
use fraktor_actor_kernel::kernel::actor::supervision::RestartWindow;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::AdjustPoolSize;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_testkit::{
  test_kit::{ReceiveWhile, TestProbe},
  test_kit_extension::TestTimeFactor,
};
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Pool {
  routees: usize,
  escalated: usize,
  restarted: usize,
  router_stopped: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  pool: Pool,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  pool_escalates_test: Vec<Step>,
  custom_restart_test: Vec<Step>,
  custom_stop_removes_and_stops_router_test: Vec<Step>,
  restart_in_pool_test: Vec<Step>,
  grown_restarts_alone_test: Vec<Step>,
  custom_restart_escalates_test: Vec<Step>,
  custom_stop_keeps_routee_test: Vec<Step>,
  custom_stop_keeps_router_alive_test: Vec<Step>,
  supplied_direct_escalates_test: Vec<SuppliedStep>,
  supplied_from_config_escalates_test: Vec<SuppliedStep>,
  supplied_direct_default_test: Vec<SuppliedStep>,
  supplied_from_config_default_test: Vec<SuppliedStep>,
  supplied_direct_swallowed_test: Vec<SuppliedStep>,
  supplied_from_config_swallowed_test: Vec<SuppliedStep>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Pool,
  actual: Pool,
}

struct Supervisor {
  strategy: SupervisorStrategy,
  router: Option<ActorRef>,
  router_stopped: Arc<AtomicBool>,
}

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(props) = message.downcast_ref::<Props>() {
      let router = context.actor_of(props.clone(), "router").expect("the router starts");
      context.watch(&router);
      self.router = Some(router.clone());
      context.tell(&context.sender(), router);
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.router.as_ref() == Some(terminated.target()) {
        self.router_stopped.store(true, Ordering::SeqCst);
      }
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct Routed {
  restarted: Arc<AtomicUsize>,
}

impl Actor for Routed {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      panic!("{text}");
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarted.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn ask(system: &mut ActorSystem, target: &ActorRef, message: impl Any + Send + Sync) -> Message {
  let reply = target.ask(message);
  system.run_until_idle();
  reply.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the actor answers")
}

fn routees(system: &mut ActorSystem, router: &ActorRef) -> Vec<ActorRef> {
  let reply = ask(system, router, GetRoutees);
  let routees = reply.downcast_ref::<Routees>().expect("the reply is Routees").routees();
  routees
    .iter()
    .map(|routee| match routee {
      | Routee::ActorRef(actor_ref) => actor_ref.clone(),
      | other => panic!("a pool routes to its children: {other:?}"),
    })
    .collect()
}

fn pool_strategy_for(init_action: &str) -> Option<SupervisorStrategy> {
  match init_action {
    | "initCustomRestart" | "initCustomRestartEscalates" => Some(
      SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
        .with_decider(|_, _| Directive::Restart),
    ),
    | "initCustomStop" | "initCustomStopKeepsRoutee" | "initCustomStopKeepsRouterAlive" => Some(
      SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
        .with_decider(|_, _| Directive::Stop),
    ),
    | _ => None,
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut system = ActorSystem::new("PoolRouteeSupervision", Arc::new(ChannelBoundary::new()));
  let escalated = Arc::new(AtomicUsize::new(0));
  let restarted = Arc::new(AtomicUsize::new(0));
  let router_stopped = Arc::new(AtomicBool::new(false));
  let restarter = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider({
      let escalated = Arc::clone(&escalated);
      move |_, _| {
        escalated.fetch_add(1, Ordering::SeqCst);
        Directive::Restart
      }
    });
  let supervisor = system.actor_of(Props::new({
    let router_stopped = Arc::clone(&router_stopped);
    move || Supervisor { strategy: restarter.clone(), router: None, router_stopped: Arc::clone(&router_stopped) }
  }));
  system.run_until_idle();
  let mut router_config = RouterConfig::new(PoolKind::RoundRobin, 3);
  if let Some(strategy) = steps.first().and_then(|step| pool_strategy_for(&step.action)) {
    router_config = router_config.with_supervisor_strategy(strategy);
  }
  let routee_props = Props::new({
    let restarted = Arc::clone(&restarted);
    move || Routed { restarted: Arc::clone(&restarted) }
  })
  .with_router(router_config);
  let reply = ask(&mut system, &supervisor, routee_props);
  let router = reply.downcast_ref::<ActorRef>().expect("the supervisor answers with the router").clone();

  for step in steps {
    match step.action.as_str() {
      | "init"
      | "initDefaultEscalate"
      | "initCustomRestart"
      | "initCustomStop"
      | "initRestartInPool"
      | "initGrownRestartsAlone"
      | "initCustomRestartEscalates"
      | "initCustomStopKeepsRoutee"
      | "initCustomStopKeepsRouterAlive"
      | "idle" => {},
      | "grow" => router.tell(AdjustPoolSize::new(1), router.clone()),
      | "failFirst" => routees(&mut system, &router)[0].tell("die", router.clone()),
      | "failLast" => routees(&mut system, &router).last().expect("the pool has routees").tell("die", router.clone()),
      | action => panic!("unrecognized pool action {action}"),
    }
    system.run_until_idle();
    let stopped = router_stopped.load(Ordering::SeqCst);
    let actual = Pool {
      routees: if stopped { 0 } else { routees(&mut system, &router).len() },
      escalated: escalated.load(Ordering::SeqCst),
      restarted: restarted.swap(0, Ordering::SeqCst),
      router_stopped: stopped,
    };
    let model = Pool {
      routees: step.pool.routees,
      escalated: step.pool.escalated,
      restarted: step.pool.restarted,
      router_stopped: step.pool.router_stopped,
    };
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

#[test]
fn pool_routee_failures_escalate_to_the_router_parent() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_traces.json")).unwrap();
  assert!(!traces.pool_escalates_test.is_empty());
  replay(&traces.pool_escalates_test).unwrap();
}

#[test]
fn pool_custom_restart_restarts_failed_routee_alone() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_traces.json")).unwrap();
  assert!(!traces.custom_restart_test.is_empty());
  replay(&traces.custom_restart_test).unwrap();
}

#[test]
fn pool_custom_stop_removes_routees_and_stops_router_when_empty() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_traces.json")).unwrap();
  assert!(!traces.custom_stop_removes_and_stops_router_test.is_empty());
  replay(&traces.custom_stop_removes_and_stops_router_test).unwrap();
}

#[test]
fn pool_routee_supervision_rejects_a_routee_restarted_in_the_pool() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_restart_in_pool_traces.json")).unwrap();
  let difference = replay(&traces.restart_in_pool_test).unwrap_err();
  assert_eq!(difference.action, "failFirst");
  assert_eq!((difference.model.escalated, difference.model.restarted), (0, 1));
  assert_eq!((difference.actual.escalated, difference.actual.restarted), (1, 3));
}

#[test]
fn pool_routee_supervision_rejects_a_grown_routee_restarted_alone() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_grown_restarts_alone_traces.json")).unwrap();
  let difference = replay(&traces.grown_restarts_alone_test).unwrap_err();
  assert_eq!(difference.action, "failLast");
  assert_eq!((difference.model.escalated, difference.model.restarted), (1, 1));
  assert_eq!((difference.actual.escalated, difference.actual.restarted), (2, 4));
}

#[test]
fn pool_routee_supervision_rejects_custom_restart_that_escalates() {
  let traces: Traces =
    itf::from_str(include_str!("pool_routee_supervision_custom_restart_escalates_traces.json")).unwrap();
  let difference = replay(&traces.custom_restart_escalates_test).unwrap_err();
  assert_eq!(difference.action, "failFirst");
  assert_eq!((difference.model.escalated, difference.model.restarted), (1, 3));
  assert_eq!((difference.actual.escalated, difference.actual.restarted), (0, 1));
}

#[test]
fn pool_routee_supervision_rejects_custom_stop_that_keeps_routee() {
  let traces: Traces =
    itf::from_str(include_str!("pool_routee_supervision_custom_stop_keeps_routee_traces.json")).unwrap();
  let difference = replay(&traces.custom_stop_keeps_routee_test).unwrap_err();
  assert_eq!(difference.action, "failFirst");
  assert_eq!(difference.model.routees, 3);
  assert_eq!(difference.actual.routees, 2);
}

#[test]
fn pool_routee_supervision_rejects_custom_stop_that_keeps_router_alive() {
  let traces: Traces =
    itf::from_str(include_str!("pool_routee_supervision_custom_stop_keeps_router_alive_traces.json")).unwrap();
  let difference = replay(&traces.custom_stop_keeps_router_alive_test).unwrap_err();
  assert_eq!(difference.action, "failLast");
  assert_eq!((difference.model.routees, difference.model.router_stopped), (0, false));
  assert_eq!((difference.actual.routees, difference.actual.router_stopped), (0, true));
}

#[derive(Default)]
struct KillErrors(Mutex<Vec<(String, Option<String>)>>);

impl EventSink for KillErrors {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error && event.cause_name() == Some("ActorKilledException") {
      self.0.lock().unwrap().push((event.log_source().to_string(), event.message().map(String::from)));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct SuppliedObservations {
  routees: usize,
  strategy_calls: usize,
  escalated: usize,
}

#[derive(Clone, Deserialize)]
struct SuppliedStep {
  action: String,
  pool: SuppliedObservations,
}

/// Where a supplied pool replay first parts from the model.
#[derive(Debug, PartialEq)]
enum SuppliedMismatch {
  /// GetRoutees right after the pool starts answers another number of routees.
  Routees { observed: usize, model: usize },
  /// The strategy calls and the parent's escalations, in that order.
  Reports { observed: (usize, usize), model: (usize, usize) },
}

fn spawn_supplied_pool(
  system: &mut ActorSystem,
  probe: &TestProbe,
  action: &str,
  directive: Option<Directive>,
) -> ActorRef {
  let strategy = directive.map(|directive| {
    let recipient = probe.ref_handle();
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |child, cause| {
        recipient.tell((child.clone(), cause.clone()), recipient.no_sender());
        directive
      },
    )
  });
  let recipe = Props::empty();
  match action {
    | "initSuppliedDirect" => {
      let mut pool = RouterConfig::new(PoolKind::RoundRobin, 1);
      if let Some(strategy) = strategy {
        pool = pool.with_supervisor_strategy(strategy);
      }
      system.actor_of(recipe.with_router(pool))
    },
    | "initSuppliedFromConfig" => {
      let mut pool = FromConfig::default();
      if let Some(strategy) = strategy {
        pool = pool.with_supervisor_strategy(strategy);
      }
      system.actor_of_named(recipe.with_from_config(pool), "router1").unwrap()
    },
    | action => panic!("unrecognized pool setup {action}"),
  }
}

fn replay_supplied(steps: &[SuppliedStep], directive: Option<Directive>) -> Result<(), (&str, SuppliedMismatch)> {
  let [init, kill] = steps else {
    panic!("the run starts a pool and sends Kill once");
  };
  assert_eq!(kill.action, "killFirst");
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool.into(),
    nr_of_instances: NumberOfInstances::Value(3).into(),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/router1".to_string(), section)]).unwrap();
  let setup = ActorSystemSetup::empty().with_setup(deployer);
  let mut system = ActorSystem::with_setup("RoutingSpec", Arc::new(ChannelBoundary::new()), setup);
  let errors = Arc::<KillErrors>::default();
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let mut probe = TestProbe::new(&mut system);
  let router = spawn_supplied_pool(&mut system, &probe, &init.action, directive);
  probe.send(&router, GetRoutees);
  let reply = probe.expect_msg_type::<Routees>();
  let Some(Routee::ActorRef(first)) = reply.routees().first() else {
    panic!("GetRoutees must return at least one actor routee");
  };
  // RoutingSpec.scala:157-159 asks GetRoutees before Kill and never after it, so
  // the number of routees is compared once, on the pool that has just started.
  if reply.routees().len() != init.pool.routees {
    return Err((
      &init.action,
      SuppliedMismatch::Routees { observed: reply.routees().len(), model: init.pool.routees },
    ));
  }

  for step in steps {
    if step.action == "killFirst" {
      probe.send(first, Kill);
    }
    system.run_until_idle();
    let reports = probe.receive_while(ReceiveWhile::new().max(Duration::ZERO), |message| {
      let (child, cause) = message.downcast_ref::<(ActorRef, FailureCause)>().expect("the decider reports the cause");
      assert_eq!(child, first, "the strategy must receive the failure of the routee sent Kill");
      assert!(cause.is::<ActorKilledException>(), "{cause:?}");
      assert_eq!(cause.message(), Some("Kill"));
      Some(())
    });
    let errors = errors.0.lock().unwrap();
    for (source, message) in errors.iter() {
      assert_eq!(source, &router.path().to_string(), "the guardian must log the router's failure");
      assert_eq!(message.as_deref(), Some("Kill"));
    }
    let observed = (reports.len(), errors.len());
    let model = (step.pool.strategy_calls, step.pool.escalated);
    if observed != model {
      return Err((&step.action, SuppliedMismatch::Reports { observed, model }));
    }
  }
  Ok(())
}

const SUPPLIED_TRACES: &str = include_str!("pool_routee_supervision_traces.json");

#[test]
fn supplied_direct_pool_strategy_receives_kill_and_escalates() {
  let traces: Traces = itf::from_str(SUPPLIED_TRACES).unwrap();
  replay_supplied(&traces.supplied_direct_escalates_test, Some(Directive::Escalate)).unwrap();
}

#[test]
fn supplied_from_config_pool_strategy_receives_kill_and_escalates() {
  let traces: Traces = itf::from_str(SUPPLIED_TRACES).unwrap();
  replay_supplied(&traces.supplied_from_config_escalates_test, Some(Directive::Escalate)).unwrap();
}

fn check_supplied_control(mutants: [&[SuppliedStep]; 2], directive: Option<Directive>, counts: (usize, usize)) {
  let traces: Traces = itf::from_str(SUPPLIED_TRACES).unwrap();
  let positives = [&traces.supplied_direct_escalates_test, &traces.supplied_from_config_escalates_test];
  for (expected, mutant) in positives.into_iter().zip(mutants) {
    let (action, mismatch) = replay_supplied(expected, directive).unwrap_err();
    let [_, negative] = mutant else {
      panic!("the negative trace must contain setup and Kill");
    };
    assert_eq!(action, "killFirst");
    assert_eq!(action, negative.action);
    assert_eq!(mismatch, SuppliedMismatch::Reports { observed: counts, model: (1, 1) });
    assert_eq!((negative.pool.strategy_calls, negative.pool.escalated), counts);
  }
}

fn supplied_positives() -> [Vec<SuppliedStep>; 2] {
  let traces: Traces = itf::from_str(SUPPLIED_TRACES).unwrap();
  [traces.supplied_direct_escalates_test, traces.supplied_from_config_escalates_test]
}

#[test]
fn supplied_pool_replay_rejects_another_number_of_started_routees() {
  for mut steps in supplied_positives() {
    let started = steps[0].pool.routees;
    steps[0].pool.routees = started + 1;
    let (action, mismatch) = replay_supplied(&steps, Some(Directive::Escalate)).unwrap_err();
    assert_eq!(action, steps[0].action);
    assert_eq!(mismatch, SuppliedMismatch::Routees { observed: started, model: started + 1 });
  }
}

#[test]
fn supplied_pool_replay_rejects_other_reports_after_kill() {
  let edits: [fn(&mut SuppliedObservations); 2] = [|pool| pool.strategy_calls = 2, |pool| pool.escalated = 2];
  for edit in edits {
    for mut steps in supplied_positives() {
      edit(&mut steps[1].pool);
      let model = (steps[1].pool.strategy_calls, steps[1].pool.escalated);
      let (action, mismatch) = replay_supplied(&steps, Some(Directive::Escalate)).unwrap_err();
      assert_eq!(action, "killFirst");
      assert_eq!(mismatch, SuppliedMismatch::Reports { observed: (1, 1), model });
    }
  }
}

#[test]
fn supplied_pool_replay_ignores_the_routees_after_kill() {
  for mut steps in supplied_positives() {
    steps[1].pool.routees = 0;
    replay_supplied(&steps, Some(Directive::Escalate)).unwrap();
  }
}

#[test]
fn supplied_pool_replay_rejects_default_strategy_substitution() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_supplied_default_traces.json")).unwrap();
  check_supplied_control(
    [&traces.supplied_direct_default_test, &traces.supplied_from_config_default_test],
    None,
    (0, 1),
  );
}

#[test]
fn supplied_pool_replay_rejects_a_strategy_that_does_not_escalate() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_supplied_swallowed_traces.json")).unwrap();
  check_supplied_control(
    [&traces.supplied_direct_swallowed_test, &traces.supplied_from_config_swallowed_test],
    Some(Directive::Resume),
    (1, 0),
  );
}

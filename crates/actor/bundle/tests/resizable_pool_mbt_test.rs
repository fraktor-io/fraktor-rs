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

//! Replays the named runs of `../kernel/specs/interface/resizable_pool_contract.qnt` on a round robin pool
//! of no routees whose resizer is the spec's (#1357). A run that starts with
//! `initFromSection` replays on a pool that `FromConfig` takes from a round
//! robin deployment section with a `DefaultResizer` of the spec's bounds
//! (#1771). A run that starts with `initRefusedAtStart` replays on a pool
//! whose routees a deployment section refuses, one that starts with
//! `initThrowingResizer` on a pool whose resizer throws, one that starts with
//! `initSendingAtStart` on a child pool created synchronously whose initial
//! resize sends one normal message to its own pool, and a run with
//! `sendWhileHeadFull` on a pool whose head mailbox holds one message.

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{mpsc, Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::ResizerSection;
use fraktor_actor_kernel::kernel::actor::deploy::RouterSelection;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxDefinition;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::dispatch::DispatcherConfig;
use fraktor_actor_kernel::kernel::dispatch::DispatcherKind;
use fraktor_actor_kernel::kernel::dispatch::Dispatchers;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::AddRoutee;
use fraktor_actor_kernel::kernel::routing::management::AdjustPoolSize;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::RemoveRoutee;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::Resizer;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_port::supervision::RunOutcome;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::dispatch_settings::PushTimeout;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Pool {
  routees: usize,
  head_alive: bool,
  delivered: usize,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  pool: Pool,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  resize_every_other_message_test: Vec<Step>,
  coalesced_resizes_test: Vec<Step>,
  clamp_adjust_pool_size_test: Vec<Step>,
  not_terminate_when_empty_test: Vec<Step>,
  all_actions_reachable_test: Vec<Step>,
  section_pool_starts_at_lower_bound_test: Vec<Step>,
  refused_resize_leaves_the_flag_test: Vec<Step>,
  refused_initial_resize_test: Vec<Step>,
  resizer_throwing_at_start_test: Vec<Step>,
  held_message_at_start_reaches_routee_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Pool,
  actual: Pool,
}

/// The spec's resizer: every second message; up to the lower bound 2 when
/// below it, one more below the upper bound 4, nothing at it.
struct StepResizer;

impl Resizer for StepResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(message_counter.is_multiple_of(2))
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let routees = i32::try_from(current_routees.len()).unwrap();
    Ok(if routees < 2 {
      2 - routees
    } else if routees < 4 {
      1
    } else {
      0
    })
  }

  fn clamp(&self, proposed_size: i32) -> i32 {
    proposed_size.clamp(2, 4)
  }
}

/// A resizer that throws when it resizes, so the pool's initial resize throws.
struct ThrowingResizer(Failure);

/// How the resizer of a run fails. The model has one failure, and an error a
/// resizer returns is the same one as a value it throws.
#[derive(Clone, Copy, Debug)]
enum Failure {
  Returned,
  Thrown,
}

impl Resizer for ThrowingResizer {
  fn is_time_for_resize(&self, _message_counter: u64) -> Result<bool, ActorError> {
    Ok(true)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    match self.0 {
      | Failure::Returned => Err(ActorError::message("the resizer cannot resize")),
      | Failure::Thrown => panic!("the resizer cannot resize"),
    }
  }
}

/// A resizer that sends one normal message to its own pool in the initial
/// resize and otherwise behaves like [`StepResizer`].
///
/// Nobody finds the pool by its path before `RoutedActorCell.start` has returned
/// (`dungeon/Children.scala:321, 348`), so it takes the parent of the first routee.
struct SendingResizer {
  head: Arc<Mutex<Option<ActorRef>>>,
  sent: AtomicBool,
}

impl Resizer for SendingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    StepResizer.is_time_for_resize(message_counter)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    if !self.sent.swap(true, Ordering::AcqRel) {
      let pool = self.head.lock().unwrap().clone().expect("the first routee has run");
      pool.tell(1_u32, pool.clone());
    }
    StepResizer.resize(current_routees)
  }

  fn clamp(&self, proposed_size: i32) -> i32 {
    StepResizer.clamp(proposed_size)
  }
}

struct TestActor {
  delivered: Arc<AtomicUsize>,
}

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.delivered.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

struct SendingParent {
  delivered: Arc<AtomicUsize>,
  router: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for SendingParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let head = Arc::new(Mutex::new(None));
    let resizer = SendingResizer { head: Arc::clone(&head), sent: AtomicBool::new(false) };
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
    let delivered = Arc::clone(&self.delivered);
    let routee = Props::with_context(move |context| {
      *head.lock().unwrap() = Some(context.parent());
      TestActor { delivered: Arc::clone(&delivered) }
    });
    let router = context
      .actor_of(routee.with_dispatcher(CALLING_THREAD_DISPATCHER_ID).with_router(pool), "router")
      .expect("the pool is created");
    *self.router.lock().unwrap() = Some(router);
    Ok(())
  }
}

struct Watcher {
  target: ActorRef,
  terminated: Arc<Mutex<bool>>,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Terminated>().is_some() {
      *self.terminated.lock().unwrap() = true;
    };
    Ok(())
  }
}

fn routees(system: &mut ActorSystem, router: &ActorRef) -> Vec<ActorRef> {
  let reply = router.ask(GetRoutees);
  system.run_until_idle();
  let Ok(reply) = reply.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))) else {
    return Vec::new();
  };
  let routees = reply.downcast_ref::<Routees>().expect("the reply is Routees").routees();
  routees
    .iter()
    .map(|routee| match routee {
      | Routee::ActorRef(actor_ref) => actor_ref.clone(),
      | other => panic!("a pool routes to its children: {other:?}"),
    })
    .collect()
}

fn routee_props(delivered: &Arc<AtomicUsize>) -> Props {
  let delivered = Arc::clone(delivered);
  Props::new(move || TestActor { delivered: Arc::clone(&delivered) })
}

// The model's section pool: `FromConfig` resolved by a round robin section with
// a `DefaultResizer` of the model's bounds and no `nr-of-instances`
// (`ResizerSpec.scala:144-158`). Its first resize after the initial one is due
// at the model's second message.
fn section_pool(delivered: &Arc<AtomicUsize>) -> (ActorSystem, ActorRef) {
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool.into(),
    resizer: ResizerSection {
      lower_bound: 2.into(),
      upper_bound: 4.into(),
      messages_per_resize: 2.into(),
      ..ResizerSection::default()
    }
    .into(),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/router".to_string(), section)]).expect("the section is valid");
  let mut system = ActorSystem::with_setup(
    "ResizablePool",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let router =
    system.actor_of_named(routee_props(delivered).with_from_config(FromConfig::default()), "router").unwrap();
  (system, router)
}

// The model's pool whose initial resize is refused: a deployment section
// names a missing dispatcher for every routee of `/router`.
fn refusing_pool(delivered: &Arc<AtomicUsize>) -> (ActorSystem, ActorRef) {
  let section = DeploymentSection { dispatcher: "missing".to_string().into(), ..DeploymentSection::empty() };
  let deployer = Deployer::from_sections([("/router/*".to_string(), section)]).expect("the section is valid");
  let mut system = ActorSystem::with_setup(
    "ResizablePool",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(StepResizer);
  let router = system.actor_of_named(routee_props(delivered).with_router(pool), "router").unwrap();
  (system, router)
}

// The model's pool whose head mailbox one management message fills: the
// pool's mailbox is bounded to one message and refuses at once.
fn bounded_pool(delivered: &Arc<AtomicUsize>) -> (ActorSystem, ActorRef) {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox("bounded-head", MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO));
  let mut system = ActorSystem::with_setup(
    "ResizablePool",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  );
  let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(StepResizer);
  let router = system.actor_of(routee_props(delivered).with_mailbox("bounded-head").with_router(pool));
  (system, router)
}

// The model's child pool created synchronously from a parent's receive whose
// initial resize sends one normal message to its own pool.
fn sending_at_start_pool(delivered: &Arc<AtomicUsize>) -> (ActorSystem, ActorRef) {
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty().with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread));
  let mut system = ActorSystem::with_setup("ResizablePool", Arc::new(ChannelBoundary::new()), setup);
  let router = Arc::new(Mutex::new(None));
  let parent = system
    .actor_of_named(
      Props::new({
        let delivered = Arc::clone(delivered);
        let router = Arc::clone(&router);
        move || SendingParent { delivered: Arc::clone(&delivered), router: Arc::clone(&router) }
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();
  parent.tell(1_u32, system.dead_letters());
  system.run_until_idle();
  let router = router.lock().unwrap().clone().expect("the parent created the router");
  (system, router)
}

fn build_pool(steps: &[Step], delivered: &Arc<AtomicUsize>, failure: Failure) -> (ActorSystem, ActorRef) {
  match steps.first().map(|step| step.action.as_str()) {
    | Some("initFromSection") => section_pool(delivered),
    | Some("initRefusedAtStart") => refusing_pool(delivered),
    | Some("initThrowingResizer") => {
      let mut system = ActorSystem::new("ResizablePool", Arc::new(ChannelBoundary::new()));
      let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(ThrowingResizer(failure));
      let router = system.actor_of_named(routee_props(delivered).with_router(pool), "router").unwrap();
      (system, router)
    },
    | Some("initSendingAtStart") => sending_at_start_pool(delivered),
    | _ if steps.iter().any(|step| step.action == "sendWhileHeadFull") => bounded_pool(delivered),
    | _ => {
      let mut system = ActorSystem::new("ResizablePool", Arc::new(ChannelBoundary::new()));
      let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(StepResizer);
      let router = system.actor_of(routee_props(delivered).with_router(pool));
      (system, router)
    },
  }
}

// Quint counts routed messages at send time. Drain a fresh copy of the prefix to observe
// those deliveries without running a pending resize between sends in the original run.
fn prefix_deliveries(steps: &[Step], end: usize, failure: Failure) -> usize {
  let delivered = Arc::new(AtomicUsize::new(0));
  let (mut system, router) = build_pool(steps, &delivered, failure);
  system.run_until_idle();
  for step in &steps[..=end] {
    apply(&mut system, &router, &step.action);
  }
  system.run_until_idle();
  delivered.load(Ordering::Acquire)
}

fn apply(system: &mut ActorSystem, router: &ActorRef, action: &str) -> bool {
  let dead_letters = system.dead_letters();
  match action {
    | "send" => {
      router.tell(1_u32, dead_letters);
      return false;
    },
    | "sendWhileHeadFull" => {
      router.tell(GetRoutees, dead_letters.clone());
      router.tell(1_u32, dead_letters);
      return false;
    },
    | "sendManagement" => {
      router.tell(GetRoutees, dead_letters);
      return false;
    },
    | "init" | "initFromSection" | "initRefusedAtStart" | "initThrowingResizer" | "initSendingAtStart" | "drain" => {},
    | "adjustUp" => router.tell(AdjustPoolSize::new(3), dead_letters),
    | "adjustDown" => router.tell(AdjustPoolSize::new(-3), dead_letters),
    | "stopAll" => {
      for routee in routees(system, router) {
        system.stop(&routee);
      }
    },
    | other => panic!("unrecognized pool action {other}"),
  }
  system.run_until_idle();
  true
}

// A mailbox request would process the pending resize first. Read the real head directly
// and collect its synchronous reply without advancing the original queue.
fn routee_counter(system: &mut ActorSystem) -> impl Fn(&ActorRef) -> usize + use<> {
  let (tx, rx) = mpsc::channel();
  let reply = system.function_ref("routee-count", move |_, message| {
    let roster = message.downcast_ref::<Routees>().expect("router replied with Routees");
    tx.send(roster.routees().len()).expect("counter is listening");
  });
  let weak = system.downgrade();
  move |router| {
    let outcome = weak.receive_directly(router, Message::new(GetRoutees), reply.clone());
    assert!(!matches!(outcome, RunOutcome::Failed { .. }));
    rx.try_recv().expect("GetRoutees must reply synchronously")
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  replay_failing_with(steps, Failure::Returned)?;
  replay_failing_with(steps, Failure::Thrown)
}

fn replay_failing_with(steps: &[Step], failure: Failure) -> Result<(), Difference> {
  let delivered = Arc::new(AtomicUsize::new(0));
  let (mut system, router) = build_pool(steps, &delivered, failure);
  let terminated = Arc::new(Mutex::new(false));
  let _watcher = system.actor_of(Props::new({
    let target = router.clone();
    let terminated = Arc::clone(&terminated);
    move || Watcher { target: target.clone(), terminated: Arc::clone(&terminated) }
  }));
  // A refused initial resize can terminate the system during the first drain.
  let count = routee_counter(&mut system);
  system.run_until_idle();

  for (index, step) in steps.iter().enumerate() {
    let drained = apply(&mut system, &router, &step.action);
    let head_alive = !*terminated.lock().unwrap() && !system.is_actor_terminated(&router);
    let actual = Pool {
      routees: if head_alive { count(&router) } else { 0 },
      head_alive,
      delivered: if drained { delivered.load(Ordering::Acquire) } else { prefix_deliveries(steps, index, failure) },
    };
    let model = Pool { routees: step.pool.routees, head_alive: step.pool.head_alive, delivered: step.pool.delivered };
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

fn traces(fixture: &str) -> Traces {
  itf::from_str(fixture).unwrap()
}

#[test]
fn resizable_pool_replays_the_runs() {
  let traces = traces(include_str!("resizable_pool_traces.json"));
  for run in [
    &traces.resize_every_other_message_test,
    &traces.coalesced_resizes_test,
    &traces.clamp_adjust_pool_size_test,
    &traces.not_terminate_when_empty_test,
    &traces.all_actions_reachable_test,
    &traces.section_pool_starts_at_lower_bound_test,
    &traces.refused_resize_leaves_the_flag_test,
    &traces.refused_initial_resize_test,
    &traces.resizer_throwing_at_start_test,
    &traces.held_message_at_start_reaches_routee_test,
  ] {
    assert!(!run.is_empty());
    replay(run).unwrap();
  }
}

#[test]
fn resizable_pool_rejects_a_transient_send_mismatch_before_drain() {
  let traces = traces(include_str!("resizable_pool_traces.json"));
  for (mut steps, action) in [
    (traces.coalesced_resizes_test, "send"),
    (traces.refused_resize_leaves_the_flag_test, "sendWhileHeadFull"),
    (traces.all_actions_reachable_test, "sendManagement"),
  ] {
    let step = steps.iter_mut().find(|step| step.action == action).unwrap();
    let delivered = step.pool.delivered;
    step.pool.delivered += 1;
    let difference = replay(&steps).unwrap_err();
    assert_eq!(difference.action, action);
    assert_eq!((difference.model.delivered, difference.actual.delivered), (delivered + 1, delivered));
  }
}

#[test]
fn resizable_pool_rejects_a_management_message_that_takes_a_counter() {
  let traces = traces(include_str!("resizable_pool_management_counts_traces.json"));
  let difference = replay(&traces.resize_every_other_message_test).unwrap_err();
  assert_eq!(difference.action, "drain");
  assert_eq!((difference.model.routees, difference.actual.routees), (4, 3));
}

#[test]
fn resizable_pool_rejects_a_flag_left_set() {
  let traces = traces(include_str!("resizable_pool_flag_never_cleared_traces.json"));
  let difference = replay(&traces.coalesced_resizes_test).unwrap_err();
  assert_eq!(difference.action, "drain");
  assert_eq!((difference.model.routees, difference.actual.routees), (3, 4));
}

#[test]
fn resizable_pool_rejects_an_unclamped_adjust_pool_size() {
  let traces = traces(include_str!("resizable_pool_no_clamp_traces.json"));
  let difference = replay(&traces.clamp_adjust_pool_size_test).unwrap_err();
  assert_eq!(difference.action, "adjustUp");
  assert_eq!((difference.model.routees, difference.actual.routees), (5, 4));
}

#[test]
fn resizable_pool_rejects_a_head_that_stops_when_empty() {
  let traces = traces(include_str!("resizable_pool_stops_when_empty_traces.json"));
  let difference = replay(&traces.not_terminate_when_empty_test).unwrap_err();
  assert_eq!(difference.action, "stopAll");
  assert_eq!((difference.model.head_alive, difference.actual.head_alive), (false, true));
}

#[test]
fn resizable_pool_rejects_a_pool_without_the_initial_resize() {
  let traces = traces(include_str!("resizable_pool_no_initial_resize_traces.json"));
  let difference = replay(&traces.resize_every_other_message_test).unwrap_err();
  assert_eq!(difference.action, "init");
  assert_eq!((difference.model.routees, difference.actual.routees), (0, 2));
}

#[test]
fn resizable_pool_rejects_a_section_pool_that_drops_the_resizer() {
  let traces = traces(include_str!("resizable_pool_section_resizer_dropped_traces.json"));
  let difference = replay(&traces.section_pool_starts_at_lower_bound_test).unwrap_err();
  assert_eq!(difference.action, "initFromSection");
  assert_eq!((difference.model.routees, difference.actual.routees), (1, 2));
}

#[test]
fn resizable_pool_rejects_a_refused_resize_that_clears_the_flag() {
  let traces = traces(include_str!("resizable_pool_clears_refused_flag_traces.json"));
  let difference = replay(&traces.refused_resize_leaves_the_flag_test).unwrap_err();
  assert_eq!(difference.action, "drain");
  assert_eq!((difference.model.routees, difference.actual.routees), (3, 2));
}

#[test]
fn resizable_pool_rejects_a_pool_kept_after_its_initial_resize_is_refused() {
  let traces = traces(include_str!("resizable_pool_keeps_refused_pool_traces.json"));
  let difference = replay(&traces.refused_initial_resize_test).unwrap_err();
  assert_eq!(difference.action, "initRefusedAtStart");
  assert_eq!((difference.model.head_alive, difference.actual.head_alive), (true, false));
  let difference = replay(&traces.resizer_throwing_at_start_test).unwrap_err();
  assert_eq!(difference.action, "initThrowingResizer");
  assert_eq!((difference.model.head_alive, difference.actual.head_alive), (true, false));
}

#[test]
fn resizable_pool_rejects_a_pool_that_routes_while_starting() {
  let traces = traces(include_str!("resizable_pool_routes_while_starting_traces.json"));
  let difference = replay(&traces.held_message_at_start_reaches_routee_test).unwrap_err();
  assert_eq!(difference.action, "initSendingAtStart");
  assert_eq!((difference.model.delivered, difference.actual.delivered), (0, 1));
}

#[test]
fn resizable_pool_observes_a_routee_added_and_removed_between_drains() {
  for action in ["send", "sendWhileHeadFull", "sendManagement"] {
    let delivered = Arc::new(AtomicUsize::new(0));
    let (mut system, router) = bounded_pool(&delivered);
    let extra = system.actor_of(routee_props(&delivered));
    system.run_until_idle();
    let count = routee_counter(&mut system);
    assert_eq!(count(&router), 2);
    assert!(!apply(&mut system, &router, action));
    let routee = Routee::ActorRef(extra);
    let weak = system.downgrade();
    let added = weak.receive_directly(&router, Message::new(AddRoutee::new(routee.clone())), system.dead_letters());
    assert!(!matches!(added, RunOutcome::Failed { .. }));
    assert_eq!(count(&router), 3, "{action}");
    let removed = weak.receive_directly(&router, Message::new(RemoveRoutee::new(routee)), system.dead_letters());
    assert!(!matches!(removed, RunOutcome::Failed { .. }));
    assert_eq!(count(&router), 2, "{action}");
    assert_eq!(delivered.load(Ordering::Acquire), 0);
    system.run_until_idle();
    assert_eq!(delivered.load(Ordering::Acquire), usize::from(action != "sendManagement"));
  }
}

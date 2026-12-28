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

//! Tests of the supervisor strategy the user guardian applies to top-level actors.

// The strategy the user guardian applies to the top-level actors (#335).
//
// These cases are not ported from a Pekko test file and are not counted in
// the ledger. They check the behaviour that design
// docs/design/issue-234-multithread-executor.md section 11.13.21 traces in
// Pekko v2.0.0 and hands to the test writer as T7, T7b, T8 (its second half),
// T10 and T12. The setup `GuardianSupervisorStrategy` is the port's
// `pekko.actor.guardian-supervisor-strategy`: Pekko creates `/user` with the
// strategy its configurator creates (`ActorRefProvider.scala:517-520`, `:534`,
// `:580`), and `/user` decides the failure of every top-level actor with it
// (`dungeon/FaultHandling.scala:305-325`). A strategy whose decider returns
// `Directive::Escalate` fails `/user` with the child's cause and ends the
// system (`dungeon/FaultHandling.scala:314`, `ActorRefProvider.scala:525-529`).
//
// The #488 cases also check when /user decides and which failures it drops.
//
// Every system is built on a boundary that supplies the standard failure
// catcher, so a panic is a failure the executor decides.

mod support {
  mod idle_scheduler;

  pub(super) use idle_scheduler::IdleScheduler;
}

use core::any::Any;
use core::time::Duration;

use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::{Mutex, OnceLock};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::settings::{
  CoordinatedShutdownConfig, CoordinatedShutdownSettings,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, GuardianSupervisorStrategy, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::{Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use support::IdleScheduler;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
const SYSTEM_NAME: &str = "Stop";
const GUARDIAN_FAILED: &str = "guardian failed, shutting down system";

type Log = Arc<Mutex<Vec<String>>>;

/// The cause's name and the message of each `Error` event the executor
/// publishes to the event sink.
#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<(String, String)>>,
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.errors.lock().unwrap().push((
        event.cause_name().unwrap_or("").to_string(),
        event.message().expect("the event carries a message").to_string(),
      ));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// An actor that records its restarts and stop.
struct Member {
  name: &'static str,
  log: Log,
}

impl Member {
  fn record(&self, event: &str) {
    self.log.lock().unwrap().push(format!("{}:{event}", self.name));
  }
}

impl Actor for Member {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"die") => panic!("hello"),
      | Some(&"stop_and_die") => {
        context.stop(&context.self_ref());
        panic!("hello");
      },
      | Some(&"ping") => self.record("ping"),
      | _ => {},
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.record("pre_restart");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.record("post_restart");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.record("post_stop");
    Ok(())
  }
}

fn member(name: &'static str, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || Member { name, log: Arc::clone(&log) })
}

fn new_log() -> Log {
  Arc::new(Mutex::new(Vec::new()))
}

fn entries(log: &Log) -> Vec<String> {
  log.lock().unwrap().clone()
}

fn counted(log: &Log, entry: &str) -> usize {
  log.lock().unwrap().iter().filter(|seen| seen.as_str() == entry).count()
}

/// The system of a case, with the `/user` strategy that `create` creates and
/// the failure catcher that `boundary` supplies.
fn system_with<F>(boundary: Arc<dyn ShardBoundary>, create: F) -> ActorSystem
where
  F: Fn() -> SupervisorStrategy + Send + Sync + 'static,
{
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(create));
  ActorSystem::with_setup(SYSTEM_NAME, boundary, setup)
}

/// A system that starts with a scheduler of its own, and whose executor has no
/// clock for a restart window.
fn system_without_clock<F>(boundary: Arc<dyn ShardBoundary>, create: F) -> ActorSystem
where
  F: Fn() -> SupervisorStrategy + Send + Sync + 'static,
{
  ActorSystem::with_setup(
    SYSTEM_NAME,
    boundary,
    IdleScheduler::setup().with_setup(GuardianSupervisorStrategy::new(create)),
  )
}

fn system_with_clock<F>(boundary: Arc<dyn ShardBoundary>, create: F, clock: Arc<dyn Clock>) -> ActorSystem
where
  F: Fn() -> SupervisorStrategy + Send + Sync + 'static,
{
  let setup =
    ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(create)).with_setup(ClockSetup::new(clock));
  ActorSystem::with_setup(SYSTEM_NAME, boundary, setup)
}

fn system(create: impl Fn() -> SupervisorStrategy + Send + Sync + 'static) -> ActorSystem {
  system_with(Arc::new(ChannelBoundary::new()), create)
}

fn user_guardian(system: &ActorSystem) -> ActorRef {
  let path =
    ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("the root path parses").with_child("user");
  system.resolve_actor_ref(&path)
}

/// A `/user` strategy that escalates every failure.
fn escalating_strategy() -> SupervisorStrategy {
  SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Escalate)
}

/// The windowed `/user` strategy of T7b.
fn windowed_strategy() -> SupervisorStrategy {
  SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(Duration::from_secs(1)))
}

/// A boundary that carries envelopes and supplies the failure catcher as the
/// standard channel boundary does, and has no monotonic time.
struct ClocklessBoundary {
  transport: ChannelBoundary,
}

impl ShardBoundary for ClocklessBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    None
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.transport.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    self.transport.close();
  }
}

struct FixedClock;

impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

fn panic_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<&'static str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_default()
}

// T7: a top-level actor is decided by the `/user` strategy, here a
// one-for-one strategy that restarts once.
#[test]
fn a_top_level_actor_is_restarted_and_then_stopped_by_the_user_guardian_strategy() {
  let log = new_log();
  let mut system = system(|| SupervisorStrategy::one_for_one(1));
  let a = system.actor_of_named(member("a", &log), "a").expect("a is started");
  system.run_until_idle();

  a.tell("die", system.dead_letters());
  system.run_until_idle();
  assert_eq!(entries(&log), ["a:pre_restart", "a:post_restart"], "the first failure did not restart a");

  a.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a), "the second failure did not stop a: {:?}", entries(&log));
  assert_eq!(entries(&log), ["a:pre_restart", "a:post_restart", "a:post_stop"]);
  assert!(!system.is_terminated(), "the system ended after a top-level actor was stopped");
}

// T7b (1): a windowed `/user` strategy needs a clock when a top-level actor
// is started, not when the system is built (design 11.13.21, decision 4).
#[test]
fn a_windowed_user_guardian_strategy_without_a_clock_refuses_the_top_level_actor() {
  let log = new_log();
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  // Building the system must not panic.
  let mut system = system_without_clock(boundary, windowed_strategy);

  let started = catch_unwind(AssertUnwindSafe(|| system.try_actor_of(member("a", &log), Some("a"))));
  match started {
    | Ok(_) => panic!("a top-level actor was started under a windowed /user strategy without a clock"),
    | Err(payload) => assert!(
      panic_text(payload.as_ref()).contains("a finite restart window needs a monotonic clock"),
      "the panic is not the missing clock: {:?}",
      panic_text(payload.as_ref())
    ),
  }
}

// T7b (2): the same system takes the top-level actor when a clock is fixed
// in its setup at creation (#2504).
#[test]
fn a_windowed_user_guardian_strategy_with_a_clock_setup_takes_the_top_level_actor() {
  let log = new_log();
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  let mut system = system_with_clock(boundary, windowed_strategy, Arc::new(FixedClock));

  let a = system.try_actor_of(member("a", &log), Some("a")).expect("a is started");
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&a));
}

#[test]
fn weak_child_creation_under_a_windowed_user_guardian_requires_a_clock() {
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  let system = system_without_clock(boundary, windowed_strategy);
  let guardian = user_guardian(&system);
  let weak = system.downgrade();
  let spawn = || weak.try_spawn_child(&guardian, Props::empty(), Some("child"), SupervisorStrategy::default_strategy());

  let failure = catch_unwind(AssertUnwindSafe(spawn)).expect_err("weak child creation accepted a missing clock");
  assert_eq!(panic_text(failure.as_ref()), "a finite restart window needs a monotonic clock");

  let boundary_with_clock = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  let mut with_clock = system_with_clock(boundary_with_clock, windowed_strategy, Arc::new(FixedClock));
  let guardian_with_clock = user_guardian(&with_clock);
  let child = with_clock
    .downgrade()
    .try_spawn_child(&guardian_with_clock, Props::empty(), Some("child"), SupervisorStrategy::default_strategy())
    .expect("weak child creation succeeds with a clock");
  with_clock.run_until_idle();
  assert!(!with_clock.is_actor_terminated(&child));
}

#[test]
fn test_actor_creation_under_a_windowed_user_guardian_requires_a_clock() {
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  let system = system_without_clock(boundary, windowed_strategy);
  let weak = system.downgrade();
  let handle = ActorHandle::new();
  let spawn = || weak.try_spawn_test_actor(None, Props::empty(), Some("child"), handle.clone());

  let failure = catch_unwind(AssertUnwindSafe(spawn)).expect_err("test actor creation accepted a missing clock");
  assert_eq!(panic_text(failure.as_ref()), "a finite restart window needs a monotonic clock");

  let boundary_with_clock = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  let mut with_clock = system_with_clock(boundary_with_clock, windowed_strategy, Arc::new(FixedClock));
  let handle_with_clock = ActorHandle::new();
  with_clock
    .downgrade()
    .try_spawn_test_actor(None, Props::empty(), Some("child"), handle_with_clock.clone())
    .expect("test actor creation succeeds with a clock");
  with_clock.run_until_idle();
  assert!(handle_with_clock.has_started());
}

// T8 (second half): a child started under `/user` with a stopping strategy
// is decided by the `/user` strategy's decider (rule 3 (b) of design
// 11.13.4); when that decider escalates, `/user` fails and the system ends.
// The first half, where the `/user` strategy is the default, is in
// `guardian_failure_test.rs`.
#[test]
fn a_child_of_the_user_guardian_under_an_escalating_user_strategy_ends_the_system() {
  let log = new_log();
  let mut system = system(escalating_strategy);
  let guardian = user_guardian(&system);
  let x =
    system.downgrade().spawn_child(&guardian, member("x", &log), Some("x"), SupervisorStrategy::stopping_strategy());
  system.run_until_idle();

  x.tell("die", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated(), "the system did not end after /user escalated: {:?}", entries(&log));
  assert_eq!(entries(&log), ["x:post_stop"]);
}

// T10: an all-for-one `/user` strategy takes every top-level actor as a
// sibling, the unnamed child of `/user` among them, and counts each
// sibling's restarts on its own record (design 11.13.21, decisions 3 and 6).
// The order of the restarts is not checked: Pekko runs them on each
// sibling's own dispatcher.
#[test]
fn an_all_for_one_user_guardian_strategy_restarts_and_then_stops_every_top_level_actor() {
  let log = new_log();
  let mut system = system(|| SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded));
  let a = system.try_actor_of(member("a", &log), Some("a")).expect("a is started");
  let c = system.try_actor_of(member("c", &log), Some("c")).expect("c is started");
  let guardian = user_guardian(&system);
  let e = system.downgrade().spawn_child(&guardian, member("e", &log), None, SupervisorStrategy::default_strategy());
  system.run_until_idle();

  a.tell("die", system.dead_letters());
  system.run_until_idle();
  for name in ["a", "c", "e"] {
    assert_eq!(counted(&log, &format!("{name}:pre_restart")), 1, "{name} was not restarted once: {:?}", entries(&log));
    assert_eq!(counted(&log, &format!("{name}:post_restart")), 1, "{name} was not restarted once: {:?}", entries(&log));
  }

  e.tell("die", system.dead_letters());
  system.run_until_idle();
  for (name, actor) in [("a", &a), ("c", &c), ("e", &e)] {
    assert_eq!(counted(&log, &format!("{name}:post_stop")), 1, "{name} was not stopped once: {:?}", entries(&log));
    assert!(system.is_actor_terminated(actor), "{name} is still running");
  }
  assert!(!system.is_terminated(), "the system ended after the top-level actors were stopped");
}

// T10 keeps its reach to the `/user` strategy: a child started under `/user`
// with an all-for-one strategy of its own, under the default one-for-one
// `/user` strategy, takes as siblings only the children in the table of
// `/user`, as on main, and not every top-level actor. Pekko has no strategy
// given at the start (design 11.13.4, rule 3), and its default one-for-one
// `/user` restarts no unrelated top-level actor. Probe p8 of the review of
// the #335 implementation (review-335-impl.md, finding 5).
#[test]
fn a_started_all_for_one_strategy_under_the_default_user_guardian_strategy_restarts_no_unrelated_top_level_actor() {
  let log = new_log();
  let mut system = system(SupervisorStrategy::default_strategy);
  let a = system.try_actor_of(member("a", &log), Some("a")).expect("a is started");
  let guardian = user_guardian(&system);
  let x = system.downgrade().spawn_child(
    &guardian,
    member("x", &log),
    Some("x"),
    SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded),
  );
  system.run_until_idle();

  x.tell("die", system.dead_letters());
  system.run_until_idle();

  assert_eq!(entries(&log), ["x:pre_restart", "x:post_restart"], "an unrelated top-level actor was restarted");
  assert!(!system.is_actor_terminated(&a), "a was stopped");
  assert!(!system.is_actor_terminated(&x), "x was stopped");
  assert!(!system.is_terminated(), "the system ended after x was restarted");
}

/// An actor whose start fails.
struct FailingStart;

impl Actor for FailingStart {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    panic!("start failure");
  }
}

/// On "go", starts the top-level actor `x` whose start fails, keeps its
/// handle, and then fails.
struct Starter {
  started: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Starter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"go") {
      let x = context
        .try_spawn_test_actor(None, Props::new(|| FailingStart), Some("x"), ActorHandle::new())
        .expect("x is started");
      *self.started.lock().unwrap() = Some(x);
      panic!("hello");
    };
    Ok(())
  }
}

// T12: a top-level actor whose start fails after `/user` has gone down is
// not decided (design 11.13.21, decision 2): its failure is neither logged
// nor makes `/user` fail a second time, and it is stopped with the others.
#[test]
fn a_start_failure_under_the_user_guardian_going_down_is_not_decided() {
  let mut system = system(escalating_strategy);
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  let started = Arc::new(Mutex::new(None));
  let kept = Arc::clone(&started);
  let t = system.actor_of_named(Props::new(move || Starter { started: Arc::clone(&kept) }), "t").expect("t is started");
  system.run_until_idle();

  t.tell("go", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated(), "the system did not end after /user escalated");
  let errors = sink.errors.lock().unwrap().clone();
  let start_failures = errors.iter().filter(|(cause, _)| cause == "ActorInitializationException").count();
  let guardian_failures = errors.iter().filter(|(_, message)| message == GUARDIAN_FAILED).count();
  assert_eq!(start_failures, 0, "the start failure of x was decided: {errors:?}");
  assert_eq!(guardian_failures, 1, "/user did not fail exactly once: {errors:?}");
  let x = started.lock().unwrap().clone().expect("t started x");
  assert!(system.is_actor_terminated(&x), "x was left running");
}

#[test]
fn an_all_for_one_user_guardian_strategy_without_a_limit_or_window_restarts_top_level_actors_without_limit() {
  let log = new_log();
  let mut system =
    system(|| SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded));
  let a = system.try_actor_of(member("a", &log), Some("a")).expect("a is started");
  let c = system.try_actor_of(member("c", &log), Some("c")).expect("c is started");
  system.run_until_idle();

  for round in 1..=5 {
    a.tell("die", system.dead_letters());
    system.run_until_idle();
    for (name, actor) in [("a", &a), ("c", &c)] {
      assert_eq!(counted(&log, &format!("{name}:post_restart")), round, "{name} did not restart in round {round}");
      assert!(!system.is_actor_terminated(actor), "{name} was stopped in round {round}");
    }
  }
  assert!(!system.is_terminated(), "the system ended under an unlimited all-for-one guardian strategy");
}

fn counting_restart(strategy: SupervisorStrategy, calls: &Arc<AtomicUsize>) -> SupervisorStrategy {
  let calls = Arc::clone(calls);
  strategy.with_decider(move |_, _| {
    calls.fetch_add(1, Ordering::Relaxed);
    Directive::Restart
  })
}

#[test]
fn top_level_failure_does_not_invoke_guardian_decider_during_childs_turn() {
  let log = new_log();
  let calls = Arc::new(AtomicUsize::new(0));
  let strategy = counting_restart(SupervisorStrategy::one_for_one(1), &calls);
  let mut system = system(move || strategy.clone());
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  let a = system.actor_of_named(member("a", &log), "a").expect("a is started");
  system.run_until_idle();

  a.tell("die", system.dead_letters());
  assert!(system.run_one(), "the failing message ran");
  assert_eq!(
    (calls.load(Ordering::Relaxed), sink.errors.lock().unwrap().len()),
    (0, 0),
    "/user decided or logged the failure in the child's turn"
  );
  assert!(entries(&log).is_empty(), "a restarted in its own failing turn");

  system.run_until_idle();
  assert_eq!((calls.load(Ordering::Relaxed), sink.errors.lock().unwrap().len()), (1, 1));
  assert_eq!(entries(&log), ["a:pre_restart", "a:post_restart"]);
  assert!(!system.is_actor_terminated(&a));
}

#[test]
fn queued_kill_to_user_guardian_runs_before_deferred_child_failure() {
  let log = new_log();
  let calls = Arc::new(AtomicUsize::new(0));
  let strategy = counting_restart(SupervisorStrategy::one_for_one(1), &calls);
  let mut system = system(move || strategy.clone());
  let a = system.actor_of_named(member("a", &log), "a").expect("a is started");
  system.run_until_idle();

  // The first drive admits Kill from the boundary behind a's ready mailbox run.
  user_guardian(&system).tell(Kill, system.dead_letters());
  a.tell("die", system.dead_letters());
  assert!(system.run_one(), "a's failing message ran first");
  assert_eq!(calls.load(Ordering::Relaxed), 0, "/user decided the failure before the queued Kill");

  assert!(system.run_one(), "the Kill to /user was delivered");
  system.run_until_idle();
  assert_eq!(calls.load(Ordering::Relaxed), 0, "/user decided the failure despite the earlier Kill");
  assert!(system.is_terminated(), "the system did not end after Kill to /user");
  assert!(system.is_actor_terminated(&a));
  assert_eq!(entries(&log), ["a:post_stop"]);
}

fn counting_escalate(calls: &Arc<AtomicUsize>) -> SupervisorStrategy {
  let calls = Arc::clone(calls);
  SupervisorStrategy::default_strategy().with_decider(move |_, _| {
    calls.fetch_add(1, Ordering::Relaxed);
    Directive::Escalate
  })
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SupervisionStep {
  input: String,
  strategy: String,
  decided: bool,
  pre_restart: bool,
  child_stopped: bool,
  watched_terminated: bool,
  existence_confirmed: bool,
  address_terminated: bool,
  user_stopping: bool,
  system_terminated: bool,
}

struct FailingParent {
  restarts: Arc<AtomicUsize>,
  post_stops: Arc<AtomicUsize>,
}

impl Actor for FailingParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of(Props::empty(), "child").expect("the child starts");
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    panic!("the parent fails");
  }

  fn pre_restart(
    &mut self,
    _: &mut ActorContext<'_>,
    _: &supervision::FailureCause,
    _: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }

  fn post_restart(&mut self, _: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.post_stops.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
}

struct TerminationWatcher {
  target: ActorRef,
  observed: Arc<Mutex<Option<Terminated>>>,
}

impl Actor for TerminationWatcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      *self.observed.lock().unwrap() = Some(terminated.clone());
    }
    Ok(())
  }
}

fn build_supervision_system(
  strategy_name: &str,
  decisions: &Arc<AtomicUsize>,
  internal_queue: &Arc<Mutex<VecDeque<Runnable>>>,
) -> ActorSystem {
  struct QueueExecutor(Arc<Mutex<VecDeque<Runnable>>>);
  impl DispatcherExecutor for QueueExecutor {
    fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
      self.0.lock().unwrap().push_back(task);
      Ok(())
    }
    fn shutdown(&self) {
      self.0.lock().unwrap().clear();
    }
  }
  struct QueueFactory(Arc<Mutex<VecDeque<Runnable>>>);
  impl DispatcherExecutorFactory for QueueFactory {
    fn create(&self, _: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(QueueExecutor(Arc::clone(&self.0)))
    }
    fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
      self.create(name)
    }
  }

  let guardian_strategy = match strategy_name {
    | "restart" => {
      let strategy = counting_restart(SupervisorStrategy::one_for_one(1), decisions);
      GuardianSupervisorStrategy::new(move || strategy.clone())
    },
    | "stop" => GuardianSupervisorStrategy::new(SupervisorStrategy::stopping_strategy),
    | "escalate" => {
      let strategy = counting_escalate(decisions);
      GuardianSupervisorStrategy::new(move || strategy.clone())
    },
    | other => panic!("unknown guardian supervision strategy {other}"),
  };
  let dispatchers = Dispatchers::with_defaults().with_executor(
    INTERNAL_DISPATCHER_ID,
    Arc::new(QueueFactory(Arc::clone(internal_queue))),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(guardian_strategy)
    .with_setup(dispatchers)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(
      CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig {
        run_by_actor_system_terminate: false,
        close_actor_system_timeout: Duration::from_millis(50),
        ..Default::default()
      })
      .expect("valid shutdown settings"),
    );
  ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup)
}

fn drain_internal_queue(queue: &Arc<Mutex<VecDeque<Runnable>>>) -> bool {
  let mut ran = false;
  loop {
    let next = queue.lock().unwrap().pop_front();
    let Some(task) = next else {
      break;
    };
    task.run();
    ran = true;
  }
  ran
}

fn drain_supervision_system(system: &mut ActorSystem, internal_queue: &Arc<Mutex<VecDeque<Runnable>>>) {
  loop {
    let mut ran = false;
    while system.run_one() {
      ran = true;
    }
    if drain_internal_queue(internal_queue) {
      ran = true;
    }
    if !ran {
      break;
    }
  }
}

struct SupervisionObservation<'a> {
  strategy_name: &'a str,
  system: &'a ActorSystem,
  parent: &'a ActorRef,
  watcher: Option<&'a ActorRef>,
  sink: &'a ErrorSink,
  decisions: &'a AtomicUsize,
  restarts: &'a AtomicUsize,
  post_stops: &'a AtomicUsize,
  observed_terminated: &'a Mutex<Option<Terminated>>,
}

fn assert_supervision_step(obs: &SupervisionObservation<'_>, step: &SupervisionStep) {
  let input = step.input.as_str();
  let errors = obs.sink.errors.lock().unwrap();
  let user_stopping = errors.iter().any(|(_, message)| message == GUARDIAN_FAILED);
  let decided = if obs.strategy_name == "stop" {
    errors.iter().any(|(_, message)| message == "the parent fails")
  } else {
    obs.decisions.load(Ordering::Relaxed) == 1
  };
  drop(errors);
  let child_stopped = obs.system.is_actor_terminated(obs.parent) && obs.post_stops.load(Ordering::Relaxed) == 1;
  let terminated = obs.observed_terminated.lock().unwrap().clone();
  let watched_terminated = terminated.as_ref().is_some_and(|notice| notice.target() == obs.parent);
  let existence_confirmed = terminated.as_ref().is_some_and(Terminated::existence_confirmed);
  let address_terminated = terminated.as_ref().is_some_and(Terminated::address_terminated);
  if let Some(watcher) = obs.watcher {
    assert!(!obs.system.is_actor_terminated(watcher), "{input}: watcher stopped under Stop strategy");
  }
  assert_eq!(decided, step.decided, "{input}: /user decisions");
  assert_eq!(obs.restarts.load(Ordering::Relaxed), usize::from(step.pre_restart), "{input}: pre_restart calls");
  assert_eq!(child_stopped, step.child_stopped, "{input}: child stopped");
  assert_eq!(watched_terminated, step.watched_terminated, "{input}: watcher terminated");
  assert_eq!(existence_confirmed, step.existence_confirmed, "{input}: existence_confirmed");
  assert_eq!(address_terminated, step.address_terminated, "{input}: address_terminated");
  assert_eq!(user_stopping, step.user_stopping, "{input}: /user stops");
  assert_eq!(obs.system.is_terminated(), step.system_terminated, "{input}: system terminated");
  assert_eq!(
    obs.system.when_terminated().is_completed(),
    step.system_terminated,
    "{input}: system when_terminated completed"
  );
}

fn replay_user_guardian_supervision(steps: Vec<SupervisionStep>) {
  let strategy_name = steps.first().expect("non-empty supervision trace").strategy.clone();
  let decisions = Arc::new(AtomicUsize::new(0));
  let restarts = Arc::new(AtomicUsize::new(0));
  let post_stops = Arc::new(AtomicUsize::new(0));
  let observed_terminated = Arc::new(Mutex::new(None));
  let internal_queue = Arc::new(Mutex::new(VecDeque::new()));
  let mut system = build_supervision_system(&strategy_name, &decisions, &internal_queue);
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  let recorded_restarts = Arc::clone(&restarts);
  let recorded_stops = Arc::clone(&post_stops);
  let parent = system.actor_of(Props::new(move || FailingParent {
    restarts: Arc::clone(&recorded_restarts),
    post_stops: Arc::clone(&recorded_stops),
  }));
  let watcher = if strategy_name == "stop" {
    let target = parent.clone();
    let observed = Arc::clone(&observed_terminated);
    Some(
      system
        .actor_of(Props::new(move || TerminationWatcher { target: target.clone(), observed: Arc::clone(&observed) })),
    )
  } else {
    None
  };
  drain_supervision_system(&mut system, &internal_queue);

  for step in steps {
    assert_eq!(step.strategy, strategy_name, "strategy changed mid-trace");
    match step.input.as_str() {
      | "ready" => {},
      | "fail_child" => {
        parent.tell("die", system.dead_letters());
        assert!(system.run_one(), "the parent failed");
      },
      | "queue_kill" => user_guardian(&system).tell(Kill, system.dead_letters()),
      | "receive_kill" => assert!(drain_internal_queue(&internal_queue), "Kill reached /user on internal-dispatcher"),
      | "drain_restart" | "drain_stop" | "drain_escalate" => drain_supervision_system(&mut system, &internal_queue),
      | input => panic!("unknown guardian supervision input {input}"),
    }
    let obs = SupervisionObservation {
      strategy_name: &strategy_name,
      system: &system,
      parent: &parent,
      watcher: watcher.as_ref(),
      sink: &sink,
      decisions: &decisions,
      restarts: &restarts,
      post_stops: &post_stops,
      observed_terminated: &observed_terminated,
    };
    assert_supervision_step(&obs, &step);
  }
  drop(system.terminate());
  drain_supervision_system(&mut system, &internal_queue);
}

// Written by scripts/guardian_delivery_traces.py.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SupervisionTraces {
  deferred_decision_test: Vec<SupervisionStep>,
  queued_kill_test: Vec<SupervisionStep>,
  configured_stop_strategy_test: Vec<SupervisionStep>,
  configured_escalate_strategy_test: Vec<SupervisionStep>,
}

#[derive(Clone, Copy)]
enum SupervisionRun {
  DeferredDecision,
  QueuedKill,
  ConfiguredStop,
  ConfiguredEscalate,
}

impl SupervisionTraces {
  fn into_run(self, run: SupervisionRun) -> Vec<SupervisionStep> {
    match run {
      | SupervisionRun::DeferredDecision => self.deferred_decision_test,
      | SupervisionRun::QueuedKill => self.queued_kill_test,
      | SupervisionRun::ConfiguredStop => self.configured_stop_strategy_test,
      | SupervisionRun::ConfiguredEscalate => self.configured_escalate_strategy_test,
    }
  }
}

fn supervision_traces(fixture: &str) -> SupervisionTraces {
  itf::from_str(fixture).expect("decode Quint traces")
}

#[test]
fn user_guardian_supervision_replays_quint_traces() {
  let traces = supervision_traces(include_str!("user_guardian_supervision_traces.json"));
  replay_user_guardian_supervision(traces.deferred_decision_test);
  replay_user_guardian_supervision(traces.queued_kill_test);
  replay_user_guardian_supervision(traces.configured_stop_strategy_test);
  replay_user_guardian_supervision(traces.configured_escalate_strategy_test);
}

/// Replays a mutant's run and returns the message of the check that
/// rejected it.
fn supervision_rejection(steps: Vec<SupervisionStep>) -> String {
  let error = panic::catch_unwind(panic::AssertUnwindSafe(|| replay_user_guardian_supervision(steps)))
    .expect_err("the real /user replays the mutant's run");
  error.downcast_ref::<String>().cloned().unwrap_or_default()
}

// Negative controls (#861, #133): each mutant, written by
// scripts/guardian_delivery_traces.py, breaks one rule of
// ../kernel/specs/interface/user_guardian_supervision_contract.qnt, and the real /user rejects its run at
// the check of that rule.
#[test]
fn user_guardian_supervision_rejects_each_mutant() {
  for (variant, fixture, run, rejected_at) in [
    (
      "decided_in_child_turn",
      include_str!("user_guardian_supervision_decided_in_child_turn_traces.json"),
      SupervisionRun::QueuedKill,
      "fail_child: /user decisions",
    ),
    (
      "restart_skips_pre_restart",
      include_str!("user_guardian_supervision_restart_skips_pre_restart_traces.json"),
      SupervisionRun::DeferredDecision,
      "drain_restart: pre_restart calls",
    ),
    (
      "kill_leaves_user_running",
      include_str!("user_guardian_supervision_kill_leaves_user_running_traces.json"),
      SupervisionRun::QueuedKill,
      "receive_kill: /user stops",
    ),
    (
      "stop_terminates_system",
      include_str!("user_guardian_supervision_stop_terminates_system_traces.json"),
      SupervisionRun::ConfiguredStop,
      "drain_stop: /user stops",
    ),
    (
      "stop_wrong_terminated_flags",
      include_str!("user_guardian_supervision_stop_wrong_terminated_flags_traces.json"),
      SupervisionRun::ConfiguredStop,
      "drain_stop: existence_confirmed",
    ),
    (
      "escalate_leaves_system_alive",
      include_str!("user_guardian_supervision_escalate_leaves_system_alive_traces.json"),
      SupervisionRun::ConfiguredEscalate,
      "drain_escalate: system terminated",
    ),
  ] {
    let steps = supervision_traces(fixture).into_run(run);
    let message = supervision_rejection(steps);
    assert!(message.contains(rejected_at), "{variant}: {message}");
  }
}

#[test]
fn spawn_child_under_user_guardian_defers_decision_to_guardians_turn() {
  let log = new_log();
  let calls = Arc::new(AtomicUsize::new(0));
  let mut system = system(SupervisorStrategy::default_strategy);
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  let a = system.actor_of_named(member("a", &log), "a").expect("a is started");
  let guardian = user_guardian(&system);
  let strategy = counting_restart(SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded), &calls);
  let x = system.downgrade().spawn_child(&guardian, member("x", &log), Some("x"), strategy);
  system.run_until_idle();

  x.tell("die", system.dead_letters());
  assert!(system.run_one(), "x's failing message ran");
  assert_eq!(
    (calls.load(Ordering::Relaxed), sink.errors.lock().unwrap().len()),
    (0, 0),
    "/user decided or logged the spawned child's failure in x's turn"
  );

  system.run_until_idle();
  assert_eq!((calls.load(Ordering::Relaxed), sink.errors.lock().unwrap().len()), (1, 1));
  assert_eq!(entries(&log), ["x:pre_restart", "x:post_restart"]);
  assert!(!system.is_actor_terminated(&a));
  assert!(!system.is_actor_terminated(&x));
}

#[test]
fn failed_notice_for_stopped_top_level_child_does_not_restart_stopped_child() {
  let log = new_log();
  let calls = Arc::new(AtomicUsize::new(0));
  let strategy = counting_restart(SupervisorStrategy::one_for_one(1), &calls);
  let mut system = system(move || strategy.clone());
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  let a = system.actor_of_named(member("a", &log), "a").expect("a is started");
  system.run_until_idle();

  // `a` calls `context.stop(self)` and fails in the same turn: `Failed(a)` is
  // enqueued before `DeathWatchNotification(a)` at `/user` (`FaultHandling.scala:305-325`),
  // so `/user` decides `Failed(a)` before removing `a`, while `Recreate` goes to
  // `a`'s already-closed mailbox and `a` never restarts.
  a.tell("stop_and_die", system.dead_letters());
  assert!(system.run_one(), "a stopped itself and failed in the same turn");
  assert!(system.is_actor_terminated(&a), "a did not finish stopping in its own run");

  system.run_until_idle();
  assert_eq!((calls.load(Ordering::Relaxed), sink.errors.lock().unwrap().len()), (1, 1));
  assert_eq!(entries(&log), ["a:post_stop"]);
  assert!(!system.is_terminated());
}

#[test]
fn escalating_user_guardian_strategy_does_not_down_guardian_during_childs_turn() {
  let log = new_log();
  let mut system = system(escalating_strategy);
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  let a = system.actor_of_named(member("a", &log), "a").expect("a is started");
  system.run_until_idle();

  a.tell("die", system.dead_letters());
  assert!(system.run_one(), "a's failing message ran");
  let errors_after_child = sink.errors.lock().unwrap().clone();
  assert!(errors_after_child.is_empty(), "/user logged a failure in a's turn: {errors_after_child:?}");
  assert!(!system.is_terminated(), "the system ended in a's turn");
  let b =
    system.try_actor_of(member("b", &log), Some("b")).expect("/user still accepts spawns before its escalation turn");

  system.run_until_idle();
  assert!(system.is_terminated(), "the system did not end after /user escalated");
  let guardian_failures = sink.errors.lock().unwrap().iter().filter(|(_, message)| message == GUARDIAN_FAILED).count();
  assert_eq!(guardian_failures, 1, "/user did not fail exactly once");
  assert!(system.is_actor_terminated(&a));
  assert!(system.is_actor_terminated(&b));
}

#[test]
fn stopped_top_level_child_name_is_reusable_after_guardians_turn() {
  let log = new_log();
  let calls = Arc::new(AtomicUsize::new(0));
  let strategy = counting_restart(SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded), &calls);
  let mut system = system(move || strategy.clone());
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  let old = system.actor_of_named(member("old", &log), "reused").expect("the old child starts");
  system.run_until_idle();

  old.tell("stop_and_die", system.dead_letters());
  assert!(system.run_one(), "the old child's failing message ran");
  assert!(system.is_actor_terminated(&old));
  // `/user` frees the child name on its own turn when it processes
  // `DeathWatchNotification(old)` (`dungeon/Children.scala`).
  system.run_until_idle();
  assert_eq!(entries(&log), ["old:post_stop"]);
  let current = system.actor_of_named(member("current", &log), "reused").expect("the old name is available");
  assert_eq!(old.path(), current.path());
  assert_ne!(old, current, "the same path now names a different actor");
  assert_eq!(system.resolve_actor_ref(&current.path()), current);

  system.run_until_idle();
  assert!(!system.is_actor_terminated(&current));

  let before_calls = calls.load(Ordering::Relaxed);
  let before_errors = sink.errors.lock().unwrap().len();
  current.tell("die", system.dead_letters());
  system.run_until_idle();
  assert_eq!((calls.load(Ordering::Relaxed) - before_calls, sink.errors.lock().unwrap().len() - before_errors), (1, 1));
  assert_eq!(entries(&log), ["old:post_stop", "current:pre_restart", "current:post_restart"]);
  assert!(!system.is_actor_terminated(&current));
}

struct DecisionReentry {
  system: WeakActorSystem,
  guardian: ActorRef,
  next: ActorRef,
  other: ActorRef,
}

fn run_reentrant_decider(kill: bool) -> (Vec<String>, bool) {
  let log = new_log();
  let reentry = Arc::new(OnceLock::<DecisionReentry>::new());
  let driver = Arc::clone(&reentry);
  let report = Arc::clone(&log);
  let mut system = system(move || {
    let driver = Arc::clone(&driver);
    let report = Arc::clone(&report);
    SupervisorStrategy::one_for_one(1).with_decider(move |child, _| {
      let name = child.path().name().to_owned();
      report.lock().unwrap().push(format!("{name}:decide"));
      if name == "first" {
        let driver = driver.get().expect("reentry is installed");
        if kill {
          driver.guardian.tell(Kill, child.clone());
          assert!(!driver.system.run_one(), "Kill must wait for this guardian turn");
        }
        driver.next.tell("die", child.clone());
        assert!(driver.system.run_one(), "the second child can fail during the first decision");
        driver.other.tell("ping", child.clone());
        driver.system.run_until_idle();
        report.lock().unwrap().push(String::from("first:return"));
      }
      Directive::Restart
    })
  });
  let first = system.actor_of_named(member("first", &log), "first").unwrap();
  let next = system.actor_of_named(member("next", &log), "next").unwrap();
  let other = system.actor_of_named(member("other", &log), "other").unwrap();
  let driver = DecisionReentry { system: system.downgrade(), guardian: user_guardian(&system), next, other };
  assert!(reentry.set(driver).is_ok());
  system.run_until_idle();

  first.tell("die", system.dead_letters());
  assert!(system.run_one(), "the first child failed");
  system.run_until_idle();
  (entries(&log), system.is_terminated())
}

#[test]
fn reentrant_decider_processes_later_failure_ahead_of_earlier_kill() {
  // System messages (`Failed`) overtake ordinary messages (`Kill`) at `/user`
  // (`dispatch/Mailbox.scala:226-295`), so `next`'s failure is decided before
  // `Kill` terminates `/user` and ends the system.
  let (recorded, ended) = run_reentrant_decider(true);
  assert!(
    recorded.starts_with(&["first:decide".into(), "other:ping".into(), "first:return".into(), "next:decide".into()]),
    "{recorded:?}"
  );
  assert!(ended, "the queued Kill ends the system");
}

#[test]
fn reentrant_decider_releases_the_next_failure_when_its_turn_ends() {
  let (recorded, ended) = run_reentrant_decider(false);
  assert!(recorded.starts_with(&["first:decide".into(), "other:ping".into(), "first:return".into()]), "{recorded:?}");
  assert_eq!(recorded.iter().filter(|entry| entry.as_str() == "next:decide").count(), 1, "{recorded:?}");
  assert_eq!(recorded.iter().filter(|entry| entry.as_str() == "next:post_restart").count(), 1, "{recorded:?}");
  assert!(!ended);
}

#[test]
fn reentry_during_the_failing_run_processes_failed_ahead_of_kill_at_guardian() {
  struct StopsAndFails {
    guardian: ActorRef,
    system: WeakActorSystem,
    delivered: Arc<OnceLock<bool>>,
  }

  impl Actor for StopsAndFails {
    fn receive(&mut self, context: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      context.stop(&context.self_ref());
      panic!("fail on the stopping turn");
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.guardian.tell(Kill, self.guardian.clone());
      assert!(self.delivered.set(self.system.run_one()).is_ok());
      Ok(())
    }
  }

  let calls = Arc::new(AtomicUsize::new(0));
  let strategy = counting_restart(SupervisorStrategy::one_for_one(1), &calls);
  let mut system = system(move || strategy.clone());
  let guardian = user_guardian(&system);
  let weak = system.downgrade();
  let delivered = Arc::new(OnceLock::new());
  let observed = Arc::clone(&delivered);
  let child = system.actor_of(Props::new(move || StopsAndFails {
    guardian: guardian.clone(),
    system: weak.clone(),
    delivered: Arc::clone(&observed),
  }));
  system.run_until_idle();

  child.tell("fail", system.dead_letters());
  assert!(system.run_one(), "the child failed");
  assert_eq!(delivered.get(), Some(&true), "/user runs its own mailbox with Failed ahead of Kill");
  assert_eq!(calls.load(Ordering::Relaxed), 1, "Failed overtook Kill at /user");
  assert!(system.is_actor_terminated(&child));
  system.run_until_idle();
  assert!(system.is_terminated(), "the queued Kill ran and ended the system");
  assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn discarding_a_queued_failure_drops_its_cause_outside_the_dispatch_locks() {
  struct ReenterOnDrop {
    system: WeakActorSystem,
    drops: Arc<AtomicUsize>,
  }

  impl Drop for ReenterOnDrop {
    fn drop(&mut self) {
      self.system.run_until_idle();
      self.drops.fetch_add(1, Ordering::Relaxed);
    }
  }

  struct Fails(Option<ReenterOnDrop>);

  impl Actor for Fails {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      panic::panic_any(self.0.take().expect("the actor fails once"));
    }
  }

  let mut system = system(SupervisorStrategy::default_strategy);
  let drops = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&drops);
  let weak = system.downgrade();
  let a =
    system.actor_of(Props::new(move || Fails(Some(ReenterOnDrop { system: weak.clone(), drops: count.clone() }))));
  system.run_until_idle();

  user_guardian(&system).tell(Kill, system.dead_letters());
  a.tell("die", system.dead_letters());
  assert!(system.run_one(), "the child failed before Kill was delivered");
  assert_eq!(drops.load(Ordering::Relaxed), 0, "the queued notice owns the cause");
  system.run_until_idle();
  assert_eq!(drops.load(Ordering::Relaxed), 1);
  assert!(system.is_terminated());
}

#[test]
fn all_for_one_uses_the_history_of_a_sibling_whose_cell_is_out() {
  struct DrivesSibling {
    next: Arc<OnceLock<ActorRef>>,
    stopped_in_receive: Arc<OnceLock<bool>>,
  }

  impl Actor for DrivesSibling {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      assert!(message.downcast_ref::<&str>() != Some(&"die"), "first failure uses the only restart");
      let next = self.next.get().expect("the sibling is installed");
      let weak = context.system();
      next.tell("die", context.self_ref());
      assert!(weak.run_one(), "the sibling failed");
      weak.run_until_idle();
      assert!(self.stopped_in_receive.set(weak.is_actor_terminated(next)).is_ok());
      Ok(())
    }
  }

  let next = Arc::new(OnceLock::new());
  let stopped_in_receive = Arc::new(OnceLock::new());
  let mut system = system(|| SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded));
  let kept_next = Arc::clone(&next);
  let kept_stopped = Arc::clone(&stopped_in_receive);
  let a = system
    .actor_of_named(
      Props::new(move || DrivesSibling { next: Arc::clone(&kept_next), stopped_in_receive: Arc::clone(&kept_stopped) }),
      "a",
    )
    .unwrap();
  system.run_until_idle();
  a.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&a), "the first restart was permitted");

  let log = new_log();
  let b = system.actor_of_named(member("b", &log), "b").unwrap();
  assert!(next.set(b.clone()).is_ok());
  system.run_until_idle();
  a.tell("drive", system.dead_letters());
  system.run_until_idle();

  assert_eq!(stopped_in_receive.get(), Some(&true), "A's exhausted history denies B's restart during reentry");
  assert_eq!(entries(&log), ["b:post_stop"]);
  assert!(system.is_actor_terminated(&a));
  assert!(system.is_actor_terminated(&b));
}

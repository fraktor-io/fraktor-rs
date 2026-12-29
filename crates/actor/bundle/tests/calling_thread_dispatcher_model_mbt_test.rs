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

//! Replays `../kernel/specs/interface/calling_thread_dispatcher_model_contract.qnt`
//! against the calling-thread dispatcher of a real `ActorSystem`.
//!
//! The counts are those of the interceptor of the dispatcher. The clock of the
//! system stands still but in the step that lets the `shutdown-timeout` pass.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, MessageDispatcherInterceptor, DEFAULT_DISPATCHER_ID,
  DEFAULT_SHUTDOWN_TIMEOUT,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/calling_thread_dispatcher_model_contract.qnt";
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (60, 12);
const CALLING_THREAD: &str = "calling-thread-model";

#[derive(Debug, Clone, Deserialize)]
struct Observed {
  state: Counts,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Counts {
  scheduler_open: bool,
  registers: usize,
  unregisters: usize,
  received: usize,
  processed: usize,
  tasks: usize,
  stops: usize,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let counts = &self.state;
    vec![
      ("schedulerOpen", counts.scheduler_open.to_string()),
      ("registers", counts.registers.to_string()),
      ("unregisters", counts.unregisters.to_string()),
      ("received", counts.received.to_string()),
      ("processed", counts.processed.to_string()),
      ("tasks", counts.tasks.to_string()),
      ("stops", counts.stops.to_string()),
    ]
  }
}

/// A clock that only the replay moves.
#[derive(Default)]
struct HandMovedClock(AtomicU64);

impl HandMovedClock {
  fn advance(&self, by: Duration) {
    self.0.fetch_add(u64::try_from(by.as_nanos()).expect("a short time"), Ordering::SeqCst);
  }
}

impl Clock for HandMovedClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Default)]
struct Interceptor {
  registers: AtomicUsize,
  unregisters: AtomicUsize,
  received: AtomicUsize,
  stops: AtomicUsize,
}

impl MessageDispatcherInterceptor for Interceptor {
  fn register(&self, _actor: &ActorRef) {
    self.registers.fetch_add(1, Ordering::SeqCst);
  }

  fn unregister(&self, _actor: &ActorRef) {
    self.unregisters.fetch_add(1, Ordering::SeqCst);
  }

  fn dispatch(&self, _receiver: &ActorRef) {
    self.received.fetch_add(1, Ordering::SeqCst);
  }

  fn shutdown(&self) {
    self.stops.fetch_add(1, Ordering::SeqCst);
  }
}

struct Ping;

struct Counting(Arc<AtomicUsize>);

impl Actor for Counting {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Ping>().is_some() {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
  }
}

struct Bench {
  id: &'static str,
  system: ActorSystem,
  clock: Arc<HandMovedClock>,
  dispatcher: Arc<dyn TaskExecutor>,
  interceptor: Arc<Interceptor>,
  actors: Vec<ActorRef>,
  processed: Arc<AtomicUsize>,
  tasks: usize,
}

impl Bench {
  fn new(id: &'static str) -> Self {
    let interceptor = Arc::new(Interceptor::default());
    let reports_to = Arc::clone(&interceptor) as Arc<dyn MessageDispatcherInterceptor>;
    let config = DispatcherConfig { id: id.to_string(), kind: DispatcherKind::CallingThread };
    let clock = Arc::new(HandMovedClock::default());
    // An actor logger would itself inhabit the default dispatcher at init.
    let setup = ActorSystemSetup::empty()
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>))
      .with_setup(Dispatchers::new(vec![config]).with_interceptor(id, reports_to));
    let mut system = ActorSystem::with_setup("CallingThreadModel", Arc::new(ChannelBoundary::new()), setup);
    system.run_until_idle();
    let dispatcher = if id == DEFAULT_DISPATCHER_ID {
      system.execution_context()
    } else {
      system.dispatcher_execution_context(id).expect("the calling-thread dispatcher")
    };
    Self { id, system, clock, dispatcher, interceptor, actors: Vec::new(), processed: Arc::default(), tasks: 0 }
  }

  fn attach_actor(&mut self) {
    let processed = Arc::clone(&self.processed);
    let props = Props::new(move || Counting(Arc::clone(&processed))).with_dispatcher(self.id);
    self.actors.push(self.system.actor_of(props));
    self.system.run_until_idle();
  }

  fn stop_actor(&mut self) {
    let actor = self.actors.pop().expect("the model has an actor");
    self.system.stop(&actor);
    self.system.run_until_idle();
  }

  /// Hands a task over, and counts it when it has run by the time the call is back.
  fn run_task(&mut self, panics: bool) {
    let ran = Arc::new(AtomicUsize::new(0));
    let in_task = Arc::clone(&ran);
    let task = Box::new(move || {
      in_task.fetch_add(1, Ordering::SeqCst);
      assert!(!panics, "the task panics on purpose");
    });
    self.dispatcher.execute(task).expect("the dispatcher takes the task");
    self.tasks += ran.load(Ordering::SeqCst);
  }

  fn let_timeout_pass(&mut self) {
    self.clock.advance(DEFAULT_SHUTDOWN_TIMEOUT + Duration::from_millis(20));
    self.system.run_until_idle();
  }

  fn terminate(&mut self) {
    self.actors.clear();
    self.system.terminate();
    self.system.run_until_idle();
  }

  fn observe(&self) -> Observed {
    let count = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
    Observed {
      state: Counts {
        scheduler_open: !self.system.when_terminated().is_completed(),
        registers: count(&self.interceptor.registers),
        unregisters: count(&self.interceptor.unregisters),
        received: count(&self.interceptor.received),
        processed: count(&self.processed),
        tasks: self.tasks,
        stops: count(&self.interceptor.stops),
      },
    }
  }
}

struct ModelDriver {
  id: &'static str,
  trail: Rc<RefCell<Trail>>,
  bench: Option<Bench>,
}

impl ModelDriver {
  fn new(id: &'static str, trail: Rc<RefCell<Trail>>) -> Self {
    Self { id, trail, bench: None }
  }
}

impl State<ModelDriver> for Compared<Observed> {
  fn from_driver(driver: &ModelDriver) -> QuintResult<Self> {
    let bench = driver.bench.as_ref().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    Ok(Self::observed(bench.observe(), &driver.trail))
  }
}

impl ReplayDriver for ModelDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if !self.trail.borrow_mut().begin(step.action_taken()) {
      return Ok(());
    }
    if step.action_taken() == "init" {
      self.bench = Some(Bench::new(self.id));
      return Ok(());
    }
    let bench = self.bench.as_mut().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    match step.action_taken() {
      | "attachActor" => bench.attach_actor(),
      | "tellActor" => {
        let actor = bench.actors.first().expect("the model has an actor");
        actor.tell(Ping, actor.no_sender());
      },
      | "stopActor" => bench.stop_actor(),
      | "runTask" | "mutantTaskAfterCloseStays" => bench.run_task(false),
      | "panicInTask" => bench.run_task(true),
      | "timeoutPasses" | "mutantTimeoutTellsNobody" | "mutantTimeoutIgnoresActors" => bench.let_timeout_pass(),
      | "terminateSystem" | "mutantCloseDropsShutdown" => bench.terminate(),
      | "mutantTaskIsNoInhabitant" => {
        bench.run_task(false);
        bench.let_timeout_pass();
      },
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ModelDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays walks that take the steps of the action `step`.
fn replay(id: &'static str, step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = ModelDriver::new(id, Rc::clone(&trail));
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("calling_thread_dispatcher_model_contract".to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x3571".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn assert_follows_the_model(mode: ReplayMode) {
  for id in [CALLING_THREAD, DEFAULT_DISPATCHER_ID] {
    let (steps, differences) = replay(id, "step", mode);
    assert!(steps > WALKS.0, "the walks take steps on {id}");
    assert_eq!(differences, Differences::new(), "{id} follows the model");
  }
}

/// Each broken lifecycle parts from the system at its own action, in the number
/// of times that the dispatcher tells its interceptor that it has stopped.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let mutants = [
    ("mutantStepTaskIsNoInhabitant", "mutantTaskIsNoInhabitant", ("stops", "0", "1")),
    ("mutantStepTimeoutTellsNobody", "mutantTimeoutTellsNobody", ("stops", "0", "1")),
    ("mutantStepTimeoutIgnoresActors", "mutantTimeoutIgnoresActors", ("stops", "1", "0")),
    ("mutantStepCloseDropsShutdown", "mutantCloseDropsShutdown", ("stops", "0", "1")),
    ("mutantStepTaskAfterCloseStays", "mutantTaskAfterCloseStays", ("stops", "0", "1")),
  ];
  for (step, action, found) in mutants {
    for id in [CALLING_THREAD, DEFAULT_DISPATCHER_ID] {
      let (_, differences) = replay(id, step, mode);
      assert_eq!(differences, differences_after(action, &[found]), "{id} differs after `{action}` in {step}");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_dispatcher_model_matches_quint_spec() {
  assert_follows_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_dispatcher_model_rejects_broken_lifecycles() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn calling_thread_dispatcher_model_matches_cached_walks() {
  assert_follows_the_model(ReplayMode::Cache);
}

#[test]
fn calling_thread_dispatcher_model_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

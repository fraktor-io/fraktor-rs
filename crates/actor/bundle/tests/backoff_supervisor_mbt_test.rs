// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `crates/actor/kernel/specs/interface/backoff_supervisor_contract.qnt`
//! step by step against the real `BackoffSupervisor` (`on_stop` and
//! `on_failure`). The fixtures are written by
//! `scripts/quint_run_fixtures.py backoff_supervisor`.

use std::{
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::RestartLimit;
use fraktor_actor_kernel::kernel::actor::supervision::RestartWindow;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::backoff::BackoffOpts;
use fraktor_actor_kernel::kernel::pattern::backoff::BackoffSupervisor;
use fraktor_actor_kernel::kernel::pattern::backoff::CurrentChild;
use fraktor_actor_kernel::kernel::pattern::backoff::RestartCount;
use fraktor_actor_kernel::kernel::pattern::calculate_delay;
use fraktor_actor_kernel::kernel::pattern::seed_calculate_delay;
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);
const MIN_BACKOFF: Duration = Duration::from_millis(100);
const AUTO_RESET_BACKOFF: Duration = Duration::from_millis(250);
const MAX_BACKOFF: Duration = Duration::from_secs(3);
const JITTER_RANDOM_FACTOR: f64 = 0.25;
const JITTER_SEED: u64 = 0x5EED_CAFE_1234_5678;

static SEED_LOCK: Mutex<()> = Mutex::new(());

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  supervisor_alive: bool,
  child_alive: bool,
  child_gen: usize,
  restart_count: u32,
  last_reply: String,
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  on_stop_auto_reset_test: Option<Vec<Row>>,
  on_stop_retry_limit_test: Option<Vec<Row>>,
  on_stop_manual_reset_test: Option<Vec<Row>>,
  on_stop_final_stop_while_stopped_test: Option<Vec<Row>>,
  on_failure_auto_reset_test: Option<Vec<Row>>,
  on_failure_retry_limit_test: Option<Vec<Row>>,
  on_failure_child_stops_test: Option<Vec<Row>>,
  on_stop_handler_while_stopped_and_parent_test: Option<Vec<Row>>,
  on_stop_custom_resume_strategy_test: Option<Vec<Row>>,
  on_failure_handler_while_stopped_and_parent_test: Option<Vec<Row>>,
  on_failure_custom_stopping_strategy_test: Option<Vec<Row>>,
  on_failure_custom_resume_strategy_test: Option<Vec<Row>>,
  on_stop_default_strategy_retry_limit_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the backoff supervisor traces");
  [
    ("onStopAutoResetTest", runs.on_stop_auto_reset_test),
    ("onStopRetryLimitTest", runs.on_stop_retry_limit_test),
    ("onStopManualResetTest", runs.on_stop_manual_reset_test),
    ("onStopFinalStopWhileStoppedTest", runs.on_stop_final_stop_while_stopped_test),
    ("onFailureAutoResetTest", runs.on_failure_auto_reset_test),
    ("onFailureRetryLimitTest", runs.on_failure_retry_limit_test),
    ("onFailureChildStopsTest", runs.on_failure_child_stops_test),
    ("onStopHandlerWhileStoppedAndParentTest", runs.on_stop_handler_while_stopped_and_parent_test),
    ("onStopCustomResumeStrategyTest", runs.on_stop_custom_resume_strategy_test),
    ("onFailureHandlerWhileStoppedAndParentTest", runs.on_failure_handler_while_stopped_and_parent_test),
    ("onFailureCustomStoppingStrategyTest", runs.on_failure_custom_stopping_strategy_test),
    ("onFailureCustomResumeStrategyTest", runs.on_failure_custom_resume_strategy_test),
    ("onStopDefaultStrategyRetryLimitTest", runs.on_stop_default_strategy_retry_limit_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

/// The supervisor's settings, read from the run's
/// `initConfig(mode, resetMode, maxRetries, stoppedHandling, strategy)`.
struct Config {
  mode: String,
  reset_mode: String,
  max_retries: i32,
  stopped_handling: String,
  strategy: String,
}

impl Config {
  fn parse(action: &str) -> Self {
    let inner = action
      .strip_prefix("initConfig(")
      .and_then(|rest| rest.strip_suffix(')'))
      .unwrap_or_else(|| panic!("`{action}` is not initConfig(...)"));
    let arguments: Vec<&str> = inner.split(", ").map(|argument| argument.trim_matches('"')).collect();
    let [mode, reset_mode, max_retries, stopped_handling, strategy] = arguments.as_slice() else {
      panic!("`{action}` does not take five arguments");
    };
    Self {
      mode: (*mode).to_string(),
      reset_mode: (*reset_mode).to_string(),
      max_retries: max_retries.parse().unwrap_or_else(|_| panic!("`{action}`: maxRetries is not a number")),
      stopped_handling: (*stopped_handling).to_string(),
      strategy: (*strategy).to_string(),
    }
  }
}

/// What the replay compares at each step. The restart count of a stopped
/// supervisor cannot be asked, so it is `None` there.
#[derive(Debug, PartialEq)]
struct Observed {
  supervisor_alive: bool,
  child_alive: bool,
  child_gen: usize,
  restart_count: Option<u32>,
  last_reply: String,
}

impl Observed {
  fn new(
    supervisor_alive: bool,
    child_alive: bool,
    child_gen: usize,
    restart_count: Option<u32>,
    last_reply: &str,
  ) -> Self {
    Self { supervisor_alive, child_alive, child_gen, restart_count, last_reply: last_reply.to_string() }
  }

  fn expected(row: &Row) -> Self {
    Self {
      supervisor_alive: row.supervisor_alive,
      child_alive: row.child_alive,
      child_gen: row.child_gen,
      restart_count: row.supervisor_alive.then_some(row.restart_count),
      last_reply: row.last_reply.clone(),
    }
  }
}

/// The first step at which the system differs from the run, with the action,
/// what the run expects, and what the system shows.
type Departure = Box<(usize, String, Observed, Observed)>;

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new() -> Self {
    Self { nanos: AtomicU64::new(0) }
  }

  fn advance(&self, delta: Duration) {
    self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::AcqRel);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

struct MbtChild {
  starts: Arc<AtomicUsize>,
}

impl Actor for MbtChild {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.starts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      // "boom" fails the child the way `childFailsRestart` does.
      assert!(text != "boom", "mbt failure");
      if text == "ping" {
        context.sender().tell("child", context.self_ref());
      } else if text == "notify_parent" {
        context.parent().tell("from_child", context.self_ref());
      }
    }
    Ok(())
  }
}

struct StoppedHandler;

impl Actor for StoppedHandler {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      context.sender().tell("handler_reply", context.self_ref());
    }
    Ok(())
  }
}

struct ParentRecorder {
  supervisor_props: Option<Props>,
  supervisor_slot: Arc<Mutex<Option<ActorRef>>>,
  recorded_parent_msg: Arc<Mutex<Option<&'static str>>>,
  supervisor: Option<ActorRef>,
}

impl Actor for ParentRecorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let props = self.supervisor_props.take().expect("supervisor props present");
    let supervisor = context.actor_of(props, "backoff-supervisor").expect("spawn backoff supervisor under parent");
    self.supervisor = Some(supervisor.clone());
    *self.supervisor_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(supervisor);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"from_child") {
      let label = if self.supervisor.as_ref() == Some(&context.sender()) {
        "parent_from_supervisor"
      } else {
        "unexpected_sender"
      };
      *self.recorded_parent_msg.lock().unwrap_or_else(|e| e.into_inner()) = Some(label);
    }
    Ok(())
  }
}

fn advance(system: &mut ActorSystem, clock: &ManualClock, total: Duration) {
  let mut remaining = total;
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(TICK);
    clock.advance(delta);
    remaining -= delta;
    for _ in 0..1000 {
      if !matches!(system.advance_scheduler_tick(), TickOutcome::Advanced) {
        break;
      }
    }
    system.run_until_idle();
  }
}

fn current_child(system: &mut ActorSystem, supervisor: &ActorRef) -> Option<ActorRef> {
  let fut = supervisor.ask(BackoffSupervisor::get_current_child());
  system.run_until_idle();
  fut
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<CurrentChild>()
    .unwrap()
    .actor_ref()
    .cloned()
}

fn restart_count(system: &mut ActorSystem, supervisor: &ActorRef) -> u32 {
  let fut = supervisor.ask(BackoffSupervisor::get_restart_count());
  system.run_until_idle();
  fut
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<RestartCount>()
    .unwrap()
    .count()
}

fn resume_strategy() -> SupervisorStrategy {
  SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider(|_, _| Directive::Resume)
}

fn build_supervisor_props(
  config: &Config,
  starts: Arc<AtomicUsize>,
  handler: Option<ActorRef>,
  random_factor: f64,
) -> Props {
  let child_props = Props::new(move || MbtChild { starts: Arc::clone(&starts) });
  if config.mode == "on_stop" {
    let mut opts = BackoffOpts::on_stop(child_props, "c1", MIN_BACKOFF, MAX_BACKOFF, random_factor)
      .with_final_stop_message(|msg| msg.downcast_ref::<&'static str>() == Some(&"stop"));
    if config.strategy == "resume" {
      opts = opts.with_supervisor_strategy(resume_strategy());
    }
    opts = opts.with_max_nr_of_retries(config.max_retries);
    if config.strategy == "stopping" {
      opts = opts.with_default_stopping_strategy();
    }
    opts =
      if config.reset_mode == "manual" { opts.with_manual_reset() } else { opts.with_auto_reset(AUTO_RESET_BACKOFF) };
    opts = match handler {
      | Some(handler_ref) => opts.with_handler_while_stopped(handler_ref),
      | None => opts.with_reply_while_stopped("stopped_reply"),
    };
    BackoffSupervisor::props(opts).unwrap()
  } else {
    let mut opts = BackoffOpts::on_failure(child_props, "c1", MIN_BACKOFF, MAX_BACKOFF, random_factor);
    if config.strategy == "stopping" {
      opts = opts.with_supervisor_strategy(SupervisorStrategy::stopping_strategy());
    } else if config.strategy == "resume" {
      opts = opts.with_supervisor_strategy(resume_strategy());
    }
    opts = opts.with_max_nr_of_retries(config.max_retries);
    opts =
      if config.reset_mode == "manual" { opts.with_manual_reset() } else { opts.with_auto_reset(AUTO_RESET_BACKOFF) };
    opts = match handler {
      | Some(handler_ref) => opts.with_handler_while_stopped(handler_ref),
      | None => opts.with_reply_while_stopped("stopped_reply"),
    };
    BackoffSupervisor::props(opts).unwrap()
  }
}

fn spawn_supervised_under_parent(
  system: &mut ActorSystem,
  config: &Config,
  starts: Arc<AtomicUsize>,
  recorded_parent_msg: Arc<Mutex<Option<&'static str>>>,
  random_factor: f64,
) -> ActorRef {
  let handler = (config.stopped_handling == "handler").then(|| system.actor_of(Props::new(|| StoppedHandler)));
  let supervisor_props = build_supervisor_props(config, starts, handler, random_factor);
  let supervisor_slot = Arc::new(Mutex::new(None));
  let slot_for_parent = Arc::clone(&supervisor_slot);
  let _parent = system.actor_of(Props::new(move || ParentRecorder {
    supervisor_props: Some(supervisor_props.clone()),
    supervisor_slot: Arc::clone(&slot_for_parent),
    recorded_parent_msg: Arc::clone(&recorded_parent_msg),
    supervisor: None,
  }));
  system.run_until_idle();
  let supervisor = supervisor_slot.lock().unwrap_or_else(|e| e.into_inner()).clone().expect("supervisor spawned");
  supervisor
}

/// The supervisor under replay with what the replay needs between steps.
struct World {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  supervisor: ActorRef,
  starts: Arc<AtomicUsize>,
  recorded_parent_msg: Arc<Mutex<Option<&'static str>>>,
  last_reply: String,
  last_base_delay: Duration,
  last_scheduled_delay: Duration,
  random_factor: f64,
}

impl World {
  fn new(config: &Config) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64));
    let clock = Arc::new(ManualClock::new());
    let setup = setup.with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "BackoffSupervisorMbt",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let starts = Arc::new(AtomicUsize::new(0));
    let recorded_parent_msg = Arc::new(Mutex::new(None));
    let random_factor = if config.stopped_handling == "handler" { JITTER_RANDOM_FACTOR } else { 0.0 };
    let supervisor = spawn_supervised_under_parent(
      &mut system,
      config,
      Arc::clone(&starts),
      Arc::clone(&recorded_parent_msg),
      random_factor,
    );
    Self {
      system,
      clock,
      supervisor,
      starts,
      recorded_parent_msg,
      last_reply: String::from("none"),
      last_base_delay: MIN_BACKOFF,
      last_scheduled_delay: MIN_BACKOFF,
      random_factor,
    }
  }

  fn stop_child(&mut self, message: Message) {
    let child = current_child(&mut self.system, &self.supervisor).expect("child must be alive");
    let prev_count = restart_count(&mut self.system, &self.supervisor);
    if self.random_factor > 0.0 {
      let _guard = SEED_LOCK.lock().unwrap_or_else(|e| e.into_inner());
      seed_calculate_delay(JITTER_SEED);
      let expected = calculate_delay(prev_count, MIN_BACKOFF, MAX_BACKOFF, self.random_factor);
      let base = calculate_delay(prev_count, MIN_BACKOFF, MAX_BACKOFF, 0.0);
      assert!(expected > base, "seeded jitter must add a positive delay");
      seed_calculate_delay(JITTER_SEED);
      self.last_base_delay = base;
      self.last_scheduled_delay = expected;
      child.tell(message, self.system.dead_letters());
      self.system.run_until_idle();
    } else {
      let base = calculate_delay(prev_count, MIN_BACKOFF, MAX_BACKOFF, 0.0);
      self.last_base_delay = base;
      self.last_scheduled_delay = base;
      child.tell(message, self.system.dead_letters());
      self.system.run_until_idle();
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "childStops" => self.stop_child(Message::new(PoisonPill)),
      | "childFailsRestart" => self.stop_child(Message::new("boom")),
      | "fireStartChild" => {
        if self.random_factor > 0.0 {
          advance(&mut self.system, &self.clock, self.last_base_delay);
          assert!(
            current_child(&mut self.system, &self.supervisor).is_none(),
            "seeded jitter must keep child stopped at base delay"
          );
          let jitter_remainder = self.last_scheduled_delay.saturating_sub(self.last_base_delay);
          advance(&mut self.system, &self.clock, jitter_remainder + TICK);
        } else {
          advance(&mut self.system, &self.clock, self.last_scheduled_delay + TICK);
        }
      },
      | "fireResetRestartCount" => {
        advance(&mut self.system, &self.clock, MIN_BACKOFF + TICK);
        assert!(
          restart_count(&mut self.system, &self.supervisor) > 0,
          "with_auto_reset must not reset before configured reset_backoff"
        );
        advance(&mut self.system, &self.clock, (AUTO_RESET_BACKOFF - MIN_BACKOFF) + TICK);
      },
      | "manualReset" => {
        self.supervisor.tell(BackoffSupervisor::reset(), self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "sendFinalStop" => {
        self.supervisor.tell("stop", self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "sendUserMessage" => {
        let fut = self.supervisor.ask("ping");
        self.system.run_until_idle();
        let reply = *fut
          .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
          .downcast_ref::<&'static str>()
          .unwrap();
        self.last_reply = reply.to_string();
      },
      | "childSendsToParent" => {
        *self.recorded_parent_msg.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.supervisor.tell("notify_parent", self.system.dead_letters());
        self.system.run_until_idle();
        let recorded = self.recorded_parent_msg.lock().unwrap_or_else(|e| e.into_inner()).take().unwrap_or("none");
        self.last_reply = recorded.to_string();
      },
      | other => panic!("unknown action {other}"),
    }
  }

  fn observe(&mut self) -> Observed {
    let supervisor_alive = !self.system.is_actor_terminated(&self.supervisor);
    let (child_alive, restart_count) = if supervisor_alive {
      (
        current_child(&mut self.system, &self.supervisor).is_some(),
        Some(restart_count(&mut self.system, &self.supervisor)),
      )
    } else {
      (false, None)
    };
    Observed {
      supervisor_alive,
      child_alive,
      child_gen: self.starts.load(Ordering::SeqCst),
      restart_count,
      last_reply: self.last_reply.clone(),
    }
  }
}

fn replay(rows: Vec<Row>) -> Result<(), Departure> {
  let mut world = World::new(&Config::parse(&rows[0].action));
  for (index, row) in rows.into_iter().enumerate() {
    if index > 0 {
      world.apply(&row.action);
    }
    let observed = world.observe();
    let expected = Observed::expected(&row);
    if observed != expected {
      return Err(Box::new((index, row.action, expected, observed)));
    }
  }
  Ok(())
}

#[test]
fn backoff_supervisor_replays_the_runs() {
  let runs = runs(include_str!("backoff_supervisor_traces.json"));
  assert_eq!(runs.len(), 13, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

struct MutantCase {
  name: &'static str,
  json: &'static str,
  index: usize,
  step: &'static str,
  mutant_state: Observed,
  actual_state: Observed,
}

fn mutant_cases() -> Vec<MutantCase> {
  vec![
    MutantCase {
      name: "stop_limit_off_by_one",
      json: include_str!("backoff_supervisor_stop_limit_off_by_one_traces.json"),
      index: 5,
      step: "childStops",
      mutant_state: Observed::new(true, false, 3, Some(3), "none"),
      actual_state: Observed::new(false, false, 3, None, "none"),
    },
    MutantCase {
      name: "reset_keeps_count",
      json: include_str!("backoff_supervisor_reset_keeps_count_traces.json"),
      index: 3,
      step: "manualReset",
      mutant_state: Observed::new(true, true, 2, Some(1), "none"),
      actual_state: Observed::new(true, true, 2, Some(0), "none"),
    },
    MutantCase {
      name: "stopped_answers_as_child",
      json: include_str!("backoff_supervisor_stopped_answers_as_child_traces.json"),
      index: 2,
      step: "sendUserMessage",
      mutant_state: Observed::new(true, false, 1, Some(1), "child"),
      actual_state: Observed::new(true, false, 1, Some(1), "stopped_reply"),
    },
    MutantCase {
      name: "failure_limit_off_by_one",
      json: include_str!("backoff_supervisor_failure_limit_off_by_one_traces.json"),
      index: 5,
      step: "childFailsRestart",
      mutant_state: Observed::new(true, false, 3, Some(3), "none"),
      actual_state: Observed::new(false, false, 3, None, "none"),
    },
    MutantCase {
      name: "handler_while_stopped_ignored",
      json: include_str!("backoff_supervisor_handler_while_stopped_ignored_traces.json"),
      index: 3,
      step: "sendUserMessage",
      mutant_state: Observed::new(true, false, 1, Some(1), "stopped_reply"),
      actual_state: Observed::new(true, false, 1, Some(1), "handler_reply"),
    },
    MutantCase {
      name: "on_failure_stopping_restarts",
      json: include_str!("backoff_supervisor_on_failure_stopping_restarts_traces.json"),
      index: 1,
      step: "childFailsRestart",
      mutant_state: Observed::new(true, false, 1, Some(1), "none"),
      actual_state: Observed::new(false, false, 1, None, "none"),
    },
    MutantCase {
      name: "resume_strategy_stops_child",
      json: include_str!("backoff_supervisor_resume_strategy_stops_child_traces.json"),
      index: 1,
      step: "childFailsRestart",
      mutant_state: Observed::new(true, false, 1, Some(0), "none"),
      actual_state: Observed::new(true, true, 1, Some(0), "none"),
    },
    MutantCase {
      name: "child_parent_forward_wrong",
      json: include_str!("backoff_supervisor_child_parent_forward_wrong_traces.json"),
      index: 1,
      step: "childSendsToParent",
      mutant_state: Observed::new(true, true, 1, Some(0), "child"),
      actual_state: Observed::new(true, true, 1, Some(0), "parent_from_supervisor"),
    },
    MutantCase {
      name: "auto_reset_keeps_count",
      json: include_str!("backoff_supervisor_auto_reset_keeps_count_traces.json"),
      index: 5,
      step: "fireResetRestartCount",
      mutant_state: Observed::new(true, true, 2, Some(1), "child"),
      actual_state: Observed::new(true, true, 2, Some(0), "child"),
    },
    MutantCase {
      name: "strategy_limit_off_by_one",
      json: include_str!("backoff_supervisor_strategy_limit_off_by_one_traces.json"),
      index: 3,
      step: "childFailsRestart",
      mutant_state: Observed::new(true, true, 4, Some(0), "none"),
      actual_state: Observed::new(true, false, 3, Some(1), "none"),
    },
  ]
}

#[test]
fn backoff_supervisor_rejects_each_mutant() {
  for case in mutant_cases() {
    let runs = runs(case.json);
    assert!(!runs.is_empty(), "{}: the fixture holds runs of the mutant", case.name);
    for (run, rows) in runs {
      let Err(departure) = replay(rows) else {
        panic!("{} {run}: the system follows the mutant", case.name);
      };
      let (index, action, expected, observed) = *departure;
      assert_eq!(index, case.index, "{} {run}: first diverging step index", case.name);
      assert_eq!(action, case.step, "{} {run}: first diverging action", case.name);
      assert_eq!(expected, case.mutant_state, "{} {run}: mutant expected Observed state", case.name);
      assert_eq!(observed, case.actual_state, "{} {run}: production actual Observed state", case.name);
    }
  }
}

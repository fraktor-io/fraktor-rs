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

//! Replays the runs of `crates/fraktor-actor/specs/backoff_supervisor.qnt`
//! step by step against the real `BackoffSupervisor` (`on_stop` and
//! `on_failure`). The fixtures are written by
//! `scripts/quint_run_fixtures.py backoff_supervisor`.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, SchedulerSettings};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{
  calculate_delay, BackoffOpts, BackoffSupervisor, CurrentChild, GetCurrentChild, GetRestartCount, Reset, RestartCount,
};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);
const MIN_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(3);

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
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

/// The supervisor's settings, read from the run's `initConfig(mode, resetMode, maxRetries)`.
struct Config {
  mode: String,
  reset_mode: String,
  max_retries: i32,
}

impl Config {
  fn parse(action: &str) -> Self {
    let inner = action
      .strip_prefix("initConfig(")
      .and_then(|rest| rest.strip_suffix(')'))
      .unwrap_or_else(|| panic!("`{action}` is not initConfig(...)"));
    let arguments: Vec<&str> = inner.split(", ").map(|argument| argument.trim_matches('"')).collect();
    let [mode, reset_mode, max_retries] = arguments.as_slice() else {
      panic!("`{action}` does not take three arguments");
    };
    Self {
      mode: (*mode).to_string(),
      reset_mode: (*reset_mode).to_string(),
      max_retries: max_retries.parse().unwrap_or_else(|_| panic!("`{action}`: maxRetries is not a number")),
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
      }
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
  let fut = supervisor.ask(GetCurrentChild);
  system.run_until_idle();
  fut
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<CurrentChild>()
    .unwrap()
    .actor_ref()
    .cloned()
}

fn restart_count(system: &mut ActorSystem, supervisor: &ActorRef) -> u32 {
  let fut = supervisor.ask(GetRestartCount);
  system.run_until_idle();
  fut
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<RestartCount>()
    .unwrap()
    .count()
}

fn build_supervisor(system: &mut ActorSystem, config: &Config, starts: Arc<AtomicUsize>) -> ActorRef {
  let child_props = Props::new(move || MbtChild { starts: Arc::clone(&starts) });
  let props = if config.mode == "on_stop" {
    let mut opts = BackoffOpts::on_stop(child_props, "c1", MIN_BACKOFF, MAX_BACKOFF, 0.0)
      .with_max_nr_of_retries(config.max_retries)
      .with_reply_while_stopped("stopped_reply")
      .with_final_stop_message(|msg| msg.downcast_ref::<&'static str>() == Some(&"stop"));
    if config.reset_mode == "manual" {
      opts = opts.with_manual_reset();
    }
    BackoffSupervisor::props(opts)
  } else {
    let mut opts = BackoffOpts::on_failure(child_props, "c1", MIN_BACKOFF, MAX_BACKOFF, 0.0)
      .with_max_nr_of_retries(config.max_retries)
      .with_reply_while_stopped("stopped_reply");
    if config.reset_mode == "manual" {
      opts = opts.with_manual_reset();
    }
    BackoffSupervisor::props(opts)
  };
  let supervisor = system.actor_of(props);
  system.run_until_idle();
  supervisor
}

/// The supervisor under replay with what the replay needs between steps.
struct World {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  supervisor: ActorRef,
  starts: Arc<AtomicUsize>,
  last_reply: String,
  last_scheduled_delay: Duration,
}

impl World {
  fn new(config: &Config) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "BackoffSupervisorMbt",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let clock = Arc::new(ManualClock::new());
    system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    let starts = Arc::new(AtomicUsize::new(0));
    let supervisor = build_supervisor(&mut system, config, Arc::clone(&starts));
    Self { system, clock, supervisor, starts, last_reply: String::from("none"), last_scheduled_delay: MIN_BACKOFF }
  }

  fn stop_child(&mut self, message: Message) {
    let child = current_child(&mut self.system, &self.supervisor).expect("child must be alive");
    let prev_count = restart_count(&mut self.system, &self.supervisor);
    self.last_scheduled_delay = calculate_delay(prev_count, MIN_BACKOFF, MAX_BACKOFF, 0.0);
    child.tell(message, self.system.dead_letters());
    self.system.run_until_idle();
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "childStops" => self.stop_child(Message::new(PoisonPill)),
      | "childFailsRestart" => self.stop_child(Message::new("boom")),
      | "fireStartChild" => advance(&mut self.system, &self.clock, self.last_scheduled_delay + TICK),
      | "fireResetRestartCount" => advance(&mut self.system, &self.clock, MIN_BACKOFF + TICK),
      | "manualReset" => {
        self.supervisor.tell(Reset, self.system.dead_letters());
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
  assert_eq!(runs.len(), 7, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn backoff_supervisor_rejects_each_mutant() {
  // Each broken rule with the step at which it departs from the system.
  for (mutant, json, index, step) in [
    ("stop_limit_off_by_one", include_str!("backoff_supervisor_stop_limit_off_by_one_traces.json"), 5, "childStops"),
    ("reset_keeps_count", include_str!("backoff_supervisor_reset_keeps_count_traces.json"), 3, "manualReset"),
    (
      "stopped_answers_as_child",
      include_str!("backoff_supervisor_stopped_answers_as_child_traces.json"),
      2,
      "sendUserMessage",
    ),
    (
      "failure_limit_off_by_one",
      include_str!("backoff_supervisor_failure_limit_off_by_one_traces.json"),
      5,
      "childFailsRestart",
    ),
  ] {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      match replay(rows) {
        | Err(departure) if departure.0 == index && departure.1 == step => {},
        | Err(departure) => panic!("{mutant} {run}: departs elsewhere: {departure:?}"),
        | Ok(()) => panic!("{mutant} {run}: the system follows the mutant"),
      }
    }
  }
}

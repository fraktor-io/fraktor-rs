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

//! Replay stage timer deadlines, generation changes and callbacks on a live interpreter.

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  error::StreamError,
  interpreter::GraphInterpreter,
  stage::{StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_run_mutants, replay_cached_runs, replay_mbt};

const SPEC: &str = "specs/interface/stage_timer_cadence_contract.qnt";
const KEY: TimerKey = TimerKey::new(7);
const PERIOD: Duration = Duration::from_nanos(2);

const POSITIVE_RUNS: &[(&str, usize)] = &[
  ("onceFiresOnceTest", 6),
  ("fixedDelayDriftsOnLateFireTest", 5),
  ("fixedRateCatchesUpOnLateFireTest", 5),
  ("fixedRateCancelStopsRepeatsTest", 7),
  ("rescheduleReplacesFixedRateWithOnceTest", 7),
  ("staleInFlightFiringDroppedTest", 6),
  ("zeroRateRejectedTest", 7),
  ("zeroDelayRejectedTest", 7),
];

const MUTANT_RUNS: &[(&str, &str)] = &[
  ("mutantClampZeroDelayTest", "step 1 BugClampZeroDelay.activeGen: expected 1, got 0"),
  ("mutantClampZeroRateTest", "step 1 BugClampZeroRate.activeGen: expected 1, got 0"),
  ("mutantRateTest", "step 3 BugFixedRateUsesNow.nextDeadline: expected 7, got 4"),
  ("mutantDelayTest", "step 3 BugFixedDelayUsesDeadline.nextDeadline: expected 4, got 7"),
  ("mutantDeactivateTest", "step 3 BugFixedRateDeactivatesOnFire.activeGen: expected 0, got 1"),
  ("mutantReplaceTest", "step 3 BugRescheduleKeepsOldDeadline.activeGen: expected 1, got 2"),
];

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Registration {
  #[default]
  NoTimer,
  OnceMode,
  FixedDelayMode,
  FixedRateMode,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  clock: i64,
  mode: Registration,
  generation: u64,
  active_gen: u64,
  next_deadline: i64,
  interval: i64,
  invalid_period: bool,
  fires: usize,
  last_fired_at: i64,
  previous_mode: Registration,
  previous_deadline: i64,
  previous_fires: usize,
}

struct RecordingTimer {
  events: Arc<Mutex<Vec<i64>>>,
  timers: StageTimers,
}

impl TimerHandler for RecordingTimer {
  fn on_timer(&mut self, _: &mut StageContext<'_>, key: TimerKey) -> Result<(), StreamError> {
    assert_eq!(key, KEY, "delivered timer key");
    self.events.lock().unwrap().push(self.timers.now_nanos());
    Ok(())
  }
}

struct TimerDriver {
  clock: Arc<ManualClock>,
  registry: StageTimerRegistry,
  interpreter: GraphInterpreter,
  events: Arc<Mutex<Vec<i64>>>,
  state: Observation,
}

impl Default for TimerDriver {
  fn default() -> Self {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let handler = RecordingTimer { events: events.clone(), timers: registry.stage_timers(0) };
    let mut stage = StageLogic::new(vec![], vec![]);
    stage.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    registry.install(&mut stage, 0, Box::new(handler));
    let mut interpreter = GraphInterpreter::new(vec![stage], vec![]);
    interpreter.init();
    Self { clock, registry, interpreter, events, state: Observation::default() }
  }
}

impl TimerDriver {
  fn configure(&mut self, mode: Registration) {
    let timers = self.registry.stage_timers(0);
    if mode != Registration::NoTimer {
      self.events.lock().unwrap().clear();
      self.state.invalid_period = false;
    }
    match mode {
      | Registration::OnceMode => timers.schedule_once(KEY, PERIOD).expect("a timer without a period"),
      | Registration::FixedDelayMode => timers.schedule_with_fixed_delay(KEY, PERIOD, PERIOD).expect("positive delay"),
      | Registration::FixedRateMode => timers.schedule_at_fixed_rate(KEY, PERIOD, PERIOD).expect("positive period"),
      | Registration::NoTimer => timers.cancel(KEY),
    }
    self.state.mode = mode;
  }

  fn refresh(&mut self) {
    let slot = self.registry.slot(0, KEY).unwrap_or_default();
    self.state.clock = self.registry.clock().now_nanos();
    self.state.generation = slot.generation();
    self.state.active_gen = slot.active_generation();
    if !slot.is_active() {
      self.state.mode = Registration::NoTimer;
    }
    self.state.next_deadline = self.registry.next_deadline().unwrap_or_default();
    self.state.interval = SharedClock::nanos_of(PERIOD);
    let events = self.events.lock().unwrap();
    self.state.fires = events.len();
    self.state.last_fired_at = events.last().copied().unwrap_or_default();
  }
}

impl ReplayDriver for TimerDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {},
      | "ScheduleOnce" | "Reschedule" | "BugRescheduleKeepsOldDeadline" => self.configure(Registration::OnceMode),
      | "ScheduleFixedDelay" => self.configure(Registration::FixedDelayMode),
      | "ScheduleFixedRate" => self.configure(Registration::FixedRateMode),
      | "ScheduleZeroDelay" | "BugClampZeroDelay" => {
        let result = self.registry.stage_timers(0).schedule_with_fixed_delay(KEY, PERIOD, Duration::ZERO);
        self.state.invalid_period = matches!(result, Err(ScheduleError::InvalidPeriod(_)));
      },
      | "ScheduleZeroRate" | "BugClampZeroRate" => {
        let result = self.registry.stage_timers(0).schedule_at_fixed_rate(KEY, PERIOD, Duration::ZERO);
        self.state.invalid_period = matches!(result, Err(ScheduleError::InvalidPeriod(_)));
      },
      | "AdvanceClock" => self.clock.advance(Duration::from_nanos(5)),
      | "Cancel" => self.configure(Registration::NoTimer),
      | "FireDue" | "BugFixedRateUsesNow" | "BugFixedDelayUsesDeadline" | "BugFixedRateDeactivatesOnFire" => {
        self.state.previous_mode = self.state.mode;
        self.state.previous_deadline = self.state.next_deadline;
        self.state.previous_fires = self.state.fires;
        self.registry.fire_due(&mut self.interpreter, 1);
      },
      | "ReplaceInFlight" => {
        let old = self.registry.take_due().pop().expect("due fixed-rate firing");
        self.configure(Registration::OnceMode);
        self.registry.deliver(old, &mut self.interpreter, 1);
      },
      | other => panic!("unknown timer step {other}"),
    }
    self.refresh();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.state.clone())
  }
}

impl Driver for TimerDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<TimerDriver> for Observation {
  fn from_driver(driver: &TimerDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_timer_cadence_replays_all_runs() {
  replay_mbt(SPEC, POSITIVE_RUNS, TimerDriver::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn stage_timer_cadence_follows_the_cached_runs() {
  replay_cached_runs("stage_timer_cadence_contract", POSITIVE_RUNS, TimerDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_timer_cadence_rejects_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANT_RUNS, TimerDriver::default);
}

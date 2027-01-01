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

//! Replays `crates/actor/kernel/specs/boundary/scheduled_clock_boundary.qnt` on a real
//! [`ScheduledClock`]. The walk moves the real clock and runs the update that the scheduler
//! was given.
//!
//! An update runs on a thread of its own. It stops when it has read both times and goes on as
//! the walk says, so a call can come before it stores its time.
//!
//! | spec | the walk |
//! |---|---|
//! | `tick` | the real clock goes on |
//! | `currentTime` | calls `current_time` |
//! | `startUpdate` | runs the task of the scheduler up to its stop |
//! | `finishUpdate`, `repeatUpdate` | lets the task go on, to its end or to the next stop |

use alloc::format;
use alloc::string::{String, ToString};
use core::time::Duration;
use std::io;
use std::sync::{mpsc, Mutex, PoisonError};
use std::thread;

use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::super::ScheduledClock;
use crate::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, NotCancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_all_rejected, dilated, pick_i64, rejected_as_named};
use crate::kernel::timing::clock::Clock as _;

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/scheduled_clock_boundary.qnt";
const SEED: &str = "0x5c10c4";
const SAMPLES: usize = 100;
const STEPS: usize = 14;
/// The time at which a walk starts. The greatest `i64` comes two nanoseconds later.
const START: i64 = i64::MAX - 2;
/// `MAX_INCREMENT` of the model is what is left of it.
const INTERVAL: Duration = Duration::from_nanos(100_003);
/// How long an update gets to come to its next stop. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(30);

/// Whether an update runs, and the times that it has read.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Update {
  NotRunning,
  Reading { seen: i64, now: i64 },
}

/// `State` of the model without its ghosts.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  real_time: i64,
  time: i64,
  updated_time: i64,
  reached: bool,
  update: Update,
  returned: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Observed,
}

/// The real clock. An update that has read it waits until the walk lets it go on.
struct SteppedClock {
  now: Mutex<i64>,
  walk: thread::ThreadId,
  stops: Mutex<mpsc::Sender<Option<i64>>>,
  goes: Mutex<mpsc::Receiver<()>>,
}

impl Clock for SteppedClock {
  fn monotonic(&self) -> Duration {
    let now = *self.now.lock().unwrap_or_else(PoisonError::into_inner);
    if thread::current().id() != self.walk {
      match self.stops.lock().unwrap().send(Some(now)) {
        | Ok(()) | Err(_) => {},
      }
      match self.goes.lock().unwrap().recv() {
        | Ok(()) | Err(_) => {},
      }
    }
    Duration::from_nanos(now as u64)
  }
}

/// Keeps the task it is given.
#[derive(Default)]
struct Kept(Mutex<Option<Arc<dyn SchedulerTask>>>);

impl Scheduler for Kept {
  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    assert_eq!((initial_delay, delay), (INTERVAL, INTERVAL));
    *self.0.lock().unwrap() = Some(task);
    Ok(Arc::new(NotCancellable::new()))
  }

  fn schedule_once(
    &self,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    panic!("ScheduledClock called schedule_once instead of schedule_with_fixed_delay")
  }

  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    panic!("ScheduledClock called schedule_at_fixed_rate instead of schedule_with_fixed_delay")
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

struct Walk {
  clock: ScheduledClock,
  real: Arc<SteppedClock>,
  task: Arc<dyn SchedulerTask>,
  stops: mpsc::Receiver<Option<i64>>,
  /// Tells of the end of an update.
  ended: mpsc::Sender<Option<i64>>,
  goes: mpsc::Sender<()>,
  update: Update,
  returned: i64,
}

impl Walk {
  fn new() -> Self {
    let ((ended, stops), (goes, received)) = (mpsc::channel(), mpsc::channel());
    let real = Arc::new(SteppedClock {
      now: Mutex::new(START),
      walk: thread::current().id(),
      stops: Mutex::new(ended.clone()),
      goes: Mutex::new(received),
    });
    let scheduler = Kept::default();
    let given = Arc::clone(&real) as Arc<dyn Clock>;
    let clock = ScheduledClock::new(INTERVAL, &scheduler, Arc::new(InlineTaskExecutor::new()), given)
      .expect("the scheduler takes the update");
    let task = scheduler.0.into_inner().unwrap().expect("the clock schedules its update");
    Self { clock, real, task, stops, ended, goes, update: Update::NotRunning, returned: 0 }
  }

  /// The time as the model counts it.
  fn since_start(time: i64) -> i64 {
    time.wrapping_sub(START)
  }

  fn time(&self) -> i64 {
    Self::since_start(self.clock.state.time())
  }

  fn start_update(&mut self) -> MbtResult {
    let (task, ended) = (Arc::clone(&self.task), self.ended.clone());
    thread::spawn(move || {
      task.run();
      match ended.send(None) {
        | Ok(()) | Err(_) => {},
      }
    });
    self.wait_for_update()
  }

  /// Waits until the update stops or ends. Nobody changes the time meanwhile.
  fn wait_for_update(&mut self) -> MbtResult {
    self.update = match self.stops.recv_timeout(dilated(HUNG))? {
      | Some(now) => Update::Reading { seen: self.time(), now: Self::since_start(now) },
      | None => Update::NotRunning,
    };
    Ok(())
  }

  fn go_on(&mut self) -> MbtResult {
    if self.update == Update::NotRunning {
      return Err(io::Error::other("no update runs").into());
    }
    self.goes.send(())?;
    self.wait_for_update()
  }

  fn observed(&self) -> Observed {
    let state = &self.clock.state;
    Observed {
      real_time: Self::since_start(*self.real.now.lock().unwrap()),
      time: self.time(),
      updated_time: Self::since_start(state.updated_time()),
      reached: state.is_increment_reached(),
      update: self.update,
      returned: self.returned,
    }
  }
}

#[derive(Default)]
struct ClockDriver(Option<Walk>);

impl State<ClockDriver> for Seen {
  fn from_driver(driver: &ClockDriver) -> MbtResult<Self> {
    let walk = driver.0.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    Ok(Self { state: walk.observed() })
  }
}

impl ReplayDriver for ClockDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if action == "init" {
      self.0 = Some(Walk::new());
      return Ok(());
    }
    let walk = self.0.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    match action {
      | "tick" => {
        let nanos = pick_i64(step, "nanos")?;
        let mut now = walk.real.now.lock().unwrap();
        *now = now.wrapping_add(nanos);
      },
      | "currentTime" | "mutantCountsPastTheLimit" => {
        walk.returned = Walk::since_start(walk.clock.current_time());
      },
      | "startUpdate" => walk.start_update()?,
      | "finishUpdate"
      | "repeatUpdate"
      | "mutantTimeGoesBack"
      | "mutantUpdateLosesACall"
      | "mutantLimitOutlivesTheUpdate" => walk.go_on()?,
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ClockDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay<D>(step: &str, driver: D, mode: ReplayMode) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: format!("scheduled_clock {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(String::from("scheduled_clock_boundary")),
      init: Some(String::from("init")),
      step: Some(step.to_string()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let outcome = replay("step", ClockDriver::default(), mode);
  assert!(outcome.is_ok(), "the clock leaves the model: {:#}", outcome.unwrap_err());
}

/// Whether the clock differs from the model as `corrected` turns the state of the mutant into its own,
/// and so in nothing else.
fn differs_by(model: &Seen, clock: &Seen, corrected: impl FnOnce(&mut Observed)) -> bool {
  let mut state = model.state.clone();
  corrected(&mut state);
  model != clock && state == clock.state
}

type Differs = fn(&Seen, &Seen) -> bool;

/// The broken versions of the model, each with what the clock does instead at that action.
const MUTANTS: [(&str, Differs); 4] = [
  ("TimeGoesBack", |model, clock| {
    let kept = clock.state.time;
    kept > model.state.time && differs_by(model, clock, |state| (state.time, state.updated_time) = (kept, kept))
  }),
  ("UpdateLosesACall", |model, clock| {
    let (time, now) = (clock.state.time, clock.state.real_time);
    let (updated_time, reached) = (clock.state.updated_time, clock.state.reached);
    time > model.state.time
      && differs_by(model, clock, |state| {
        (state.time, state.updated_time, state.reached) = (time, updated_time, reached);
        state.update = Update::Reading { seen: time, now };
      })
  }),
  ("CountsPastTheLimit", |model, clock| {
    differs_by(model, clock, |state| (state.time, state.returned) = (state.time - 1, state.returned - 1))
  }),
  ("LimitOutlivesTheUpdate", |model, clock| differs_by(model, clock, |state| state.reached = false)),
];

fn rejects_each_mutant(mode: ReplayMode) {
  assert_all_rejected(MUTANTS.map(|(mutant, differs)| {
    let action = format!("mutant{mutant}");
    rejected_as_named(mutant, ClockDriver::default(), Some(&action), differs, |driver| {
      replay(&format!("mutantStep{mutant}"), driver, mode)
    })
  }));
}

#[test]
fn a_scheduled_clock_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn a_scheduled_clock_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_scheduled_clock_matches_the_model() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_scheduled_clock_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays `../kernel/specs/interface/clock_extension_contract.qnt` against the clock
//! extension of a real `ActorSystem` (#3569).
//!
//! The walk moves the real clock by hand and drives the system, which has no threads. So the
//! scheduler of the system runs the updates of the clock, on its default dispatcher, while the
//! walk drives it. Which clock the system has is read from the clock itself: only one that
//! reads the real time follows when the real clock moves and nobody drives the system.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{ExtensionError, ExtensionId};
use fraktor_actor_kernel::kernel::actor::scheduler::clock::{ClockExtension, ClockExtensionId, ScheduledClockInterval};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::timing::clock::Clock;
use fraktor_actor_port::Clock as RealTime;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/clock_extension_contract.qnt";
const SEED: &str = "0x3569";
const SAMPLES: usize = 50;
const STEPS: usize = 12;

const SHORT_TIME: Duration = Duration::from_micros(100);
const LONG_TIME: Duration = Duration::from_secs(3);
const WINDOW: Duration = Duration::from_millis(5);

/// The real clock, which the walk moves.
#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl HandClock {
  fn set(&self, time: Duration) {
    *self.0.lock().expect("clock") = time;
  }
}

impl RealTime for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().expect("clock")
  }
}

/// A platform that has a queue and nothing else.
#[derive(Default)]
struct ThreadlessBoundary(ChannelBoundary);

impl ShardBoundary for ThreadlessBoundary {
  fn close(&self) {
    self.0.close();
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum System {
  NotStarted,
  Running,
  Terminated,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Extension {
  NotAsked,
  NanoClock,
  ScheduledClock,
  Failed,
}

/// The fields of `State` in the model that a user of the system can see. `interval` is what the
/// walk chose, and `sinceUpdate` only says when the next update is due.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  system: System,
  extension: Extension,
  real_time: i64,
  time: i64,
  returned: i64,
  shared: bool,
}

#[derive(Clone, Debug, Deserialize)]
struct Observed {
  state: Seen,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let state = &self.state;
    // Without a clock nobody sees its time.
    let time = match state.extension {
      | Extension::NanoClock | Extension::ScheduledClock => state.time.to_string(),
      | Extension::NotAsked | Extension::Failed => String::from("no clock"),
    };
    vec![
      ("system", format!("{:?}", state.system)),
      ("extension", format!("{:?}", state.extension)),
      ("realTime", state.real_time.to_string()),
      ("time", time),
      ("returned", state.returned.to_string()),
      ("shared", state.shared.to_string()),
    ]
  }
}

struct Bench {
  real_time: Arc<HandClock>,
  system: ActorSystem,
  terminated: bool,
  first: Option<Result<Arc<ClockExtension>, ExtensionError>>,
  lookups: usize,
  returned: i64,
  shared: bool,
}

impl Bench {
  fn start(interval: Option<ScheduledClockInterval>) -> Self {
    let real_time = Arc::<HandClock>::default();
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::<HandClock>::clone(&real_time)));
    let setup = match interval {
      | Some(interval) => setup.with_setup(interval),
      | None => setup,
    };
    let system = ActorSystem::with_setup("ClockExtensionMbt", Arc::<ThreadlessBoundary>::default(), setup);
    Self { real_time, system, terminated: false, first: None, lookups: 0, returned: 0, shared: true }
  }

  /// Asks as the owner of the system does and as an actor does, by turns.
  fn look_up(&mut self) {
    self.lookups += 1;
    let found = if self.lookups.is_multiple_of(2) {
      ClockExtension::get(&self.system.downgrade())
    } else {
      ClockExtensionId.get(&mut self.system)
    };
    let same = match (&self.first, &found) {
      | (None, _) => true,
      | (Some(Ok(first)), Ok(found)) => Arc::ptr_eq(first, found),
      | (Some(Err(first)), Err(found)) => first == found,
      | _ => false,
    };
    self.shared &= same;
    self.first.get_or_insert(found);
  }

  fn clock(&self) -> QuintResult<&ClockExtension> {
    match &self.first {
      | Some(Ok(clock)) => Ok(clock),
      | _ => Err(io::Error::other("nobody has a clock").into()),
    }
  }

  fn pass_time(&mut self, time: Duration) {
    self.real_time.set(self.real_time.monotonic() + time);
    self.system.run_until_idle();
  }

  fn terminate(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
    self.terminated = self.system.is_terminated();
  }

  /// Returns whether `clock` follows the real clock while nobody drives the system.
  fn reads_the_real_time(&self, clock: &ClockExtension) -> bool {
    let (now, before) = (self.real_time.monotonic(), clock.earlier_time(Duration::ZERO));
    self.real_time.set(now + Duration::from_nanos(1));
    let after = clock.earlier_time(Duration::ZERO);
    self.real_time.set(now);
    after != before
  }

  fn seen(&self) -> Seen {
    let (extension, time) = match &self.first {
      | None => (Extension::NotAsked, 0),
      | Some(Err(_)) => (Extension::Failed, 0),
      | Some(Ok(clock)) => {
        let extension = if self.reads_the_real_time(clock) { Extension::NanoClock } else { Extension::ScheduledClock };
        (extension, clock.earlier_time(Duration::ZERO))
      },
    };
    Seen {
      system: if self.terminated { System::Terminated } else { System::Running },
      extension,
      real_time: self.real_time.monotonic().as_nanos() as i64,
      time,
      returned: self.returned,
      shared: self.shared,
    }
  }
}

impl Drop for Bench {
  fn drop(&mut self) {
    if !self.terminated {
      self.terminate();
    }
  }
}

struct ClockDriver {
  trail: Rc<RefCell<Trail>>,
  bench: Option<Bench>,
}

impl ClockDriver {
  fn bench(&mut self) -> QuintResult<&mut Bench> {
    Ok(self.bench.as_mut().ok_or_else(|| io::Error::other("no system runs"))?)
  }
}

/// The interval that the walk chose.
fn picked_interval(step: &dyn StepView) -> QuintResult<ScheduledClockInterval> {
  let value = step.nondet_pick("interval").ok_or_else(|| io::Error::other("the step picks no `interval`"))?;
  Ok(ScheduledClockInterval::new(Duration::from_nanos(u64::deserialize(value.clone())?)))
}

impl State<ClockDriver> for Compared<Observed> {
  fn from_driver(driver: &ClockDriver) -> QuintResult<Self> {
    let nothing = Seen {
      system: System::NotStarted,
      extension: Extension::NotAsked,
      real_time: 0,
      time: 0,
      returned: 0,
      shared: true,
    };
    let state = driver.bench.as_ref().map_or(nothing, Bench::seen);
    Ok(Self::observed(Observed { state }, &driver.trail))
  }
}

impl ReplayDriver for ClockDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.bench = None,
      | "start" => self.bench = Some(Bench::start(Some(picked_interval(step)?))),
      | "startWithDefault" => self.bench = Some(Bench::start(None)),
      | "lookUp"
      | "mutantShortIntervalIsScheduled"
      | "mutantMillisecondIsTooShort"
      | "mutantDefaultReadsTheRealTime"
      | "mutantSecondLookUpMakesAClock"
      | "mutantLateLookUpSucceeds" => self.bench()?.look_up(),
      | "readTime" => {
        let bench = self.bench()?;
        bench.returned = bench.clock()?.current_time();
      },
      | "readEarlierTime" | "mutantEarlierTimeCounts" => {
        let bench = self.bench()?;
        bench.returned = bench.clock()?.earlier_time(WINDOW);
      },
      | "passShortTime" => self.bench()?.pass_time(SHORT_TIME),
      | "passLongTime" | "mutantNoUpdateComes" | "mutantUpdatesOutliveTheSystem" => {
        self.bench()?.pass_time(LONG_TIME);
      },
      | "terminate" => self.bench()?.terminate(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ClockDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("clock_extension_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = ClockDriver { trail: Rc::clone(&trail), bench: None };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (steps, differences) = replay("step", mode);
  assert!(steps > SAMPLES, "the walks take steps");
  assert_eq!(differences, Differences::new(), "the clock follows the model");
}

/// The fields whose values depend on how far a walk has come. Each of their differences is
/// reduced to what the system shows less what the model shows.
const TIMES: [&str; 2] = ["time", "returned"];

/// What is left of `differences` when the times are compared by their distance.
fn by_distance(differences: Differences) -> Differences {
  let distance = |(field, model, system): (&'static str, String, String)| {
    let times = model.parse::<i64>().ok().zip(system.parse::<i64>().ok()).filter(|_| TIMES.contains(&field));
    match times {
      | Some((model, system)) => (field, String::from("0"), (system - model).to_string()),
      | None => (field, model, system),
    }
  };
  differences.into_iter().map(|(action, fields)| (action, fields.into_iter().map(distance).collect())).collect()
}

/// Each broken model parts from the system at its own action, in the fields it changes.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let kind = |model, system| [("extension", model, system)];
  let mutants = [
    ("ShortIntervalIsScheduled", &kind("ScheduledClock", "NanoClock")[..]),
    ("MillisecondIsTooShort", &kind("NanoClock", "ScheduledClock")[..]),
    ("DefaultReadsTheRealTime", &kind("NanoClock", "ScheduledClock")[..]),
    ("SecondLookUpMakesAClock", &[("shared", "false", "true")][..]),
    ("EarlierTimeCounts", &[("time", "0", "-1"), ("returned", "0", "-1")][..]),
  ];
  for (mutant, found) in mutants {
    let action = format!("mutant{mutant}");
    let (_, differences) = replay(&format!("mutantStep{mutant}"), mode);
    assert_eq!(by_distance(differences), differences_after(&action, found), "{mutant}");
  }
}

/// The clock that was not updated stays behind, and the one that has no system is not updated.
/// How far depends on the calls before, so these name the action, the field, and the side that
/// is ahead.
fn assert_rejects_each_mutant_of_the_updates(mode: ReplayMode) {
  for (mutant, system_is_ahead) in [("NoUpdateComes", true), ("UpdatesOutliveTheSystem", false)] {
    let action = format!("mutant{mutant}");
    let (_, differences) = replay(&format!("mutantStep{mutant}"), mode);
    assert!(!differences.is_empty(), "{mutant} takes its action");
    for (found_after, fields) in by_distance(differences) {
      assert_eq!(found_after, action, "{mutant}");
      let ahead: Vec<_> = fields
        .iter()
        .map(|(field, _, distance)| (*field, distance.parse::<i64>().expect("a distance of two times") > 0))
        .collect();
      assert_eq!(ahead, [("time", system_is_ahead)], "{mutant}");
    }
  }
}

/// A late lookup gives no clock, so the time of the one in the model differs as well.
fn assert_rejects_the_mutant_of_a_late_look_up(mode: ReplayMode) {
  let (_, differences) = replay("mutantStepLateLookUpSucceeds", mode);
  assert!(!differences.is_empty(), "the mutant takes its action");
  for (found_after, fields) in differences {
    assert_eq!(found_after, "mutantLateLookUpSucceeds");
    let found: Vec<_> = fields.iter().map(|(field, _, system)| (*field, system.as_str())).collect();
    assert_eq!(found, [("extension", "Failed"), ("time", "no clock")]);
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clock_extension_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clock_extension_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
  assert_rejects_each_mutant_of_the_updates(mode_of_the_run());
  assert_rejects_the_mutant_of_a_late_look_up(mode_of_the_run());
}

#[test]
fn clock_extension_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn clock_extension_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
  assert_rejects_each_mutant_of_the_updates(ReplayMode::Cache);
  assert_rejects_the_mutant_of_a_late_look_up(ReplayMode::Cache);
}

// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/remote_failure_detector_registry_contract.qnt` on
//! `DefaultFailureDetectorRegistry` with `PhiAccrualFailureDetector`, and reads the warnings from the event
//! stream of an actor system.
//!
//! Where a call overlaps a heartbeat, the harness lets it run inside that heartbeat:
//!
//! - A heartbeat that warns lets the other one run from its warning, so after it read the state of the detector
//!   and before it replaces it. The compare-and-set then fails, and the heartbeat starts again.
//! - A first heartbeat lets the other call run while the new detector reads its clock, so inside the creation.
//!   Another first heartbeat is on a thread of its own, because it has to wait for the creation to end.
//! - A removal of the detector runs while the heartbeat reads the clock, so after it looked the detector up.
//!
//! Without a warning nothing of the caller runs between the two accesses to the state. The other heartbeat then
//! runs at the clock too. More threads are in `default_failure_detector_registry_test.rs`.

extern crate fraktor_remote_testkit;

mod support {
  mod serializing_system;
  mod test_time;
  mod warnings;

  pub(super) use serializing_system::start_system;
  pub(super) use test_time::TestTime;
  pub(super) use warnings::Warnings;
}

use std::{
  cell::RefCell,
  rc::Rc,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    mpsc::{sync_channel, RecvTimeoutError},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, logging::Warning},
  event::EventClass,
  message::Message,
};
use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
  DefaultFailureDetectorRegistry, FailureDetector,
};
use fraktor_remote_port::RemoteClockPort;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{de::Error, Deserialize, Deserializer, Serialize};
use serde_json::{to_value, Value};
use support::{start_system, TestTime, Warnings};

const SPEC: &str = "specs/interface/remote_failure_detector_registry_contract.qnt";
const SEED: &str = "0x2805";
/// Two thirds of the pause of 8 milliseconds, in whole milliseconds.
const WARNING_INTERVAL: u64 = 4;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Resource {
  First,
  Second,
}

impl Resource {
  fn other(self) -> Self {
    match self {
      | Self::First => Self::Second,
      | Self::Second => Self::First,
    }
  }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Monitoring {
  #[serde(deserialize_with = "integer")]
  oldest: u64,
  #[serde(deserialize_with = "integer")]
  latest: u64,
  #[serde(deserialize_with = "integer")]
  age: u64,
}

/// Reads an integer inside a variant, which serde gets from `quint-connect` as decimal text.
fn integer<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
  match Value::deserialize(deserializer)? {
    | Value::String(text) => text.parse().map_err(D::Error::custom),
    | value => value.as_u64().ok_or_else(|| D::Error::custom("no natural number")),
  }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Detector {
  Absent,
  Monitored { value: Monitoring },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Warned {
  address: Resource,
  interval: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  NotAsked,
  Available { value: bool },
  Monitoring { value: bool },
}

/// What the callers of the registry and the subscribers of the event stream see. The model also has the
/// intervals that the last call recorded, which show here as the end of a history.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Observation {
  first: Detector,
  second: Detector,
  warnings: Vec<Warned>,
  answer: Answer,
  #[serde(deserialize_with = "integer")]
  created: u64,
}

type Call = Box<dyn FnOnce() + Send>;

/// The call that overlaps the next heartbeat, until it runs.
#[derive(Clone, Default)]
struct Overlapping(Arc<Mutex<Option<Call>>>);

impl Overlapping {
  fn arm(&self, call: impl FnOnce() + Send + 'static) {
    let waiting = self.0.lock().expect("the call").replace(Box::new(call));
    assert!(waiting.is_none(), "one call at a time");
  }

  fn run(&self) {
    let call = self.0.lock().expect("the call").take();
    if let Some(call) = call {
      call();
    }
  }

  fn is_done(&self) -> bool {
    self.0.lock().expect("the call").is_none()
  }
}

/// A manual clock that runs one other call when it is read.
#[derive(Clone, Default)]
struct OverlapClock {
  millis: Arc<AtomicU64>,
  overlapping: Overlapping,
}

impl OverlapClock {
  fn now_ms(&self) -> u64 {
    self.millis.load(Ordering::SeqCst)
  }
}

impl RemoteClockPort for OverlapClock {
  fn now_nanos(&self) -> u64 {
    let now = self.now_ms() * 1_000_000;
    self.overlapping.run();
    now
  }
}

type PhiDetector = PhiAccrualFailureDetector<OverlapClock>;
type Factory = Box<dyn Fn() -> PhiDetector + Send + Sync>;
type Registry = DefaultFailureDetectorRegistry<Resource, Factory, PhiDetector>;

struct Harness {
  clock: OverlapClock,
  /// Runs one other call when a warning is published.
  at_warning: Overlapping,
  registry: Arc<Registry>,
  created: Arc<AtomicUsize>,
  warnings: Warnings,
  warned: Vec<Warned>,
  answer: Answer,
  _system: ActorSystem,
}

impl Harness {
  fn new() -> Self {
    let mut system = start_system();
    let warnings = Warnings::of(&mut system);
    let (clock, at_warning) = (OverlapClock::default(), Overlapping::default());
    let overlapping = at_warning.clone();
    let subscriber = system.function_ref("overlap", move |_, message: Message| {
      if message.is::<Warning>() {
        overlapping.run();
      }
    });
    assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<Warning>()));
    // The threshold of the model is two standard deviations above the mean.
    let settings = PhiAccrualSettings::default()
      .with_threshold(PhiDetector::phi_for(2, 0.0, 1.0))
      .and_then(|settings| settings.with_max_sample_size(2))
      .and_then(|settings| settings.with_min_std_deviation(Duration::from_millis(1)))
      .and_then(|settings| settings.with_first_heartbeat_estimate(Duration::from_millis(4)))
      .expect("valid settings")
      .with_acceptable_heartbeat_pause(Duration::from_millis(8));
    let (factory_clock, events) = (clock.clone(), system.event_stream());
    let created = Arc::new(AtomicUsize::new(0));
    let count = created.clone();
    let factory: Factory = Box::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
      let detector = PhiAccrualFailureDetector::new(settings, factory_clock.clone()).expect("valid settings");
      detector.with_event_stream(events.clone())
    });
    let registry = Arc::new(DefaultFailureDetectorRegistry::new(factory, |resource| format!("{resource:?}")));
    Self {
      clock,
      at_warning,
      registry,
      created,
      warnings,
      warned: Vec::new(),
      answer: Answer::NotAsked,
      _system: system,
    }
  }

  /// A heartbeat that the other call overlaps from `seam`.
  fn heartbeat_with(&self, seam: &Overlapping, resource: Resource, call: impl FnOnce(&Arc<Registry>) + Send + 'static) {
    let registry = Arc::clone(&self.registry);
    seam.arm(move || call(&registry));
    self.registry.heartbeat(resource);
    assert!(seam.is_done(), "the other call ran during the heartbeat");
  }

  fn overlap_heartbeats(&self, resource: Resource) {
    match self.detector(resource) {
      | Detector::Absent => self.overlap_first_heartbeats(resource),
      | Detector::Monitored { value } => {
        let warns = value.age >= WARNING_INTERVAL && self.registry.is_available(&resource);
        let seam = if warns { &self.at_warning } else { &self.clock.overlapping };
        self.heartbeat_with(seam, resource, move |registry| registry.heartbeat(resource));
      },
    }
  }

  fn overlap_first_heartbeats(&self, resource: Resource) {
    let second: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::default();
    let slot = Arc::clone(&second);
    self.heartbeat_with(&self.clock.overlapping, resource, move |registry| {
      let registry = Arc::clone(registry);
      let (done, is_done) = sync_channel(1);
      let thread = thread::spawn(move || {
        registry.heartbeat(resource);
        done.send(()).unwrap_or_default();
      });
      let early = is_done.recv_timeout(TestTime::dilated(Duration::from_millis(5)));
      assert_eq!(early, Err(RecvTimeoutError::Timeout), "the second heartbeat waits for the creation");
      *slot.lock().expect("the thread") = Some(thread);
    });
    let thread = second.lock().expect("the thread").take().expect("a second heartbeat");
    thread.join().expect("the second heartbeat");
  }

  fn apply(&mut self, step: &dyn StepView) -> QuintResult {
    let resource =
      || Resource::deserialize(step.nondet_pick("resource").expect("a resource").clone()).expect("a known resource");
    self.answer = Answer::NotAsked;
    self.created.store(0, Ordering::SeqCst);
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "Advance" => {
        let delta = u64::deserialize(step.nondet_pick("delta").expect("a delta").clone())?;
        self.clock.millis.fetch_add(delta, Ordering::SeqCst);
      },
      | "Heartbeat" => self.registry.heartbeat(resource()),
      | "HeartbeatsOverlap" => self.overlap_heartbeats(resource()),
      | "RemoveOverlapsHeartbeat" => {
        let resource = resource();
        self.heartbeat_with(&self.clock.overlapping, resource, move |registry| registry.remove(&resource));
      },
      | "RemoveOverlapsCreation" => {
        let resource = resource();
        self.heartbeat_with(&self.clock.overlapping, resource, move |registry| registry.remove(&resource.other()));
      },
      | "IsAvailable" => self.answer = Answer::Available { value: self.registry.is_available(&resource()) },
      | "IsMonitoring" => self.answer = Answer::Monitoring { value: self.registry.is_monitoring(&resource()) },
      | "Remove" => self.registry.remove(&resource()),
      | "Reset" => self.registry.reset(),
      | action => panic!("unknown action {action}"),
    }
    self.warned = self.warnings.take_named().into_iter().map(Self::warned).collect();
    Ok(())
  }

  fn warned((address, interval): (String, u64)) -> Warned {
    let address = match address.as_str() {
      | "First" => Resource::First,
      | "Second" => Resource::Second,
      | other => panic!("no resource is named {other}"),
    };
    Warned { address, interval }
  }

  fn detector(&self, resource: Resource) -> Detector {
    let Some(detector) = self.registry.detector(&resource) else { return Detector::Absent };
    assert!(detector.is_monitoring(), "a registered detector has a heartbeat");
    let history = detector.history();
    let intervals = history.intervals();
    let (oldest, latest) = (intervals[0], intervals[1]);
    let age = self.clock.now_ms() - detector.last_timestamp_ms().expect("a heartbeat");
    Detector::Monitored { value: Monitoring { oldest, latest, age } }
  }

  fn observe(&self) -> Observation {
    Observation {
      first: self.detector(Resource::First),
      second: self.detector(Resource::Second),
      warnings: self.warned.clone(),
      answer: self.answer.clone(),
      created: self.created.load(Ordering::SeqCst) as u64,
    }
  }
}

#[derive(Default, Debug)]
struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(transparent)]
struct Compared {
  state: Observation,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

impl PartialEq for Compared {
  /// The state of the model is on the left, the one of the implementation on the right.
  fn eq(&self, actual: &Self) -> bool {
    if self.state == actual.state {
      return true;
    }
    let (expected, observed) = (to_value(&self.state).unwrap(), to_value(&actual.state).unwrap());
    let (field, want) = expected.as_object().unwrap().iter().find(|(key, value)| observed[*key] != **value).unwrap();
    let mut progress = actual.progress.as_ref().expect("implementation state").borrow_mut();
    let message =
      format!("step {} {}.{field}: expected {want}, got {}", progress.steps - 1, progress.action, observed[field]);
    progress.difference.get_or_insert(message);
    false
  }
}

struct RegistryDriver {
  harness: Harness,
  progress: Rc<RefCell<Progress>>,
}

impl ReplayDriver for RegistryDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    step.action_taken().clone_into(&mut progress.action);
    self.harness.apply(step)
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    Ok(Compared { state: self.harness.observe(), progress: Some(self.progress.clone()) })
  }
}

impl State<RegistryDriver> for Compared {
  fn from_driver(driver: &RegistryDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RegistryDriver {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Hands a new driver to `replay` and returns the number of states, or the first field that differs.
fn judge(name: &str, replay: impl FnOnce(RegistryDriver) -> QuintResult) -> Result<usize, String> {
  let progress = Rc::new(RefCell::new(Progress::default()));
  let result = replay(RegistryDriver { harness: Harness::new(), progress: progress.clone() });
  let mut report = progress.borrow_mut();
  match (result, report.difference.take()) {
    | (Ok(()), None) => Ok(report.steps),
    | (Err(_), Some(difference)) => Err(difference),
    | (status, difference) => panic!("{name}: replay status {status:?}, difference {difference:?}"),
  }
}

fn replay(run: &str, mode: ReplayMode) -> Result<usize, String> {
  let config = TestRunner {
    test_name: run.into(),
    gen_config: TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  };
  judge(run, |driver| match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  })
}

fn replay_walks(mode: ReplayMode) -> Result<usize, String> {
  let config = TestRunner {
    test_name: "step".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(20),
      max_steps: Some(20),
      seed: SEED.into(),
    },
  };
  judge("step", |driver| match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  })
}

fn replay_runs(mode: ReplayMode) {
  for (run, states) in [
    ("intervalAtTwoThirdsOfThePauseWarnsTest", 6),
    ("firstHeartbeatAfterAFailureDoesNotWarnTest", 6),
    ("warningNamesItsResourceTest", 7),
    ("removedResourceStartsAgainTest", 11),
    ("resetForgetsEveryResourceTest", 6),
    ("overlappingFirstHeartbeatsShareADetectorTest", 2),
    ("overlappingHeartbeatsBothCountTest", 4),
    ("removalWinsOverAHeartbeatTest", 5),
    ("creationUndoesAnOverlappingRemovalTest", 5),
  ] {
    assert_eq!(replay(run, mode), Ok(states), "{run}");
  }
  let walked = replay_walks(mode).expect("every walk agrees");
  assert!(walked > 100, "20 walks have only {walked} states");
}

fn reject_mutants(mode: ReplayMode) {
  for (run, difference) in [
    (
      "mutantMissesTheExactIntervalTest",
      r#"step 3 Heartbeat.warnings: expected [], got [{"address":{"tag":"First"},"interval":4}]"#,
    ),
    (
      "mutantWarnsTooEarlyTest",
      r#"step 3 Heartbeat.warnings: expected [{"address":{"tag":"First"},"interval":3}], got []"#,
    ),
    (
      "mutantWarnsAfterAFailureTest",
      r#"step 3 Heartbeat.warnings: expected [{"address":{"tag":"First"},"interval":14}], got []"#,
    ),
    (
      "mutantNamesAnotherResourceTest",
      r#"step 3 Heartbeat.warnings: expected [{"address":{"tag":"Second"},"interval":4}], got [{"address":{"tag":"First"},"interval":4}]"#,
    ),
    (
      "mutantRecordsTheOutageTest",
      r#"step 3 Heartbeat.first: expected {"tag":"Monitored","value":{"age":0,"latest":14,"oldest":5}}, got {"tag":"Monitored","value":{"age":0,"latest":5,"oldest":3}}"#,
    ),
    (
      "mutantLosesAnOverlappingHeartbeatTest",
      r#"step 3 HeartbeatsOverlap.first: expected {"tag":"Monitored","value":{"age":0,"latest":4,"oldest":5}}, got {"tag":"Monitored","value":{"age":0,"latest":0,"oldest":4}}"#,
    ),
    (
      "mutantCreatesTwoDetectorsTest",
      r#"step 1 HeartbeatsOverlap.first: expected {"tag":"Monitored","value":{"age":0,"latest":5,"oldest":3}}, got {"tag":"Monitored","value":{"age":0,"latest":0,"oldest":5}}"#,
    ),
    ("mutantAsksTheFactoryTwiceTest", "step 1 HeartbeatsOverlap.created: expected 2, got 1"),
    (
      "mutantCreationKeepsARemovalTest",
      r#"step 2 RemoveOverlapsCreation.first: expected {"tag":"Absent"}, got {"tag":"Monitored","value":{"age":0,"latest":5,"oldest":3}}"#,
    ),
    (
      "mutantRevivesARemovedDetectorTest",
      r#"step 3 RemoveOverlapsHeartbeat.first: expected {"tag":"Monitored","value":{"age":0,"latest":4,"oldest":5}}, got {"tag":"Absent"}"#,
    ),
    (
      "mutantResetKeepsAResourceTest",
      r#"step 3 Reset.second: expected {"tag":"Monitored","value":{"age":0,"latest":5,"oldest":3}}, got {"tag":"Absent"}"#,
    ),
    (
      "mutantUnknownResourceIsUnavailableTest",
      r#"step 1 IsAvailable.answer: expected {"tag":"Available","value":false}, got {"tag":"Available","value":true}"#,
    ),
  ] {
    assert_eq!(replay(run, mode), Err(difference.to_owned()), "{run}");
  }
}

#[test]
#[ignore = "MBT replay: requires Quint or the trace cache"]
fn failure_detector_registry_replays_all_runs() {
  replay_runs(ReplayMode::from_env().unwrap());
}

#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn failure_detector_registry_rejects_mutants() {
  reject_mutants(ReplayMode::from_env().unwrap());
}

/// The same from the cached traces, which need no Quint, so that a plain `cargo test` notices a divergence.
#[test]
fn failure_detector_registry_follows_the_cached_traces() {
  replay_runs(ReplayMode::Cache);
  reject_mutants(ReplayMode::Cache);
}

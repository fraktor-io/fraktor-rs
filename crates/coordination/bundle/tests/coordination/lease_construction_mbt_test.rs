// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `quint-connect` replay of `specs/boundary/lease_construction_boundary.qnt` (#884, #3985).
//!
//! Each caller has a thread and calls the real provider. A thread whose lookup has ended does the next
//! one, so the caller of a maker that panicked asks again. The implementation of the
//! lease stops until the replay tells it how to go on, so the replay stands inside a lookup that has
//! not ended. A subscriber of the errors runs on the thread that logs and stops in the same way, so the
//! replay also stands inside the `log.error` of a lookup that has failed. The signals of the execution
//! host tell when a caller has fallen asleep behind the one that makes the lease, so no step waits for
//! time to pass.

use std::{
  cell::RefCell,
  collections::{BTreeSet, HashMap},
  env, mem,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  rc::Rc,
  sync::{Arc, Condvar, Mutex, MutexGuard},
  thread::{self, JoinHandle, ThreadId},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, logging::Error},
  event::EventClass,
};
use fraktor_coordination::lease::{
  config::{CoordinationSetup, LeaseConfig},
  provider::{LeaseProvider, LeaseProviderError},
  Lease, LeaseError, LeaseSettings,
};
use itf::Value;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use crate::{
  cached_walks::{self, CachedStep},
  host::{name_this_thread_by, watch_this_thread, NamedBy, Resource, ResourceLease, SleepWatch, TestSystem},
};

const SPEC: &str = "specs/boundary/lease_construction_boundary.qnt";
const SEED: &str = "0x884";
const CONFIG_PATH: &str = "lease-staged";

/// The longest that a healthy step takes. Only a test that has failed waits so long.
fn patience() -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  Duration::from_secs(30).mul_f64(factor.filter(|factor| factor.is_finite()).map_or(1.0, |factor| factor.max(1.0)))
}

/// What the replay tells the implementation that makes the lease, or the subscriber of the error.
#[derive(Clone, Copy, Debug)]
enum Order {
  AskAgain,
  Make,
  Fail,
  FinishLogging,
  Panic,
}

/// Where the thread of a caller is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
  Running,
  /// It sleeps behind another caller.
  Asleep,
  /// Its implementation waits for an order.
  Making,
  /// Its lookup has failed, and the subscriber of the error waits for an order.
  Logging,
  /// Its lookup has ended.
  Idle,
}

#[derive(Default)]
struct Scene {
  callers: HashMap<ThreadId, Place>,
  /// The idle threads. The one that ended last does the next lookup.
  idle: Vec<ThreadId>,
  asked: usize,
  order: Option<Order>,
  closing: bool,
  begun: usize,
  refused: usize,
  leases: Vec<Arc<dyn Lease>>,
  logged: usize,
  failed: usize,
  unwound: usize,
}

impl Scene {
  fn count(&self, place: Place) -> usize {
    self.callers.values().filter(|current| **current == place).count()
  }

  fn shown(&self) -> Shown {
    let instances = self.leases.iter().enumerate();
    let made = instances.filter(|(at, lease)| !self.leases[..*at].iter().any(|other| Arc::ptr_eq(other, lease)));
    Shown {
      making: self.count(Place::Making),
      logging: self.count(Place::Logging),
      waiting: self.count(Place::Asleep),
      refused: self.refused,
      asked: self.asked,
      begun: self.begun,
      made: made.count(),
      found: self.leases.len(),
      logged: self.logged,
      failed: self.failed,
      unwound: self.unwound,
    }
  }
}

/// The meeting place of the replay, the callers and the implementation.
#[derive(Default)]
struct Stage {
  scene: Mutex<Scene>,
  changed: Condvar,
}

impl Stage {
  fn change<T>(&self, change: impl FnOnce(&mut Scene) -> T) -> T {
    let changed = change(&mut self.scene.lock().expect("stage"));
    self.changed.notify_all();
    changed
  }

  fn go_to(&self, place: Place) {
    self.change(|scene| scene.callers.insert(thread::current().id(), place));
  }

  /// Waits until no caller runs any more.
  fn rest(&self) -> MutexGuard<'_, Scene> {
    let scene = self.scene.lock().expect("stage");
    let busy = |scene: &mut Scene| scene.order.is_some() || scene.count(Place::Running) > 0;
    let (scene, waited) = self.changed.wait_timeout_while(scene, patience(), busy).expect("stage");
    assert!(!waited.timed_out(), "a caller still runs: {:?}, order {:?}", scene.callers, scene.order);
    scene
  }

  /// Waits in `place` for the next order.
  fn next_order(&self, place: Place) -> Order {
    self.go_to(place);
    let scene = self.scene.lock().expect("stage");
    let idle = |scene: &mut Scene| scene.order.is_none() && !scene.closing;
    let mut scene = self.changed.wait_while(scene, idle).expect("stage");
    scene.callers.insert(thread::current().id(), Place::Running);
    let order = scene.order.take().unwrap_or(Order::Fail);
    drop(scene);
    self.changed.notify_all();
    order
  }

  /// Looks the lease up on the thread that makes it.
  fn ask_again(&self, system: &WeakActorSystem) {
    let provider = LeaseProvider::get(system).expect("the provider");
    if matches!(look_up(&provider), Err(LeaseProviderError::RecursiveLookup)) {
      self.change(|scene| scene.refused += 1);
    }
  }

  /// The implementation of the lease.
  fn make_lease(&self, settings: LeaseSettings, system: &WeakActorSystem) -> Result<Arc<dyn Lease>, LeaseError> {
    self.change(|scene| scene.begun += 1);
    loop {
      match self.next_order(Place::Making) {
        | Order::AskAgain => self.ask_again(system),
        | Order::Make => return Ok(Arc::new(ResourceLease::new(settings, Resource::default()))),
        | Order::Fail | Order::FinishLogging => {
          return Err(LeaseError::Failed("the lease resource is down".to_owned()));
        },
        // Unwinds as a panic does, and prints no message.
        | Order::Panic => resume_unwind(Box::new("the implementation panics")),
      }
    }
  }

  /// The subscriber of the error of a lookup.
  fn log_error(&self, system: &WeakActorSystem) {
    loop {
      match self.next_order(Place::Logging) {
        | Order::AskAgain => self.ask_again(system),
        | Order::Make | Order::Fail | Order::FinishLogging => return self.change(|scene| scene.logged += 1),
        | Order::Panic => resume_unwind(Box::new("the subscriber panics")),
      }
    }
  }

  /// One lookup, from the call to its end.
  fn play_lookup(&self, provider: &LeaseProvider) {
    let answer = catch_unwind(AssertUnwindSafe(|| look_up(provider)));
    self.change(|scene| {
      match answer {
        | Ok(Ok(lease)) => scene.leases.push(lease),
        | Ok(Err(LeaseProviderError::CreationFailed { .. })) => scene.failed += 1,
        // The counts then show that this lookup has no end that the model knows.
        | Ok(Err(_)) => {},
        | Err(_) => scene.unwound += 1,
      }
      scene.callers.insert(thread::current().id(), Place::Idle);
      scene.idle.push(thread::current().id());
    });
  }

  /// Waits for the next lookup of this thread. Returns `false` when there is none any more.
  fn next_lookup(&self) -> bool {
    let scene = self.scene.lock().expect("stage");
    let idle = |scene: &mut Scene| !scene.closing && scene.callers.get(&thread::current().id()) == Some(&Place::Idle);
    !self.changed.wait_while(scene, idle).expect("stage").closing
  }
}

fn look_up(provider: &LeaseProvider) -> Result<Arc<dyn Lease>, LeaseProviderError> {
  provider.get_lease("a", CONFIG_PATH, "owner1")
}

/// Moves the thread of a lookup when it falls asleep or is woken.
struct Sleeper {
  stage: Arc<Stage>,
  thread: ThreadId,
}

impl SleepWatch for Sleeper {
  fn sleeps(&self, asleep: bool) {
    let place = if asleep { Place::Asleep } else { Place::Running };
    self.stage.change(|scene| scene.callers.insert(self.thread, place));
  }
}

/// The real provider of an actor system, and the threads of the callers.
struct Real {
  provider: Arc<LeaseProvider>,
  stage: Arc<Stage>,
  /// Who names the threads of the callers.
  named_by: NamedBy,
  threads: Vec<JoinHandle<()>>,
  _system: TestSystem,
}

impl Real {
  fn new(named_by: NamedBy) -> Self {
    let stage = Arc::new(Stage::default());
    let implementation = Arc::clone(&stage);
    let setup = CoordinationSetup::new()
      .with_implementation("Staged", move |settings, system| implementation.make_lease(settings, system))
      .with_lease_config(CONFIG_PATH, LeaseConfig::new().with_lease_class("Staged"));
    let mut system = TestSystem::new(setup);
    let (logging, weak) = (Arc::clone(&stage), system.system.downgrade());
    let subscriber = system.system.function_ref("stops-the-log", move |_, _| logging.log_error(&weak));
    assert!(system.system.event_stream().subscribe(Some(subscriber), EventClass::of::<Error>()), "it is new");
    let provider = LeaseProvider::get(&system.system.downgrade()).expect("the provider");
    Self { provider, stage, named_by, threads: Vec::new(), _system: system }
  }

  fn ask(&mut self) {
    let again = self.stage.change(|scene| {
      scene.asked += 1;
      let caller = scene.idle.pop()?;
      scene.callers.insert(caller, Place::Running)
    });
    if again.is_some() {
      return;
    }
    let (stage, provider) = (Arc::clone(&self.stage), Arc::clone(&self.provider));
    let named_by = self.named_by;
    let caller = thread::spawn(move || {
      name_this_thread_by(named_by);
      let sleeper = Sleeper { stage: Arc::clone(&stage), thread: thread::current().id() };
      watch_this_thread(Arc::new(sleeper));
      stage.play_lookup(&provider);
      while stage.next_lookup() {
        stage.play_lookup(&provider);
      }
    });
    // The thread may be further already, and then its own entry stands.
    self.stage.change(|scene| *scene.callers.entry(caller.thread().id()).or_insert(Place::Running));
    self.threads.push(caller);
  }

  fn order(&self, order: Order) {
    self.stage.change(|scene| scene.order = Some(order));
  }

  fn shown(&self) -> Shown {
    self.stage.rest().shown()
  }
}

impl Drop for Real {
  /// Ends every thread that can end. One that sleeps for good, as the replay has reported, is left.
  fn drop(&mut self) {
    self.stage.change(|scene| {
      scene.closing = true;
      scene.order = None;
    });
    if thread::panicking() {
      return;
    }
    let places = self.stage.rest().callers.clone();
    for caller in mem::take(&mut self.threads) {
      if places.get(&caller.thread().id()) == Some(&Place::Idle) {
        caller.join().expect("a lookup catches its panic");
      }
    }
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
struct Seen {
  asked: usize,
  begun: usize,
  made: usize,
  found: usize,
  logged: usize,
  failed: usize,
  unwound: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Vacant,
  Making,
  Logging,
  WaitsForItself,
  Made,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Naming {
  #[serde(rename = "ByHost")]
  Host,
  #[serde(rename = "ByBoundary")]
  Boundary,
  #[serde(rename = "ByNobody")]
  Nobody,
}

impl From<Naming> for NamedBy {
  fn from(naming: Naming) -> Self {
    match naming {
      | Naming::Host => Self::Host,
      | Naming::Boundary => Self::Boundary,
      | Naming::Nobody => Self::Nobody,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Model {
  phase: Phase,
  waiting: usize,
  refused: usize,
  seen: Seen,
}

/// What the callers and the implementation show at rest.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Shown {
  /// The lookups inside the implementation.
  making: usize,
  /// The lookups that log their error.
  logging: usize,
  waiting: usize,
  refused: usize,
  asked: usize,
  begun: usize,
  made: usize,
  found: usize,
  logged: usize,
  failed: usize,
  unwound: usize,
}

impl From<Model> for Shown {
  fn from(Model { phase, waiting, refused, seen }: Model) -> Self {
    let Seen { asked, begun, made, found, logged, failed, unwound } = seen;
    let logging = usize::from(phase == Phase::Logging);
    let asleep = usize::from(phase == Phase::WaitsForItself);
    let making = begun - made - failed - unwound - logging - asleep;
    // A maker that waits for itself sleeps as every other caller does.
    let waiting = waiting + asleep;
    Self { making, logging, waiting, refused, asked, begun, made, found, logged, failed, unwound }
  }
}

impl Shown {
  /// Names the fields in which `self` and `other` differ.
  fn differences(&self, other: &Self) -> BTreeSet<&'static str> {
    [
      ("making", self.making != other.making),
      ("logging", self.logging != other.logging),
      ("waiting", self.waiting != other.waiting),
      ("refused", self.refused != other.refused),
      ("asked", self.asked != other.asked),
      ("begun", self.begun != other.begun),
      ("made", self.made != other.made),
      ("found", self.found != other.found),
      ("logged", self.logged != other.logged),
      ("failed", self.failed != other.failed),
      ("unwound", self.unwound != other.unwound),
    ]
    .into_iter()
    .filter_map(|(field, differs)| differs.then_some(field))
    .collect()
  }
}

/// A step after which the model and the real code differ. Later steps of the same walk are not
/// played.
#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  model: Shown,
  real: Shown,
}

#[derive(Debug, Default)]
struct Trail {
  step: usize,
  action: String,
  diverged: bool,
  /// The actions, each with the state of the callers in which it was taken.
  situations: BTreeSet<String>,
  divergences: Vec<Divergence>,
}

impl Trail {
  fn compare(&mut self, model: Shown, real: Shown) {
    if model != real && !self.diverged {
      self.diverged = true;
      self.divergences.push(Divergence { step: self.step, action: self.action.clone(), model, real });
    }
  }
}

#[derive(Debug, Default, Deserialize)]
struct Observed {
  state: Shown,
  #[serde(skip)]
  trail: Option<Rc<RefCell<Trail>>>,
}

impl PartialEq for Observed {
  /// Writes a difference into the trail, so that a test can name it.
  fn eq(&self, other: &Self) -> bool {
    let (model, real, trail) = match (&self.trail, &other.trail) {
      | (Some(trail), None) => (other.state, self.state, trail),
      | (None, Some(trail)) => (self.state, other.state, trail),
      | _ => return self.state == other.state,
    };
    trail.borrow_mut().compare(model, real);
    true
  }
}

struct ReplayDriver {
  real: Real,
  shown: Shown,
  /// The maker of now was refused its own lease.
  refused_now: bool,
  /// The last lookup that ended did so by a panic.
  unwound_last: bool,
  trail: Rc<RefCell<Trail>>,
}

/// Finds what a step has picked, in a walk of `quint` or in a cached one.
type Picks<'a> = &'a dyn Fn(&str) -> Option<&'a Value>;

fn naming(picks: Picks<'_>) -> NamedBy {
  let naming = picks("naming").expect("init picks who names the callers");
  Naming::deserialize(naming.clone()).expect("a naming of the model").into()
}

impl ReplayDriver {
  fn play(&mut self, action: &str) {
    match action {
      | "ask" | "mutantRefusalFreesKey" | "mutantPanicKeepsKey" | "mutantUnnamedCallerIsRefused" => self.real.ask(),
      | "askAgainInside" | "askAgainUnnamed" | "mutantBoundaryNameIsIgnored" => self.real.order(Order::AskAgain),
      | "makeLease" | "mutantSleepsAfterLease" => self.real.order(Order::Make),
      | "failToMake" | "mutantLogsAfterRelease" => self.real.order(Order::Fail),
      | "finishLogging" | "mutantSleepsAfterFailure" => self.real.order(Order::FinishLogging),
      | "unwindMaker" | "unwindLogger" | "mutantSleepsAfterPanic" | "mutantSleepsAfterLogPanic" => {
        self.real.order(Order::Panic);
      },
      | "rest" => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.shown = self.real.shown();
  }

  /// Names what the callers were doing when `action` was taken.
  fn situation(&self, action: &str) -> String {
    let Shown { making, logging, waiting, made, .. } = self.shown;
    let named_by = self.real.named_by;
    let refused = if self.refused_now { " after a refusal" } else { "" };
    if logging == 1 {
      return format!("{action}, an error is being logged, {waiting} waiting{refused}");
    }
    match (making, made) {
      | (1, _) if matches!((action, named_by), ("ask", NamedBy::Nobody) | ("askAgainInside", NamedBy::Boundary)) => {
        format!("{action}, named by {named_by:?}, {waiting} waiting{refused}")
      },
      | (0, 0) if waiting > 0 => format!("{action}, the maker waits for itself, {waiting} waiting"),
      | (0, 0) if self.unwound_last => format!("{action}, nobody makes it after a panic"),
      | (0, 0) => format!("{action}, nobody makes it"),
      | (0, _) => format!("{action}, it is made"),
      | _ => format!("{action}, {waiting} waiting{refused}"),
    }
  }

  fn take(&mut self, action: &str, picks: Picks<'_>) {
    let begins = action == "init";
    let diverged = {
      let mut trail = self.trail.borrow_mut();
      trail.step = if begins { 0 } else { trail.step + 1 };
      trail.diverged &= !begins;
      action.clone_into(&mut trail.action);
      trail.diverged
    };
    if begins {
      self.real = Real::new(naming(picks));
      self.shown = self.real.shown();
      self.refused_now = false;
      self.unwound_last = false;
    } else if !diverged {
      let situation = self.situation(action);
      self.trail.borrow_mut().situations.insert(situation);
      self.play(action);
      self.unwound_last = matches!(action, "unwindMaker" | "unwindLogger");
      self.refused_now = action == "askAgainInside" || (self.refused_now && matches!(action, "ask" | "failToMake"));
    }
  }

  fn replay_cached(mut self, step: &str) {
    let steps = cached_walks::steps("lease_construction_boundary", step);
    let taken = steps.len();
    for CachedStep { action, picks, state } in steps {
      self.take(&action, &|name| picks.get(name));
      let Observed { state: model, .. } = Observed::deserialize(state).expect("a state of the model");
      self.trail.borrow_mut().compare(model, self.shown);
    }
    cached_walks::record_evidence(SPEC, taken);
  }
}

impl Driver for ReplayDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> QuintResult {
    self.take(&step.action_taken, &|name| step.nondet_picks.get(name));
    Ok(())
  }
}

impl State<ReplayDriver> for Observed {
  fn from_driver(driver: &ReplayDriver) -> QuintResult<Self> {
    Ok(Self { state: driver.shown, trail: Some(Rc::clone(&driver.trail)) })
  }
}

/// Where the walks come from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Walks {
  Live,
  Cached,
}

impl Walks {
  fn of_the_run() -> Self {
    if cached_walks::is_requested() {
      Self::Cached
    } else {
      Self::Live
    }
  }
}

fn replay(walks: Walks, step: &str, max_samples: usize, max_steps: usize) -> Trail {
  let trail = Rc::new(RefCell::new(Trail::default()));
  let driver = ReplayDriver {
    real: Real::new(NamedBy::Host),
    shown: Shown::default(),
    refused_now: false,
    unwound_last: false,
    trail: Rc::clone(&trail),
  };
  let config = Config {
    test_name: format!("lease_construction_boundary {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("lease_construction_boundary".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: SEED.to_owned(),
    },
  };
  if walks == Walks::Cached {
    driver.replay_cached(step);
  } else {
    run_test(driver, config).unwrap_or_else(|error| panic!("{step} replay failed: {error:#}"));
  }
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

fn assert_matches_the_model(walks: Walks) {
  let trail = replay(walks, "step", 200, 14);
  assert!(trail.divergences.is_empty(), "the real provider left the model: {:#?}", trail.divergences);
  let needed = [
    "ask, nobody makes it",
    "ask, nobody makes it after a panic",
    "ask, 0 waiting after a refusal",
    "ask, 1 waiting after a refusal",
    "ask, it is made",
    "makeLease, 2 waiting",
    "makeLease, 2 waiting after a refusal",
    "failToMake, 0 waiting",
    "failToMake, 2 waiting",
    "failToMake, 2 waiting after a refusal",
    "ask, an error is being logged, 0 waiting",
    "ask, an error is being logged, 1 waiting",
    "askAgainInside, an error is being logged, 0 waiting",
    "askAgainInside, an error is being logged, 2 waiting",
    "askAgainUnnamed, an error is being logged, 0 waiting",
    "askAgainUnnamed, an error is being logged, 2 waiting",
    "finishLogging, an error is being logged, 0 waiting",
    "finishLogging, an error is being logged, 2 waiting",
    "finishLogging, an error is being logged, 2 waiting after a refusal",
    "unwindLogger, an error is being logged, 0 waiting",
    "unwindLogger, an error is being logged, 2 waiting",
    "askAgainInside, 2 waiting",
    "askAgainInside, named by Boundary, 2 waiting",
    "ask, named by Nobody, 1 waiting",
    "askAgainUnnamed, 0 waiting",
    "askAgainUnnamed, 2 waiting",
    "ask, the maker waits for itself, 1 waiting",
    "unwindMaker, 0 waiting",
    "unwindMaker, 2 waiting",
    "unwindMaker, 2 waiting after a refusal",
  ];
  let missing: Vec<_> = needed.into_iter().filter(|needed| !trail.situations.contains(*needed)).collect();
  assert!(missing.is_empty(), "the walks do not show {missing:?}, only {:#?}", trail.situations);
}

/// Asserts that the real provider leaves each broken model at its own action, in the named fields.
fn assert_rejects_each_mutant(walks: Walks) {
  let mutants: [(&str, &[&str]); 9] = [
    ("RefusalFreesKey", &["begun", "making", "waiting"]),
    ("SleepsAfterLease", &["found", "waiting"]),
    ("LogsAfterRelease", &["begun", "making", "waiting"]),
    ("SleepsAfterFailure", &["begun", "making", "waiting"]),
    ("SleepsAfterLogPanic", &["begun", "making", "waiting"]),
    ("SleepsAfterPanic", &["begun", "making", "waiting"]),
    ("PanicKeepsKey", &["begun", "making", "waiting"]),
    ("BoundaryNameIsIgnored", &["refused", "waiting"]),
    ("UnnamedCallerIsRefused", &["refused", "waiting"]),
  ];
  for (name, fields) in mutants {
    let trail = replay(walks, &format!("mutantStep{name}"), 20, 8);
    let found: BTreeSet<_> = trail
      .divergences
      .into_iter()
      .map(|divergence| {
        assert!(divergence.step > 0, "init itself matches the real provider: {divergence:?}");
        let fields = divergence.model.differences(&divergence.real);
        (divergence.action, fields)
      })
      .collect();
    let expected = BTreeSet::from([(format!("mutant{name}"), fields.iter().copied().collect())]);
    assert_eq!(found, expected, "mutant{name} diverges at its own action, in its own fields only");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lease_construction_matches_quint() {
  assert_matches_the_model(Walks::of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lease_construction_rejects_each_mutant() {
  assert_rejects_each_mutant(Walks::of_the_run());
}

#[test]
fn lease_construction_matches_cached_walks() {
  assert_matches_the_model(Walks::Cached);
}

#[test]
fn lease_construction_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(Walks::Cached);
}

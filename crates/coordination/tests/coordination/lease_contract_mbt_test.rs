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

//! `quint-connect` replay of `specs/interface/lease_contract.qnt` (#884).
//!
//! The timeouts, the lookup and the health check are the real ones, in an actor system. This crate
//! has no lease of its own, so the life of a lease is played on a lease in memory, which the real
//! provider makes. That part checks the contract of the `Lease` trait and no product lease.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::routing::AskTimeoutException;
use fraktor_coordination::lease::{
  config::{CoordinationSetup, HeartbeatInterval, LeaseConfig},
  provider::{LeaseProvider, LeaseProviderError},
  Lease, LeaseError, LeaseHealthCheck, TimeoutSettings,
};
use itf::Value;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use crate::{
  cached_walks::{self, CachedStep},
  host::{MockLease, Resource, ResourceLease, TestSystem},
};

const SPEC: &str = "specs/interface/lease_contract.qnt";
const SEED: &str = "0x884";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Setting {
  Omitted,
  Given(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Interval {
  #[serde(rename = "IntervalOmitted")]
  Absent,
  EmptyText,
  Every(u64),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum TimeoutAnswer {
  #[default]
  NotRead,
  HalfOrMore,
  Timeouts {
    interval: u64,
    timeout: u64,
    operation: u64,
  },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Section {
  LeaseA,
  LeaseB,
  Defaults,
  NoLeaseClass,
  UnknownLeaseClass,
  SlowHeartbeat,
  FailingLease,
  #[serde(rename = "NoSection")]
  Nowhere,
}

impl Section {
  const fn config_path(self) -> &'static str {
    match self {
      | Self::LeaseA => "lease-a",
      | Self::LeaseB => "lease-b",
      | Self::Defaults => "lease-fallback-to-defaults",
      | Self::NoLeaseClass => "lease-missing",
      | Self::UnknownLeaseClass => "lease-unknown",
      | Self::SlowHeartbeat => "lease-slow",
      | Self::FailingLease => "lease-failing",
      | Self::Nowhere => "lease-nowhere",
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum LeaseName {
  Name1,
  Name2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Owner {
  Owner1,
  Owner2,
}

impl Owner {
  const fn name(self) -> &'static str {
    match self {
      | Self::Owner1 => "owner1",
      | Self::Owner2 => "owner2",
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Key {
  lease_name: LeaseName,
  section: Section,
  owner: Owner,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum LookupAnswer {
  #[default]
  NoLookup,
  Found(usize),
  SectionMissing,
  HeartbeatRefused,
  LeaseClassEmpty,
  LeaseClassUnknown,
  LeaseFailed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Holder {
  #[default]
  Nobody,
  HeldBy(Owner),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum AcquireAnswer {
  #[default]
  NoAcquire,
  Acquired,
  Taken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum AcquireEnd {
  Free,
  Conflict,
  LeaseFails,
  AskTimesOut,
  AnythingFails,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum HealthAnswer {
  #[default]
  NotChecked,
  Healthy,
  Unhealthy,
}

/// The part of the model's `state` that a caller can see.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
struct Shown {
  timeouts: TimeoutAnswer,
  lookup: LookupAnswer,
  made: usize,
  errors: usize,
  holder: Holder,
  acquired: AcquireAnswer,
  lost: usize,
  health: HealthAnswer,
  acquires: usize,
  releases: usize,
}

impl Shown {
  /// Names the fields in which `self` and `other` differ.
  fn differences(&self, other: &Self) -> BTreeSet<&'static str> {
    [
      ("timeouts", self.timeouts != other.timeouts),
      ("lookup", self.lookup != other.lookup),
      ("made", self.made != other.made),
      ("errors", self.errors != other.errors),
      ("holder", self.holder != other.holder),
      ("acquired", self.acquired != other.acquired),
      ("lost", self.lost != other.lost),
      ("health", self.health != other.health),
      ("acquires", self.acquires != other.acquires),
      ("releases", self.releases != other.releases),
    ]
    .into_iter()
    .filter_map(|(field, differs)| differs.then_some(field))
    .collect()
  }
}

/// The real provider, health check and settings, and what they answered last.
struct Real {
  system: TestSystem,
  provider: Arc<LeaseProvider>,
  made: Arc<AtomicUsize>,
  factory_works: Arc<AtomicBool>,
  instances: Vec<Arc<dyn Lease>>,
  resource: Resource,
  owners: [Arc<dyn Lease>; 2],
  lost: Arc<AtomicUsize>,
  health_check: LeaseHealthCheck,
  health_lease: Arc<MockLease>,
  shown: Shown,
}

impl Real {
  fn new() -> Self {
    let made = Arc::new(AtomicUsize::new(0));
    let factory_works = Arc::new(AtomicBool::new(false));
    let resource = Resource::default();
    let health_leases = Arc::new(Mutex::new(Vec::new()));
    let system = TestSystem::new(setup(&made, &factory_works, &resource, &health_leases));
    let weak = system.system.downgrade();
    let provider = LeaseProvider::get(&weak).expect("the provider");
    let owners = [Owner::Owner1, Owner::Owner2]
      .map(|owner| provider.get_lease("life", "lease-life", owner.name()).expect("the lease of an owner"));
    let health_check = LeaseHealthCheck::new(&weak, "lease-health").expect("the health check");
    let health_lease = health_leases.lock().expect("leases").pop().expect("the lease of the health check");
    Self {
      system,
      provider,
      made,
      factory_works,
      instances: Vec::new(),
      resource,
      owners,
      lost: Arc::default(),
      health_check,
      health_lease,
      shown: Shown::default(),
    }
  }

  fn read_timeouts(&mut self, timeout: Setting, interval: Interval, operation: Setting) {
    let mut config = LeaseConfig::new();
    if let Setting::Given(timeout) = timeout {
      config = config.with_heartbeat_timeout(Duration::from_nanos(timeout));
    }
    config = match interval {
      | Interval::Absent => config,
      | Interval::EmptyText => config.with_heartbeat_interval(HeartbeatInterval::FromTimeout),
      | Interval::Every(interval) => {
        config.with_heartbeat_interval(HeartbeatInterval::Every(Duration::from_nanos(interval)))
      },
    };
    if let Setting::Given(operation) = operation {
      config = config.with_lease_operation_timeout(Duration::from_nanos(operation));
    }
    let nanos = |duration: Duration| u64::try_from(duration.as_nanos()).expect("the model has short durations");
    self.shown.timeouts = match TimeoutSettings::from_config(&config.with_fallback(&LeaseConfig::reference())) {
      | Ok(settings) => TimeoutAnswer::Timeouts {
        interval: nanos(settings.heartbeat_interval()),
        timeout: nanos(settings.heartbeat_timeout()),
        operation: nanos(settings.operation_timeout()),
      },
      | Err(_) => TimeoutAnswer::HalfOrMore,
    };
  }

  fn get_lease(&mut self, key: Key) {
    let name = match key.lease_name {
      | LeaseName::Name1 => "a",
      | LeaseName::Name2 => "b",
    };
    self.shown.lookup = match self.provider.get_lease(name, key.section.config_path(), key.owner.name()) {
      | Ok(lease) => LookupAnswer::Found(self.number_of(lease)),
      | Err(LeaseProviderError::ConfigurationNotFound { .. }) => LookupAnswer::SectionMissing,
      | Err(LeaseProviderError::InvalidTimeouts(_)) => LookupAnswer::HeartbeatRefused,
      | Err(LeaseProviderError::EmptyLeaseClass) => LookupAnswer::LeaseClassEmpty,
      | Err(LeaseProviderError::UnknownLeaseClass { .. }) => LookupAnswer::LeaseClassUnknown,
      | Err(LeaseProviderError::CreationFailed { .. }) => LookupAnswer::LeaseFailed,
      | Err(error @ (LeaseProviderError::RecursiveLookup | LeaseProviderError::Extension(_))) => {
        panic!("the model has no such failure: {error}")
      },
    };
  }

  /// Numbers the instances from 1 in the order in which they were first seen.
  fn number_of(&mut self, lease: Arc<dyn Lease>) -> usize {
    let known = self.instances.iter().position(|instance| Arc::ptr_eq(instance, &lease));
    known.map_or_else(
      || {
        self.instances.push(lease);
        self.instances.len()
      },
      |index| index + 1,
    )
  }

  fn acquire(&mut self, owner: Owner, watches: bool) {
    let lease = &self.owners[owner as usize];
    let answer = if watches {
      let lost = Arc::clone(&self.lost);
      lease.acquire_with_callback(Arc::new(move |_| {
        lost.fetch_add(1, Ordering::SeqCst);
      }))
    } else {
      lease.acquire()
    };
    let acquired = self.system.wait_for(answer).expect("the lease in memory answers");
    self.shown.acquired = if acquired { AcquireAnswer::Acquired } else { AcquireAnswer::Taken };
  }

  fn release(&mut self) {
    let holder = self.owners.iter().find(|lease| lease.check_lease()).expect("the model releases a held lease");
    let released = holder.release();
    assert!(self.system.wait_for(released).expect("the lease in memory answers"));
  }

  fn check_health(&mut self, end: AcquireEnd) {
    self.health_lease.set_next_acquire(move || match end {
      | AcquireEnd::Free => Ok(true),
      | AcquireEnd::Conflict => Ok(false),
      | AcquireEnd::LeaseFails => Err(LeaseError::Failed("API error".to_owned())),
      | AcquireEnd::AskTimesOut => Err(LeaseError::AskTimedOut(AskTimeoutException::new("timeout"))),
      | AcquireEnd::AnythingFails => Err(LeaseError::Other(Arc::new(fmt::Error))),
    });
    let healthy = self.system.wait_for(self.health_check.check()).expect("the check ends");
    self.shown.health = if healthy { HealthAnswer::Healthy } else { HealthAnswer::Unhealthy };
  }

  /// Reads the rest of what a caller sees.
  fn look(&mut self) {
    self.shown.made = self.made.load(Ordering::SeqCst);
    self.shown.errors = self.system.errors().len();
    let holders = self.owners.each_ref().map(|lease| lease.check_lease());
    self.shown.holder = match holders {
      | [false, false] => Holder::Nobody,
      | [true, false] => Holder::HeldBy(Owner::Owner1),
      | [false, true] => Holder::HeldBy(Owner::Owner2),
      | [true, true] => panic!("two owners hold the lease"),
    };
    self.shown.lost = self.lost.load(Ordering::SeqCst);
    self.shown.acquires = self.health_lease.acquires();
    self.shown.releases = self.health_lease.releases();
  }
}

fn section(lease_class: &str) -> LeaseConfig {
  LeaseConfig::new().with_lease_class(lease_class)
}

fn setup(
  made: &Arc<AtomicUsize>,
  factory_works: &Arc<AtomicBool>,
  resource: &Resource,
  health_leases: &Arc<Mutex<Vec<Arc<MockLease>>>>,
) -> CoordinationSetup {
  let (made_a, made_b, made_failing) = (Arc::clone(made), Arc::clone(made), Arc::clone(made));
  let works = Arc::clone(factory_works);
  let (resource, health_leases) = (resource.clone(), Arc::clone(health_leases));
  let slow = HeartbeatInterval::Every(Duration::from_secs(60));
  CoordinationSetup::new()
    .with_implementation("LeaseA", move |settings, _| {
      made_a.fetch_add(1, Ordering::SeqCst);
      Ok(Arc::new(ResourceLease::new(settings, Resource::default())))
    })
    .with_implementation("LeaseB", move |settings, _| {
      made_b.fetch_add(1, Ordering::SeqCst);
      Ok(Arc::new(ResourceLease::new(settings, Resource::default())))
    })
    .with_implementation("Failing", move |settings, _| {
      if !works.load(Ordering::SeqCst) {
        return Err(LeaseError::Failed("the lease resource is down".to_owned()));
      }
      made_failing.fetch_add(1, Ordering::SeqCst);
      Ok(Arc::new(ResourceLease::new(settings, Resource::default())))
    })
    .with_implementation("Life", move |settings, _| Ok(Arc::new(ResourceLease::new(settings, resource.clone()))))
    .with_implementation("Health", move |settings, _| {
      let lease = Arc::new(MockLease::new(settings));
      health_leases.lock().expect("leases").push(Arc::clone(&lease));
      Ok(lease)
    })
    .with_lease_config("lease-a", section("LeaseA"))
    .with_lease_config("lease-b", section("LeaseB"))
    .with_lease_config("lease-fallback-to-defaults", section("LeaseA"))
    .with_lease_config("lease-missing", LeaseConfig::new())
    .with_lease_config("lease-unknown", section("foo.wrong.ClassName"))
    .with_lease_config("lease-slow", section("LeaseA").with_heartbeat_interval(slow))
    .with_lease_config("lease-failing", section("Failing"))
    .with_lease_config("lease-life", section("Life"))
    .with_lease_config("lease-health", section("Health"))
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
  actions: BTreeSet<String>,
  answers: BTreeSet<String>,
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
  trail: Rc<RefCell<Trail>>,
}

/// Finds what a step has picked, in a walk of `quint` or in a cached one.
type Picks<'a> = &'a dyn Fn(&str) -> Option<&'a Value>;

fn pick<T: DeserializeOwned>(picks: Picks<'_>, name: &str) -> T {
  let value = picks(name).unwrap_or_else(|| panic!("the step picks `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("pick `{name}`: {error}"))
}

impl ReplayDriver {
  fn play(&mut self, action: &str, picks: Picks<'_>) {
    let key = |section, owner| Key { lease_name: LeaseName::Name1, section, owner };
    let real = &mut self.real;
    match action {
      | "readTimeouts" => real.read_timeouts(pick(picks, "timeout"), pick(picks, "interval"), pick(picks, "operation")),
      | "getLease" => real.get_lease(pick(picks, "key")),
      | "getFirstLease" => real.get_lease(key(Section::LeaseA, Owner::Owner1)),
      | "getFailingLease" => real.get_lease(key(Section::FailingLease, Owner::Owner1)),
      | "repairFactory" => real.factory_works.store(true, Ordering::SeqCst),
      | "acquire" => real.acquire(pick(picks, "owner"), false),
      | "acquireWithCallback" => real.acquire(pick(picks, "owner"), true),
      | "release" => real.release(),
      | "loseLease" | "mutantSilentLoss" => real.resource.lose(),
      | "checkHealth" => real.check_health(pick(picks, "end")),
      | "checkFreeLease" | "mutantChecksAgain" | "mutantKeepsLease" => real.check_health(AcquireEnd::Free),
      | "mutantHalfPasses" => {
        real.read_timeouts(Setting::Given(100_000_000_000), Interval::Every(50_000_000_000), Setting::Omitted);
      },
      | "mutantSharesOwners" => real.get_lease(key(Section::LeaseA, Owner::Owner2)),
      | "mutantSilentFailure" => real.get_lease(key(Section::UnknownLeaseClass, Owner::Owner1)),
      | "mutantKeepsFailure" => {
        real.factory_works.store(true, Ordering::SeqCst);
        real.get_lease(key(Section::FailingLease, Owner::Owner1));
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    real.look();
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
      self.real = Real::new();
    } else if !diverged {
      self.play(action, picks);
      let shown = self.real.shown;
      let mut trail = self.trail.borrow_mut();
      trail.actions.insert(action.to_owned());
      let lookup = match shown.lookup {
        | LookupAnswer::Found(_) => "Found".to_owned(),
        | failure => format!("{failure:?}"),
      };
      trail.answers.extend([lookup, format!("{:?}", shown.acquired), format!("{:?}", shown.health)]);
    }
  }

  fn replay_cached(mut self, step: &str) {
    let steps = cached_walks::steps("lease_contract", step);
    let taken = steps.len();
    for CachedStep { action, picks, state } in steps {
      self.take(&action, &|name| picks.get(name));
      let Observed { state: model, .. } = Observed::deserialize(state).expect("a state of the model");
      self.trail.borrow_mut().compare(model, self.real.shown);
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
    Ok(Self { state: driver.real.shown, trail: Some(Rc::clone(&driver.trail)) })
  }
}

fn replay(step: &str, max_samples: usize, max_steps: usize) -> Trail {
  let trail = Rc::new(RefCell::new(Trail::default()));
  let driver = ReplayDriver { real: Real::new(), trail: Rc::clone(&trail) };
  let config = Config {
    test_name: format!("lease_contract {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("lease_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: SEED.to_owned(),
    },
  };
  if cached_walks::is_requested() {
    driver.replay_cached(step);
  } else {
    run_test(driver, config).unwrap_or_else(|error| panic!("{step} replay failed: {error:#}"));
  }
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lease_matches_quint() {
  let trail = replay("step", 40, 25);
  assert!(trail.divergences.is_empty(), "the real code left the model: {:#?}", trail.divergences);
  let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect::<BTreeSet<_>>();
  let actions = [
    "readTimeouts",
    "getLease",
    "repairFactory",
    "acquire",
    "acquireWithCallback",
    "release",
    "loseLease",
    "checkHealth",
  ];
  assert_eq!(trail.actions, names(&actions), "the walks take every action");
  let answers = [
    "NoLookup",
    "Found",
    "SectionMissing",
    "HeartbeatRefused",
    "LeaseClassEmpty",
    "LeaseClassUnknown",
    "LeaseFailed",
    "NoAcquire",
    "Acquired",
    "Taken",
    "NotChecked",
    "Healthy",
    "Unhealthy",
  ];
  assert_eq!(trail.answers, names(&answers), "the walks see every answer");
}

// Negative controls: the real code leaves each broken model at its own action, in the named fields.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lease_rejects_each_mutant() {
  let mutants: [(&str, &[&str]); 7] = [
    ("HalfPasses", &["timeouts"]),
    ("SharesOwners", &["lookup", "made"]),
    ("KeepsFailure", &["lookup", "made", "errors"]),
    ("SilentFailure", &["errors"]),
    ("ChecksAgain", &["acquires"]),
    ("KeepsLease", &["releases"]),
    ("SilentLoss", &["lost"]),
  ];
  for (name, fields) in mutants {
    let trail = replay(&format!("mutantStep{name}"), 10, 8);
    let found: BTreeSet<_> = trail
      .divergences
      .into_iter()
      .map(|divergence| {
        assert!(divergence.step > 0, "init itself matches the real code: {divergence:?}");
        let fields = divergence.model.differences(&divergence.real);
        (divergence.action, fields)
      })
      .collect();
    let expected = BTreeSet::from([(format!("mutant{name}"), fields.iter().copied().collect())]);
    assert_eq!(found, expected, "mutant{name} diverges at its own action, in its own fields only");
  }
}

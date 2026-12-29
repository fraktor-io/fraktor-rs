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

//! Replays `simple_dns_cache_contract.qnt` on a real `SimpleDnsCache`, with a clock that the replay sets.
//!
//! The negative controls are six broken models that the cache has to leave. The last two sweep other
//! entries than Pekko when two requests have the same deadline.

mod support {
  mod replay_trail;
  mod replay_walks;
  mod simple_dns_cache_snapshot_mbt_test;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::io::dns::dns_protocol::{RequestType, Resolve, Resolved};
use fraktor_actor_kernel::kernel::io::dns::settings::{CachePolicy, Ttl};
use fraktor_actor_kernel::kernel::io::dns::SimpleDnsCache;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/simple_dns_cache_contract.qnt";
const MODEL: &str = "simple_dns_cache_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (30, 25);
/// What the clock of the replay shows when the cache is made.
const START: Duration = Duration::from_micros(7_300);
/// Less than a millisecond, which the cache does not count.
const UNCOUNTED: Duration = Duration::from_micros(999);

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Key {
  FirstIp,
  FirstSrv,
  SecondIp,
}

impl Key {
  fn request(self) -> Resolve {
    match self {
      | Self::FirstIp => Resolve::new("first.test"),
      | Self::FirstSrv => Resolve::with_request_type("first.test", RequestType::Srv),
      | Self::SecondIp => Resolve::new("second.test"),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Policy {
  Never,
  Forever,
  Ttl(u64),
}

impl Policy {
  /// The policy of the cache. Each TTL has a part of a millisecond, so the one of 0 ms is positive.
  fn of_the_cache(self) -> CachePolicy {
    match self {
      | Self::Never => CachePolicy::Never,
      | Self::Forever => CachePolicy::Forever,
      | Self::Ttl(millis) => {
        CachePolicy::Ttl(Ttl::from_positive(Duration::from_millis(millis) + UNCOUNTED).expect("a positive duration"))
      },
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  Miss,
  Hit(i64),
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answers {
  first_ip: Answer,
  first_srv: Answer,
  second_ip: Answer,
}

#[derive(Debug, Deserialize)]
struct Shown {
  shown: Answers,
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Shown,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let shown = &self.state.shown;
    vec![
      ("firstIp", format!("{:?}", shown.first_ip)),
      ("firstSrv", format!("{:?}", shown.first_srv)),
      ("secondIp", format!("{:?}", shown.second_ip)),
    ]
  }
}

struct ReplayClock(AtomicU64);

impl ReplayClock {
  fn set(&self, reading: Duration) {
    self.0.store(u64::try_from(reading.as_micros()).expect("a short time"), Ordering::Relaxed);
  }
}

impl Clock for ReplayClock {
  fn monotonic(&self) -> Duration {
    Duration::from_micros(self.0.load(Ordering::Relaxed))
  }
}

/// The actions of the model that the walks took.
type Taken = BTreeSet<String>;

struct DnsCache {
  clock: Arc<ReplayClock>,
  cache: SimpleDnsCache,
  puts: i64,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl DnsCache {
  fn new(trail: &Rc<RefCell<Trail>>, taken: &Rc<RefCell<Taken>>) -> Self {
    let clock = Arc::new(ReplayClock(AtomicU64::new(0)));
    clock.set(START);
    let cache = SimpleDnsCache::new(Arc::<ReplayClock>::clone(&clock), &SpinLockFactory);
    Self { clock, cache, puts: 0, trail: Rc::clone(trail), taken: Rc::clone(taken) }
  }

  /// Puts an answer that is known by the number of the put.
  fn put(&mut self, key: Key, policy: Policy) {
    self.puts += 1;
    let answer = Arc::new(Resolved::new(self.puts.to_string(), Vec::new()));
    self.cache.put(key.request(), answer, policy.of_the_cache());
  }

  /// Shows the time `millis`, and for 0 a time before the cache was made, which counts as 0 as well.
  fn set_clock(&self, millis: u64) {
    self.clock.set(if millis == 0 { Duration::ZERO } else { START + Duration::from_millis(millis) + UNCOUNTED });
  }

  fn answer(&self, key: Key) -> Answer {
    let answer = self.cache.cached(&key.request());
    answer.map_or(Answer::Miss, |found| Answer::Hit(found.name().parse().expect("the number of a put")))
  }
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl ReplayDriver for DnsCache {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    match action {
      | "init" => *self = Self::new(&self.trail, &self.taken),
      | "putAnswer" => self.put(pick(step, "key")?, pick(step, "policy")?),
      | "setClock" => self.set_clock(pick(step, "time")?),
      | "cleanup" => self.cache.cleanup(),
      | "mutantHitAtDeadline" => {
        self.put(Key::FirstIp, Policy::Ttl(2));
        self.set_clock(2);
      },
      | "mutantSweepLiveEntry" => {
        self.put(Key::FirstIp, Policy::Ttl(1));
        self.put(Key::FirstIp, Policy::Ttl(2));
        self.set_clock(1);
        self.cache.cleanup();
      },
      | "mutantNeverKeepsEntry" => {
        self.put(Key::FirstIp, Policy::Forever);
        self.put(Key::FirstIp, Policy::Never);
      },
      | "mutantRequestTypeIgnored" => self.put(Key::FirstIp, Policy::Forever),
      | "mutantSweepEveryKeyOfDeadline" | "mutantIndexKeepsLastKey" => {
        self.put(Key::FirstIp, Policy::Ttl(1));
        self.put(Key::SecondIp, Policy::Ttl(1));
        self.set_clock(1);
        self.cache.cleanup();
        self.set_clock(0);
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let shown = Answers {
      first_ip: self.answer(Key::FirstIp),
      first_srv: self.answer(Key::FirstSrv),
      second_ip: self.answer(Key::SecondIp),
    };
    Ok(Compared::observed(Observed { state: Shown { shown } }, &self.trail))
  }
}

impl State<DnsCache> for Compared<Observed> {
  fn from_driver(driver: &DnsCache) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for DnsCache {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns the actions taken, and where the cache leaves the model.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = DnsCache::new(&trail, &taken);
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x35".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps_taken, differences) = trail.borrow().outcome();
  assert_eq!(steps_taken, samples * (steps + 1), "{step}: every step of every walk is replayed");
  (taken.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (taken, differences) = replay("step", WALKS, mode);
  assert!(differences.is_empty(), "the cache left the model: {differences:#?}");
  assert_eq!(taken, ["init", "putAnswer", "setClock", "cleanup"].map(str::to_owned).into(), "each action is taken");
}

/// The cache leaves each broken model at its own step, for exactly these requests.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  for (step, found) in [
    ("mutantHitAtDeadline", &[("firstIp", "Hit(1)", "Miss")][..]),
    ("mutantSweepLiveEntry", &[("firstIp", "Miss", "Hit(2)")][..]),
    ("mutantNeverKeepsEntry", &[("firstIp", "Hit(1)", "Miss")][..]),
    ("mutantRequestTypeIgnored", &[("firstSrv", "Hit(1)", "Miss")][..]),
    ("mutantSweepEveryKeyOfDeadline", &[("secondIp", "Miss", "Hit(2)")][..]),
    ("mutantIndexKeepsLastKey", &[("firstIp", "Hit(1)", "Miss"), ("secondIp", "Miss", "Hit(2)")][..]),
  ] {
    let (_, differences) = replay(step, (1, 1), mode);
    assert_eq!(differences, differences_after(step, found), "{step}: the action, the request and both answers");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn simple_dns_cache_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn simple_dns_cache_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn simple_dns_cache_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn simple_dns_cache_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}

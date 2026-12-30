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

//! Replays random walks of a spec and records where each one first differs from the hub.
//!
//! The spec takes the steps of the hub one at a time, but the real hub has done all of them after
//! each action of a user. So a step of the hub is compared alone, and what the spec does not expect
//! shows as soon as the spec is at rest: before each action of a user, and at the end of the walk.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fmt::Debug,
  path::Path,
  rc::Rc,
  result, thread,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{Config as TestRun, RunConfig},
  Config, Driver, Result, State,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

/// A real hub with the users that perform the actions of a spec.
pub(crate) trait Stage {
  type Observation: Observation;

  /// Where the spec keeps what an observation is read from.
  const STATE: &'static [&'static str] = &["s", "observed"];

  /// What the hub does by itself. All other actions are those of users.
  const HUB_ACTIONS: &'static [&'static str];

  /// Starts a walk with a fresh hub.
  fn start(&mut self, picks: Picks<'_>);

  /// Lets the hub do whatever it still can and lets every user look once more, because the spec
  /// says that nothing is left to do. `expected` is what the spec shows.
  fn settle(&mut self, expected: &Self::Observation);

  /// Performs a user's action, or looks for what the hub does by itself.
  fn perform(&mut self, action: &str, picks: Picks<'_>);

  fn observation(&self) -> Self::Observation;
}

/// What the users of a hub have seen so far.
pub(crate) trait Observation: Clone + Debug + DeserializeOwned {
  /// Names the parts in which the two differ. They agree if there is none.
  fn differences(&self, other: &Self) -> Vec<&'static str>;
}

/// Values that the spec picked for one step.
#[derive(Clone, Copy)]
pub(crate) struct Picks<'a>(&'a dyn StepView);

impl Picks<'_> {
  pub(crate) fn find<T: DeserializeOwned>(self, variable: &str) -> Option<T> {
    let value = self.0.nondet_pick(variable)?;
    Some(T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{variable}` has another type: {error}")))
  }

  pub(crate) fn get<T: DeserializeOwned>(self, variable: &str) -> T {
    self.find(variable).unwrap_or_else(|| panic!("the step picks `{variable}`"))
  }
}

/// In a place: the spec has nothing left to do, but the hub goes on.
pub(crate) const AT_REST: &str = "at rest";

/// Place where a walk stops agreeing with the hub.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Divergence {
  action: String,
  parts: Vec<&'static str>,
}

#[derive(Debug)]
struct Log<O> {
  /// The actions that were compared.
  actions: BTreeSet<String>,
  walk: Vec<String>,
  current: String,
  /// What the spec shows after the current action.
  expected: Option<O>,
  /// The places where walks have diverged, each with the first walk that did so there.
  divergences: BTreeMap<Divergence, String>,
  /// The current walk has diverged or has come to its end, so its next steps say nothing more.
  over: bool,
  /// How many walks have started (`init` steps seen).
  started_walks: usize,
  /// How many walks have come to their end without a difference.
  whole_walks: usize,
}

impl<O> Default for Log<O> {
  fn default() -> Self {
    Self {
      actions: BTreeSet::new(),
      walk: Vec::new(),
      current: String::new(),
      expected: None,
      divergences: BTreeMap::new(),
      over: false,
      started_walks: 0,
      whole_walks: 0,
    }
  }
}

impl<O: Observation> Log<O> {
  fn compare(&mut self, expected: &O, seen: &O) {
    let parts = expected.differences(seen);
    if self.over || parts.is_empty() {
      return;
    }
    self.over = true;
    let divergence = Divergence { action: self.current.clone(), parts };
    let walk = self.walk.join("\n  ");
    self
      .divergences
      .entry(divergence)
      .or_insert_with(|| format!("\n  {walk}\nthe spec shows {expected:?}\nthe hub shows  {seen:?}\n"));
  }
}

/// Log that is read after the runner has consumed the replay.
#[derive(Debug)]
pub(crate) struct SharedLog<O>(Rc<RefCell<Log<O>>>);

impl<O> Default for SharedLog<O> {
  fn default() -> Self {
    Self(Rc::default())
  }
}

impl<O> Clone for SharedLog<O> {
  fn clone(&self) -> Self {
    Self(Rc::clone(&self.0))
  }
}

impl<O> SharedLog<O> {
  pub(crate) fn has_divergence(&self) -> bool {
    !self.0.borrow().divergences.is_empty()
  }
}

pub(crate) struct Replay<S: Stage> {
  stage: S,
  walks: Walks,
  log: SharedLog<S::Observation>,
}

impl<S: Stage> Replay<S> {
  pub(crate) fn new(stage: S, walks: Walks, log: &SharedLog<S::Observation>) -> Self {
    Self { stage, walks, log: log.clone() }
  }

  /// What the hub and its users do in a step that the spec calls `action`.
  fn real_actions<'a>(&self, action: &'a str) -> Vec<&'a str> {
    match self.walks.broken {
      | Some(broken) if broken.action == action => broken.really.to_vec(),
      | _ => vec![action],
    }
  }
}

/// An observation that notes each difference in the log when it is compared.
#[derive(Debug)]
pub(crate) struct Compared<O> {
  observation: O,
  log: Option<SharedLog<O>>,
}

impl<'de, O: Deserialize<'de>> Deserialize<'de> for Compared<O> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    O::deserialize(deserializer).map(|observation| Self { observation, log: None })
  }
}

impl<O: Observation> PartialEq for Compared<O> {
  /// Records a difference and reports agreement, so that the replay reaches every walk.
  fn eq(&self, other: &Self) -> bool {
    let (log, expected, seen) = match (&self.log, &other.log) {
      | (Some(log), _) => (log, &other.observation, &self.observation),
      | (None, Some(log)) => (log, &self.observation, &other.observation),
      | (None, None) => return self.observation.differences(&other.observation).is_empty(),
    };
    let mut log = log.0.borrow_mut();
    log.compare(expected, seen);
    log.expected = Some(expected.clone());
    true
  }
}

impl<S: Stage> State<Replay<S>> for Compared<S::Observation> {
  fn from_driver(driver: &Replay<S>) -> Result<Self> {
    Ok(Self { observation: driver.stage.observation(), log: Some(driver.log.clone()) })
  }
}

/// Where the spec of the stage `S` keeps what can be seen from outside.
pub(crate) fn observed<S: Stage>() -> Config {
  Config { state: S::STATE, nondet: &[] }
}

impl<S: Stage> ReplayDriver for Replay<S> {
  type State = Compared<S::Observation>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: S::STATE, nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.play(step);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Compared { observation: self.stage.observation(), log: Some(self.log.clone()) })
  }
}

impl<S: Stage> Replay<S> {
  /// Plays one step of a walk. At rest it first looks whether the hub has something left to do.
  pub(crate) fn play(&mut self, step: &dyn StepView) {
    let action = step.action_taken();
    let starts = action == "init";
    let mut log = self.log.0.borrow_mut();
    if starts {
      log.over = false;
      log.walk.clear();
      log.started_walks += 1;
    } else if !log.over
      && self.walks.broken.is_none_or(|broken| broken.action != action)
      && !S::HUB_ACTIONS.contains(&action)
    {
      let expected = log.expected.take().expect("the spec has shown its state");
      AT_REST.clone_into(&mut log.current);
      self.stage.settle(&expected);
      log.compare(&expected, &self.stage.observation());
      // The first entry is `init`.
      if !log.over && log.walk.len() > self.walks.steps {
        log.over = true;
        log.whole_walks += 1;
      }
    }
    if log.over {
      return;
    }
    log.actions.insert(action.to_owned());
    log.current = action.to_owned();
    log.walk.push(action.to_owned());
    if starts {
      self.stage.start(Picks(step));
    } else if action != "nobodyActs" {
      for real in self.real_actions(action) {
        self.stage.perform(real, Picks(step));
      }
    }
  }
}

/// An action or `AT_REST`, and the parts of the observation in which the hub differs then.
pub(crate) type Place = (&'static str, &'static [&'static str]);

/// A broken action of a spec, which its walks may take besides the correct ones.
#[derive(Clone, Copy)]
pub(crate) struct Broken {
  pub(crate) action: &'static str,
  /// How the step relation calls the action.
  pub(crate) call: &'static str,
  /// What is done instead. If this is empty, a later step shows what the hub has done.
  pub(crate) really: &'static [&'static str],
  /// The places where the walks may first differ from the hub.
  pub(crate) caught: &'static [Place],
}

impl Broken {
  /// A broken action without arguments.
  pub(crate) const fn new(action: &'static str, really: &'static [&'static str], caught: &'static [Place]) -> Self {
    Self { action, call: action, really, caught }
  }

  /// Stable, filesystem-safe cache key distinguishing calls that share `action`.
  pub(crate) fn cache_key(self) -> String {
    if self.call == self.action {
      return self.action.to_owned();
    }
    if let Some(arg) =
      self.call.strip_prefix(self.action).and_then(|s| s.strip_prefix('(')).and_then(|s| s.strip_suffix(')'))
    {
      return format!("{}_{arg}", self.action);
    }
    self.action.to_owned()
  }
}

/// Random walks through a spec.
#[derive(Clone, Copy)]
pub(crate) struct Walks {
  /// Path to the spec relative to the crate root.
  pub(crate) path: &'static str,
  /// Name of the main module in the spec.
  pub(crate) spec: &'static str,
  pub(crate) broken: Option<Broken>,
  pub(crate) count: usize,
  /// A walk ends as soon as the spec is at rest after so many steps.
  pub(crate) steps: usize,
}

/// So many more steps are enough for the hub to come to rest.
const STEPS_TO_REST: usize = 10;

/// Quint keeps all walks of a run in memory, a thousand of them take 3 GB. So it makes this many at
/// a time.
const WALKS_AT_ONCE: usize = 250;

/// Negative controls stop after the first chunk that catches the mutant, so smaller chunks avoid
/// generating extra traces once the divergence is proven while still searching up to
/// `Walks::count`.
const BROKEN_WALKS_AT_ONCE: usize = 64;

/// So many broken versions are played at the same time, each with a Quint of its own.
const VERSIONS_AT_ONCE: usize = 4;

impl Walks {
  fn step(self) -> String {
    match self.broken {
      | Some(broken) => format!("any {{ settledStep, {} }}", broken.call),
      | None => "settledStep".to_owned(),
    }
  }

  /// The runs that make all walks together. Each one has a seed of its own.
  pub(crate) fn runs(self) -> impl Iterator<Item = TestRun<RunConfig>> {
    let chunk = if self.broken.is_some() { BROKEN_WALKS_AT_ONCE } else { WALKS_AT_ONCE };
    (0..self.count).step_by(chunk).enumerate().map(move |(nth, made)| TestRun {
      test_name: format!("{} by {}", self.spec, self.step()),
      gen_config: RunConfig {
        spec: self.path.to_owned(),
        main: Some(self.spec.to_owned()),
        init: Some("init".to_owned()),
        step: Some(self.step()),
        max_samples: Some(chunk.min(self.count - made)),
        max_steps: Some(self.steps + STEPS_TO_REST),
        seed: format!("{:#x}", 0x2403 + nth),
      },
    })
  }
  /// Manifest entry identifier for cached ITF replay of these walks.
  pub(crate) fn cache_entry_id(self) -> String {
    match self.broken {
      | Some(broken) => format!("{}/{}", self.spec, broken.cache_key()),
      | None => format!("{}/settledStep", self.spec),
    }
  }
}

/// Returns `true` when `FRAKTOR_MBT_MODE` selects cached ITF replay.
pub(crate) fn is_cache_mode() -> bool {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache
}

/// Replays `walks` against a cached ITF entry via `ItfRunner`.
pub(crate) fn replay_cached_walks<S>(walks: Walks, make_stage: impl Fn() -> S) -> Outcome<S::Observation>
where
  S: Stage,
  Replay<S>: Driver<State = Compared<S::Observation>>,
{
  let log = SharedLog::default();
  let entry_id = walks.cache_entry_id();
  let replayed =
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, Replay::new(make_stage(), walks, &log));
  Outcome::new(walks, ReplayMode::Cache, replayed, &log)
}

/// Builds an `Outcome` for a live `quint-connect` replay.
pub(crate) fn live_outcome<O: Observation>(walks: Walks, replayed: Result<()>, log: &SharedLog<O>) -> Outcome<O> {
  Outcome::new(walks, ReplayMode::Live, replayed, log)
}

/// What the replay of some walks has shown.
pub(crate) struct Outcome<O> {
  walks: Walks,
  mode: ReplayMode,
  log: Log<O>,
}

impl<O: Observation> Outcome<O> {
  /// Fails if the replay stopped, because then it says nothing about the contract.
  pub(crate) fn new(walks: Walks, mode: ReplayMode, replayed: Result<()>, log: &SharedLog<O>) -> Self {
    let log = log.0.take();
    if let Err(error) = replayed {
      panic!("`{}` stopped the replay at `{}`: {error:#}", walks.step(), log.current);
    }
    Self { walks, mode, log }
  }

  /// Checks that the hub does what every walk says, and that the walks take all `actions` and come
  /// to their end.
  pub(crate) fn assert_agreement(&self, actions: &[&str]) {
    let places: Vec<_> = self.log.divergences.iter().map(|(place, walk)| format!("{place:?}{walk}")).collect();
    assert!(places.is_empty(), "the hub differs from the spec at {} places\n{}", places.len(), places.join("\n"));
    let taken: BTreeSet<&str> = self.log.actions.iter().map(String::as_str).collect();
    assert_eq!(taken, actions.iter().copied().collect());
    assert!(self.log.whole_walks > 0, "no walks completed");
    assert_eq!(self.log.whole_walks, self.log.started_walks, "some walks stop before their end");
    if self.mode == ReplayMode::Live {
      assert_eq!(self.log.whole_walks, self.walks.count, "some walks stop before their end");
    }
  }

  /// Checks that some walk differs from the hub, and that each one does so first at a place in
  /// `caught`.
  pub(crate) fn assert_divergence(&self, caught: &[Place]) {
    let step = self.walks.step();
    assert!(!self.log.divergences.is_empty(), "`{step}` agrees with the hub");
    let unexpected: Vec<_> = self
      .log
      .divergences
      .iter()
      .filter(|(found, _)| !caught.iter().any(|(action, parts)| found.action == *action && found.parts == *parts))
      .map(|(place, walk)| format!("{place:?}{walk}"))
      .collect();
    assert!(unexpected.is_empty(), "`{step}` differs at other places than {caught:?}\n{}", unexpected.join("\n"));
  }
}

/// Checks that each broken version differs from the hub, and only at the places that it names.
pub(crate) fn assert_each_is_caught<O: Observation>(
  walks: Walks,
  versions: &[Broken],
  replay: impl Fn(Walks) -> Outcome<O> + Sync,
) {
  let failed: Vec<&str> = versions
    .chunks(VERSIONS_AT_ONCE)
    .flat_map(|chunk| {
      thread::scope(|scope| {
        let replay = &replay;
        let running: Vec<_> = chunk
          .iter()
          .map(|version| {
            let walks = Walks { broken: Some(*version), ..walks };
            (version.call, scope.spawn(move || replay(walks).assert_divergence(version.caught)))
          })
          .collect();
        let mut failed = Vec::new();
        for (call, played) in running {
          if played.join().is_err() {
            failed.push(call);
          }
        }
        failed
      })
    })
    .collect();
  assert!(failed.is_empty(), "these broken versions are not caught where they should be: {failed:?}");
}

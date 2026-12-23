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

//! Replays random walks of a spec and records where each one first differs from the system.

use std::{cell::RefCell, collections::BTreeSet, fmt::Debug, rc::Rc, result, thread};

use quint_connect::{
  runner::{Config as TestRun, RunConfig},
  Config, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

/// Divergent walks after which a replay skips the rest, because each of them waits for its limit.
const ENOUGH: usize = 5;

/// Real actors that perform the actions of a spec.
pub(crate) trait Stage {
  type Observation: Observation;

  /// Starts a walk with fresh actors.
  fn start(&mut self) -> Result<()>;

  /// Performs a user's action, or waits for what the system does by itself.
  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()>;

  fn observation(&self) -> Self::Observation;
}

/// What the actors of a stage have shown so far.
pub(crate) trait Observation: Clone + Debug + PartialEq + DeserializeOwned {
  /// Names the parts in which the two differ.
  fn differences(&self, other: &Self) -> Vec<&'static str>;
}

/// Values that the spec picked for one step.
#[derive(Clone, Copy)]
pub(crate) struct Picks<'a>(&'a Step);

impl Picks<'_> {
  pub(crate) fn name(self, variable: &str) -> String {
    let value = self.0.nondet_picks.get(variable).unwrap_or_else(|| panic!("the step picks `{variable}`"));
    String::deserialize(value.clone()).expect("the pick is a name")
  }
}

/// Place where a walk stops agreeing with the system.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Divergence {
  action: String,
  parts: Vec<&'static str>,
}

#[derive(Debug, Default)]
struct Log {
  actions: BTreeSet<String>,
  current: String,
  divergences: BTreeSet<Divergence>,
  divergent_walks: usize,
  /// The current walk has diverged, so the rest of it says nothing more.
  diverged: bool,
}

/// Log that a test reads after the runner has consumed the replay.
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedLog(Rc<RefCell<Log>>);

pub(crate) struct Replay<S> {
  stage: S,
  log: SharedLog,
}

impl<S: Stage> Replay<S> {
  pub(crate) fn new(stage: S, log: &SharedLog) -> Self {
    Self { stage, log: log.clone() }
  }
}

#[derive(Debug)]
pub(crate) struct Seen<O> {
  observation: O,
  log: Option<SharedLog>,
}

impl<'de, O: Deserialize<'de>> Deserialize<'de> for Seen<O> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    O::deserialize(deserializer).map(|observation| Self { observation, log: None })
  }
}

impl<O: Observation> PartialEq for Seen<O> {
  /// Records a difference and reports agreement, so that the replay reaches every walk.
  fn eq(&self, other: &Self) -> bool {
    let Some(log) = self.log.as_ref().or(other.log.as_ref()) else {
      return self.observation == other.observation;
    };
    let mut log = log.0.borrow_mut();
    if !log.diverged && self.observation != other.observation {
      let divergence =
        Divergence { action: log.current.clone(), parts: self.observation.differences(&other.observation) };
      log.divergences.insert(divergence);
      log.divergent_walks += 1;
      log.diverged = true;
    }
    true
  }
}

impl<S: Stage> State<Replay<S>> for Seen<S::Observation> {
  fn from_driver(driver: &Replay<S>) -> Result<Self> {
    Ok(Self { observation: driver.stage.observation(), log: Some(driver.log.clone()) })
  }
}

impl<S: Stage> Driver for Replay<S> {
  type State = Seen<S::Observation>;

  fn config() -> Config {
    Config { state: &["s", "observed"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    let starts = step.action_taken.starts_with("init");
    let mut log = self.log.0.borrow_mut();
    log.actions.insert(step.action_taken.clone());
    log.current.clone_from(&step.action_taken);
    if starts {
      log.diverged = log.divergent_walks >= ENOUGH;
    }
    let skipped = log.diverged;
    drop(log);
    match (skipped, starts) {
      | (true, _) => Ok(()),
      | (false, true) => self.stage.start(),
      | (false, false) => self.stage.perform(&step.action_taken, Picks(step)),
    }
  }
}

/// Random walks through one relation of a spec.
#[derive(Clone, Copy)]
pub(crate) struct Walks {
  /// File name without its ending, which is also the name of the main module.
  pub(crate) spec: &'static str,
  pub(crate) init: &'static str,
  pub(crate) step: &'static str,
  pub(crate) count: usize,
  pub(crate) steps: usize,
}

impl Walks {
  pub(crate) fn config(self) -> TestRun<RunConfig> {
    TestRun {
      test_name: format!("{} by {}", self.spec, self.step),
      gen_config: RunConfig {
        spec: format!("specs/{}.qnt", self.spec),
        main: Some(self.spec.to_owned()),
        init: Some(self.init.to_owned()),
        step: Some(self.step.to_owned()),
        max_samples: Some(self.count),
        max_steps: Some(self.steps),
        seed: "0x2403".to_owned(),
      },
    }
  }
}

/// What the replay of some walks has shown.
pub(crate) struct Outcome {
  walks: Walks,
  log: Log,
}

impl Outcome {
  /// Fails when the replay itself stopped, which says nothing about the contract.
  pub(crate) fn new(walks: Walks, replayed: Result<()>, log: &SharedLog) -> Self {
    let log = log.0.take();
    if let Err(error) = replayed {
      panic!("`{}` stopped the replay at `{}`: {error:#}", walks.step, log.current);
    }
    Self { walks, log }
  }

  /// Checks that the system does what every walk says, and that the walks take all `actions`.
  pub(crate) fn assert_agreement(&self, actions: &[&str]) {
    assert!(self.log.divergences.is_empty(), "the system differs from the spec at {:?}", self.log.divergences);
    let taken: BTreeSet<&str> = self.log.actions.iter().map(String::as_str).collect();
    assert_eq!(taken, actions.iter().copied().collect());
  }

  /// Checks that some walk differs from the system, and that each one does so first at a place in
  /// `caught`.
  fn assert_divergence(&self, caught: &[Place]) {
    let found = &self.log.divergences;
    let broken = format!("`{}` from `{}`", self.walks.step, self.walks.init);
    assert!(!found.is_empty(), "{broken} agrees with the system");
    let unexpected: Vec<_> = found
      .iter()
      .filter(|divergence| {
        !caught.iter().any(|(action, parts)| divergence.action == *action && divergence.parts == *parts)
      })
      .collect();
    assert!(unexpected.is_empty(), "{broken} differs at {unexpected:?}, but only {caught:?} show the broken rule");
  }
}

/// An action, and the parts of the observation in which the system differs after it.
pub(crate) type Place = (&'static str, &'static [&'static str]);

/// A spec with one broken rule.
pub(crate) struct Broken {
  pub(crate) init: &'static str,
  pub(crate) step: &'static str,
  pub(crate) caught: &'static [Place],
}

/// Replays each broken version on a stage of its own. The versions run side by side, because a walk
/// that differs waits for something that never happens.
pub(crate) fn assert_each_is_caught(walks: Walks, versions: &[Broken], replay: impl Fn(Walks) -> Outcome + Sync) {
  thread::scope(|scope| {
    for version in versions {
      let replay = &replay;
      let walks = Walks { init: version.init, step: version.step, ..walks };
      scope.spawn(move || replay(walks).assert_divergence(version.caught));
    }
  });
}

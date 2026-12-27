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

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{
  runner::{Config as TestRun, RunConfig},
  Config, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

use crate::cast::{House, Shown, Work};

/// Real actors that perform the actions of a spec.
pub(crate) trait Stage {
  type Observation: Observation;

  /// Starts a walk with fresh actors.
  fn start(&mut self) -> Result<()>;

  /// Performs a user's action, or waits for what the system does by itself.
  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()>;

  fn observation(&self) -> Self::Observation;

  /// Where the actors of the walk live.
  fn house(&mut self) -> &mut House;

  /// The name of `actor` in the spec, or `None` while the walk has not settled it.
  fn name_of(&self, actor: &ActorRef) -> Option<String>;
}

/// Something that an actor shows and that no step of the walk has asked for yet.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Pending {
  /// The handler of `actor`, when the walk has settled its name, begins the message.
  Begins {
    actor: Option<String>,
    work: Work,
  },
  Letter(Work),
  Stops,
}

impl Pending {
  /// Says whether the spec permits what the system shows here.
  fn permits(&self, shown: &Self) -> bool {
    match (self, shown) {
      | (Self::Begins { work, .. }, Self::Begins { actor: None, work: begun }) => work == begun,
      | _ => self == shown,
    }
  }

  fn work(&self) -> Option<&Work> {
    match self {
      | Self::Begins { work, .. } | Self::Letter(work) => Some(work),
      | Self::Stops => None,
    }
  }
}

/// Says whether each of `shown` is one of `permitted`. A message is shown once, even when the spec
/// leaves open who handles it.
fn all_permitted(shown: &[Pending], permitted: &[Pending]) -> bool {
  let mut left = permitted.to_vec();
  shown.iter().all(|shown| {
    let permits = left.iter().any(|pending| pending.permits(shown));
    left.retain(|pending| pending.work() != shown.work());
    permits
  })
}

/// What the actors of a stage have shown so far.
pub(crate) trait Observation: Clone + Debug + PartialEq {
  /// The variables of the spec.
  type Model: DeserializeOwned;

  /// Says what the actors of the spec have shown, and what they may show next before a user acts.
  fn of_spec(model: Self::Model) -> (Self, Vec<Pending>);

  /// Names the parts in which the two differ.
  fn differences(&self, other: &Self) -> Vec<&'static str>;
}

/// Values that the spec picked for one step.
#[derive(Clone, Copy)]
pub(crate) struct Picks<'a>(&'a dyn StepView);

impl Picks<'_> {
  pub(crate) fn name(self, variable: &str) -> String {
    self.value(variable)
  }

  pub(crate) fn value<T: DeserializeOwned>(self, variable: &str) -> T {
    let value = self.0.nondet_pick(variable).unwrap_or_else(|| panic!("the step picks `{variable}`"));
    T::deserialize(value.clone()).unwrap_or_else(|error| panic!("the pick of `{variable}`: {error}"))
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
  /// The current walk has diverged, so the rest of it says nothing more.
  diverged: bool,
}

/// Log that a test reads after the runner has consumed the replay.
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedLog(Rc<RefCell<Log>>);

pub(crate) struct Replay<S> {
  stage: S,
  pending: Vec<Pending>,
  log: SharedLog,
}

impl<S: Stage> Replay<S> {
  pub(crate) fn new(stage: S, log: &SharedLog) -> Self {
    Self { stage, pending: Vec::new(), log: log.clone() }
  }
}

impl<S: Stage> Replay<S> {
  fn pending_of(&self, shown: Shown) -> Pending {
    match shown {
      | Shown::Began(actor, work) => Pending::Begins { actor: self.stage.name_of(&actor), work },
      | Shown::Letter(work) => Pending::Letter(work),
      | Shown::Stopped => Pending::Stops,
    }
  }
}

#[derive(Debug)]
pub(crate) struct Seen<O> {
  observation: O,
  /// What the spec may show next, or what the system at rest has shown already.
  pending: Vec<Pending>,
  log: Option<SharedLog>,
}

impl<'de, O: Observation> Deserialize<'de> for Seen<O> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    let (observation, pending) = O::of_spec(O::Model::deserialize(deserializer)?);
    Ok(Self { observation, pending, log: None })
  }
}

/// Names a difference that is no part of an observation: the system has shown something that the
/// spec does not permit before a user acts.
pub(crate) const UNASKED: &str = "unasked";

impl<O: Observation> PartialEq for Seen<O> {
  /// Records a difference and reports agreement, so that the replay reaches every walk.
  fn eq(&self, other: &Self) -> bool {
    let (spec, system) = if self.log.is_none() { (self, other) } else { (other, self) };
    let mut parts = spec.observation.differences(&system.observation);
    if !all_permitted(&system.pending, &spec.pending) {
      parts.push(UNASKED);
    }
    let Some(log) = &system.log else { return parts.is_empty() };
    let mut log = log.0.borrow_mut();
    if !log.diverged && !parts.is_empty() {
      let divergence = Divergence { action: log.current.clone(), parts };
      log.divergences.insert(divergence);
      log.diverged = true;
    }
    true
  }
}

impl<S: Stage> State<Replay<S>> for Seen<S::Observation> {
  fn from_driver(driver: &Replay<S>) -> Result<Self> {
    driver.observe_state()
  }
}

impl<S: Stage> ReplayDriver for Replay<S> {
  type State = Seen<S::Observation>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let starts = action.starts_with("init");
    let mut log = self.log.0.borrow_mut();
    log.actions.insert(action.to_owned());
    log.current.clear();
    log.current.push_str(action);
    if starts {
      log.diverged = false;
    }
    let skipped = log.diverged;
    drop(log);
    match (skipped, starts) {
      | (true, _) => return Ok(()),
      | (false, true) => self.stage.start()?,
      | (false, false) => self.stage.perform(action, Picks(step))?,
    }
    self.stage.house().collect_events()?;
    let shown = self.stage.house().early_events();
    self.pending = shown.into_iter().map(|event| self.pending_of(event)).collect();
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Seen { observation: self.stage.observation(), pending: self.pending.clone(), log: Some(self.log.clone()) })
  }
}

impl<S: Stage> Driver for Replay<S> {
  type State = Seen<S::Observation>;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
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
    let spec = if self.spec.ends_with("_contract") {
      format!("../kernel/specs/interface/{}.qnt", self.spec)
    } else {
      format!("../kernel/specs/interface/{}_contract.qnt", self.spec)
    };
    TestRun {
      test_name: format!("{} by {}", self.spec, self.step),
      gen_config: RunConfig {
        spec,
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
  pub(crate) fn assert_divergence(&self, caught: &[Place]) {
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
  /// How many walks are replayed. A version that differs rarely needs more of them.
  pub(crate) count: usize,
  pub(crate) caught: &'static [Place],
}

/// Replays each broken version on a stage of its own. The versions run side by side.
pub(crate) fn assert_each_is_caught(walks: Walks, versions: &[Broken], replay: impl Fn(Walks) -> Outcome + Sync) {
  thread::scope(|scope| {
    for version in versions {
      let replay = &replay;
      let walks = Walks { init: version.init, step: version.step, count: version.count, ..walks };
      scope.spawn(move || replay(walks).assert_divergence(version.caught));
    }
  });
}

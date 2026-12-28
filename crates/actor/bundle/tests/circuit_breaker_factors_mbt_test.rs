// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the walks of
//! `../kernel/specs/interface/circuit_breaker_factors_contract.qnt` on
//! `CircuitBreaker::lookup` and `CircuitBreaker::with_random_factor` (#3040).

mod support {
  mod backoff_factor;

  pub(super) use backoff_factor::Factor;
}

use std::{cell::RefCell, collections::BTreeSet, fmt, io, rc::Rc, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, extension::ExtensionError, setup::ActorSystemSetup},
  pattern::circuit_breaker::{
    config::{CircuitBreakerConfig, CircuitBreakersConfig},
    error::CircuitBreakerSettingsError,
    CircuitBreaker,
  },
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use support::Factor;

const SPEC: &str = "../kernel/specs/interface/circuit_breaker_factors_contract.qnt";
const SEED: &str = "0x3040";
const SAMPLES: usize = 40;
const STEPS: usize = 16;
const ID: &str = "checked";

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "camelCase")]
struct Factors {
  exponential_backoff: Factor,
  random: Factor,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Rule {
  ExponentialBackoffFactor,
  RandomFactor,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  NoBreaker,
  Breaker(Factors),
  Refused(Rule),
}

/// One system, and the breaker that the caller has.
struct World {
  system: ActorSystem,
  section: Factors,
  asked: Factors,
  breaker: Option<CircuitBreaker>,
  outcome: Outcome,
}

impl World {
  fn new() -> Self {
    Self::with_section(Factors { exponential_backoff: Factor::One, random: Factor::Zero })
  }

  fn with_section(section: Factors) -> Self {
    let config = CircuitBreakerConfig {
      exponential_backoff: Some(section.exponential_backoff.value()),
      random_factor: Some(section.random.value()),
      ..CircuitBreakerConfig::default()
    };
    let setup = ActorSystemSetup::empty().with_setup(CircuitBreakersConfig::default().with_section(ID, config));
    let system = ActorSystem::with_setup("circuit-breaker-factors", Arc::new(ChannelBoundary::new()), setup);
    Self { system, section, asked: section, breaker: None, outcome: Outcome::NoBreaker }
  }

  fn lookup(&mut self) {
    self.asked = self.section;
    match CircuitBreaker::lookup(ID, &mut self.system) {
      | Ok(breaker) => self.take(breaker),
      | Err(error) => self.refuse(if error == lookup_error(self.exponential_backoff_error()) {
        Rule::ExponentialBackoffFactor
      } else {
        assert_eq!(error, lookup_error(self.random_error()), "the error names a factor and its value");
        Rule::RandomFactor
      }),
    }
  }

  fn copy_with(&mut self, random: Factor) {
    let breaker = self.breaker.take().expect("the model copies a breaker that is there");
    self.asked.random = random;
    match breaker.with_random_factor(random.value()) {
      | Ok(copy) => self.take(copy),
      | Err(error) => {
        // NaN equals no number, so the texts are compared.
        assert_eq!(error.to_string(), self.random_error().to_string(), "the error names the factor and its value");
        self.refuse(Rule::RandomFactor);
      },
    }
  }

  fn exponential_backoff_error(&self) -> CircuitBreakerSettingsError {
    CircuitBreakerSettingsError::ExponentialBackoffFactorTooSmall(self.asked.exponential_backoff.value())
  }

  fn random_error(&self) -> CircuitBreakerSettingsError {
    CircuitBreakerSettingsError::RandomFactorOutOfRange(self.asked.random.value())
  }

  fn take(&mut self, breaker: CircuitBreaker) {
    let settings = breaker.settings();
    assert_eq!(
      [settings.exponential_backoff_factor().to_bits(), settings.random_factor().to_bits()],
      [self.asked.exponential_backoff.value().to_bits(), self.asked.random.value().to_bits()],
      "the breaker has the factors {:?}",
      self.asked
    );
    self.breaker = Some(breaker);
    self.outcome = Outcome::Breaker(self.asked);
  }

  fn refuse(&mut self, rule: Rule) {
    self.breaker = None;
    self.outcome = Outcome::Refused(rule);
  }

  fn apply(&mut self, action: &str, step: &dyn StepView) -> ReplayResult {
    match action {
      | "configure" => {
        let section = Factors { exponential_backoff: pick(step, "exponentialBackoff")?, random: pick(step, "random")? };
        *self = Self::with_section(section);
      },
      | "lookup"
      | "mutantChecksRandomFirst"
      | "mutantAcceptsNotANumber"
      | "mutantExcludesOne"
      | "mutantRefusesInfinity" => self.lookup(),
      | "withRandomFactor" => self.copy_with(pick(step, "random")?),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

fn lookup_error(error: CircuitBreakerSettingsError) -> ExtensionError {
  ExtensionError::new("CircuitBreakerSettingsError", error.to_string())
}

/// The value that the model picked as `name` in this step.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("no `{name}` was picked")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// The first state of a walk in which the model and the system differ.
#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  model: Outcome,
  system: Outcome,
}

/// The walks of one replay, each compared up to its first divergence.
#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  step: usize,
  action: String,
  /// The outcomes compared, each with what was asked for.
  compared: BTreeSet<(Factors, Outcome)>,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_owned();
    if self.action == "init" {
      self.started += 1;
      self.step = 0;
      self.current = Some(World::new());
      return Ok(());
    }
    self.step += 1;
    self.current.as_mut().map_or(Ok(()), |world| world.apply(&self.action, step))
  }

  fn compare(&mut self, model: Outcome) {
    let Some(world) = self.current.as_ref() else { return };
    let system = world.outcome;
    self.compared.insert((world.asked, system));
    if model != system {
      self.current = None;
      self.divergences.push(Divergence { step: self.step, action: self.action.clone(), model, system });
    }
  }
}

struct FactorsDriver(Rc<RefCell<Walks>>);

/// The model's state, or the walks that compare themselves with it.
#[derive(Debug)]
enum Compared {
  Model(Outcome),
  Walks(WalksHandle),
}

struct WalksHandle(Rc<RefCell<Walks>>);

impl fmt::Debug for WalksHandle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.0.borrow().divergences.fmt(f)
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Seen {
      outcome: Outcome,
    }
    #[derive(Deserialize)]
    struct Vars {
      state: Seen,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state.outcome))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.0.borrow_mut().compare(*model);
        true
      },
      | _ => false,
    }
  }
}

impl State<FactorsDriver> for Compared {
  fn from_driver(driver: &FactorsDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(WalksHandle(Rc::clone(&driver.0))))
  }
}

impl ReplayDriver for FactorsDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FactorsDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str, mode: ReplayMode) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("circuit_breaker_factors_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = FactorsDriver(Rc::clone(&walks));
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", mode);
  assert!(walks.divergences.is_empty(), "the breaker left the model: {:#?}", walks.divergences);
  let judged = |outcome: fn(&Outcome) -> bool, factor: fn(&Factors) -> Factor| -> BTreeSet<Factor> {
    walks.compared.iter().filter(|(_, seen)| outcome(seen)).map(|(asked, _)| factor(asked)).collect()
  };
  let too_small = [
    Factor::NotANumber,
    Factor::MinusInfinity,
    Factor::JustBelowZero,
    Factor::MinusZero,
    Factor::Zero,
    Factor::JustAboveZero,
    Factor::JustBelowOne,
  ];
  let is_too_small = |outcome: &Outcome| *outcome == Outcome::Refused(Rule::ExponentialBackoffFactor);
  assert_eq!(judged(is_too_small, |asked| asked.exponential_backoff), BTreeSet::from(too_small));
  let out_of_range = [
    Factor::NotANumber,
    Factor::MinusInfinity,
    Factor::JustBelowZero,
    Factor::JustAboveOne,
    Factor::Largest,
    Factor::PlusInfinity,
  ];
  let is_out_of_range = |outcome: &Outcome| *outcome == Outcome::Refused(Rule::RandomFactor);
  assert_eq!(judged(is_out_of_range, |asked| asked.random), BTreeSet::from(out_of_range));
  let is_breaker = |outcome: &Outcome| matches!(outcome, Outcome::Breaker(_));
  let growing = [Factor::One, Factor::JustAboveOne, Factor::Largest, Factor::PlusInfinity];
  assert_eq!(judged(is_breaker, |asked| asked.exponential_backoff), BTreeSet::from(growing));
  let in_range = [Factor::MinusZero, Factor::Zero, Factor::JustAboveZero, Factor::JustBelowOne, Factor::One];
  assert_eq!(judged(is_breaker, |asked| asked.random), BTreeSet::from(in_range));
}

/// Whether the outcomes of the model and of the system differ as a mutant makes them.
type Parting<'a> = &'a dyn Fn(Outcome, Outcome) -> bool;

/// Each broken check parts from the breaker at its own step, in the outcome that it gets
/// wrong.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let too_small = Outcome::Refused(Rule::ExponentialBackoffFactor);
  let is_breaker = |outcome: Outcome| matches!(outcome, Outcome::Breaker(_));
  let mutants: [(&str, &str, Parting<'_>); 4] = [
    ("mutantStepChecksRandomFirst", "mutantChecksRandomFirst", &|model, system| {
      model == Outcome::Refused(Rule::RandomFactor) && system == too_small
    }),
    ("mutantStepAcceptsNotANumber", "mutantAcceptsNotANumber", &|model, system| {
      is_breaker(model) && matches!(system, Outcome::Refused(_))
    }),
    ("mutantStepExcludesOne", "mutantExcludesOne", &|model, system| model == too_small && system != too_small),
    ("mutantStepRefusesInfinity", "mutantRefusesInfinity", &|model, system| model == too_small && system != too_small),
  ];
  for (walk, action, is_expected) in mutants {
    let walks = replay(walk, mode);
    assert!(!walks.divergences.is_empty(), "{walk}: no walk takes `{action}`");
    for Divergence { step, action: at, model, system } in &walks.divergences {
      assert_eq!(at, action, "{walk}, step {step}: the action at which {model:?} parts from {system:?}");
      assert!(is_expected(*model, *system), "{walk}, step {step}: {model:?} parts from {system:?}");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn circuit_breaker_factors_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn circuit_breaker_factors_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn circuit_breaker_factors_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn circuit_breaker_factors_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

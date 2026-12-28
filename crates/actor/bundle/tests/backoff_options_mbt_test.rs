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

//! Replays the walks of `../kernel/specs/interface/backoff_options_contract.qnt` on
//! `BackoffSupervisor::props` with both kinds of options (#3040).
//!
//! A refusal is read from the error and its values. For accepted options, a real
//! supervisor on a clock of the test restarts its child once, and the reset policy
//! is read from when the restart count goes back to zero.

mod support {
  mod backoff_factor;

  pub(super) use backoff_factor::Factor;
}

use std::{
  cell::RefCell,
  collections::BTreeSet,
  fmt, io,
  rc::Rc,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::SchedulerSettings, ActorSystem},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props,
  },
  message::Message,
  pattern::backoff::{
    options::BackoffOptionsError, BackoffOpts, BackoffSupervisor, CurrentChild, GetCurrentChild, GetRestartCount,
    Reset, RestartCount,
  },
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use support::Factor;

const SPEC: &str = "../kernel/specs/interface/backoff_options_contract.qnt";
const SEED: &str = "0x3040";
const SAMPLES: usize = 40;
const STEPS: usize = 16;
const TICK: Duration = Duration::from_millis(10);
/// How many ticks the unit of time of the model has.
const TICKS_PER_UNIT: u32 = 10;
/// The longest automatic reset that the model configures, in units.
const LONGEST_RESET: u32 = 3;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Builder {
  OnStop,
  OnFailure,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum BackoffReset {
  ManualReset,
  AutoReset(u32),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum ConfiguredReset {
  Unset,
  Configured(BackoffReset),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Rule {
  MinBackoff,
  MaxBackoff,
  RandomFactor,
  ResetBackoff,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  NotBuilt,
  Accepted(BackoffReset),
  Refused(Rule),
}

/// The options, with the durations in units.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Options {
  builder: Builder,
  min_backoff: u32,
  max_backoff: u32,
  random_factor: Factor,
  reset: ConfiguredReset,
}

impl Options {
  fn props(self) -> Result<Props, BackoffOptionsError> {
    let (child, name) = (Props::new(|| Child), "child");
    let (min, max, factor) = (units(self.min_backoff), units(self.max_backoff), self.random_factor.value());
    match self.builder {
      | Builder::OnStop => {
        let options = BackoffOpts::on_stop(child, name, min, max, factor);
        BackoffSupervisor::props(match self.reset {
          | ConfiguredReset::Unset => options,
          | ConfiguredReset::Configured(BackoffReset::ManualReset) => options.with_manual_reset(),
          | ConfiguredReset::Configured(BackoffReset::AutoReset(reset)) => options.with_auto_reset(units(reset)),
        })
      },
      | Builder::OnFailure => {
        let options = BackoffOpts::on_failure(child, name, min, max, factor);
        BackoffSupervisor::props(match self.reset {
          | ConfiguredReset::Unset => options,
          | ConfiguredReset::Configured(BackoffReset::ManualReset) => options.with_manual_reset(),
          | ConfiguredReset::Configured(BackoffReset::AutoReset(reset)) => options.with_auto_reset(units(reset)),
        })
      },
    }
  }

  /// The rule that the error names. The values in the error are those of the options.
  fn rule(self, error: BackoffOptionsError) -> Rule {
    let backoffs = (units(self.min_backoff), units(self.max_backoff));
    match error {
      | BackoffOptionsError::ZeroMinBackoff => Rule::MinBackoff,
      | BackoffOptionsError::MaxBackoffBelowMin { min_backoff, max_backoff } => {
        assert_eq!((min_backoff, max_backoff), backoffs, "the backoffs in the error");
        Rule::MaxBackoff
      },
      | BackoffOptionsError::RandomFactorOutOfRange(factor) => {
        assert_eq!(factor.to_bits(), self.random_factor.value().to_bits(), "the factor in the error");
        Rule::RandomFactor
      },
      | BackoffOptionsError::ResetBackoffOutOfRange { reset_backoff, min_backoff, max_backoff } => {
        assert_eq!((min_backoff, max_backoff), backoffs, "the backoffs in the error");
        let configured = match self.reset {
          | ConfiguredReset::Configured(BackoffReset::AutoReset(reset)) => Some(units(reset)),
          | _ => None,
        };
        assert_eq!(Some(reset_backoff), configured, "the reset in the error");
        Rule::ResetBackoff
      },
    }
  }
}

fn units(count: u32) -> Duration {
  TICK * TICKS_PER_UNIT * count
}

/// Fails at the first message that it gets.
struct Child;

impl Actor for Child {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Err(ActorError::message("the child fails"))
  }
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Acquire))
  }
}

/// A system with one backoff supervisor, whose time only the replay moves.
struct Supervised {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  supervisor: ActorRef,
}

impl Supervised {
  fn new(props: Props) -> Self {
    let clock = Arc::<ManualClock>::default();
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64))
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("backoff-options", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = system.actor_of(props);
    system.run_until_idle();
    Self { system, clock, supervisor }
  }

  fn tick(&mut self) {
    self.clock.0.fetch_add(TICK.as_nanos() as u64, Ordering::AcqRel);
    while matches!(self.system.advance_scheduler_tick(), TickOutcome::Advanced) {}
    self.system.run_until_idle();
  }

  fn child(&mut self) -> Option<ActorRef> {
    let answer = self.supervisor.ask(GetCurrentChild);
    self.system.run_until_idle();
    let answer = answer.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
    answer.downcast_ref::<CurrentChild>().expect("the current child").actor_ref().cloned()
  }

  fn restart_count(&mut self) -> u32 {
    let answer = self.supervisor.ask(GetRestartCount);
    self.system.run_until_idle();
    let answer = answer.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
    answer.downcast_ref::<RestartCount>().expect("the restart count").count()
  }

  /// Ends the first child and waits for the second one.
  fn restart_child(&mut self, options: Options) {
    let first = self.child().expect("the supervisor starts a child");
    match options.builder {
      | Builder::OnStop => first.tell(PoisonPill, self.system.dead_letters()),
      | Builder::OnFailure => first.tell("fail", self.system.dead_letters()),
    }
    self.system.run_until_idle();
    // The random factor makes the back-off at most twice as long as the minimum. Its
    // timer and its rounding up to a tick take one more tick each.
    for _ in 0..=2 * TICKS_PER_UNIT * options.min_backoff + 2 {
      if self.child().is_some_and(|child| child != first) {
        return;
      }
      self.tick();
    }
    panic!("the supervisor did not restart its child: {options:?}");
  }

  /// Which reset of the restart count the supervisor makes.
  fn observe_reset(&mut self, options: Options) -> BackoffReset {
    self.restart_child(options);
    assert_eq!(self.restart_count(), 1, "one restart is counted: {options:?}");
    for ticks in 1..=TICKS_PER_UNIT * (LONGEST_RESET + 1) {
      self.tick();
      if self.restart_count() == 0 {
        return BackoffReset::AutoReset(ticks / TICKS_PER_UNIT);
      }
    }
    self.supervisor.tell(Reset, self.system.dead_letters());
    self.system.run_until_idle();
    assert_eq!(self.restart_count(), 0, "a manual reset sets the count back: {options:?}");
    BackoffReset::ManualReset
  }
}

struct World {
  options: Options,
  outcome: Outcome,
}

impl World {
  const fn new() -> Self {
    Self {
      options: Options {
        builder: Builder::OnStop,
        min_backoff: 1,
        max_backoff: 1,
        random_factor: Factor::Zero,
        reset: ConfiguredReset::Unset,
      },
      outcome: Outcome::NotBuilt,
    }
  }

  fn build(&mut self) {
    self.outcome = match self.options.props() {
      | Ok(props) => Outcome::Accepted(Supervised::new(props).observe_reset(self.options)),
      | Err(error) => Outcome::Refused(self.options.rule(error)),
    };
  }

  fn apply(&mut self, action: &str, step: &dyn StepView) -> ReplayResult {
    match action {
      | "configure" => {
        self.options = Options {
          builder: pick(step, "builder")?,
          min_backoff: pick(step, "minBackoff")?,
          max_backoff: pick(step, "maxBackoff")?,
          random_factor: pick(step, "randomFactor")?,
          reset: pick(step, "reset")?,
        };
        self.outcome = Outcome::NotBuilt;
      },
      | "build"
      | "mutantChecksFactorFirst"
      | "mutantDefaultsToManualReset"
      | "mutantExcludesOne"
      | "mutantRefusesMinusZero"
      | "mutantAcceptsNotANumber"
      | "mutantIgnoresResetBounds" => self.build(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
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
  compared: BTreeSet<(Options, Outcome)>,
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
    self.compared.insert((world.options, system));
    if model != system {
      self.current = None;
      self.divergences.push(Divergence { step: self.step, action: self.action.clone(), model, system });
    }
  }
}

struct OptionsDriver(Rc<RefCell<Walks>>);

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

impl State<OptionsDriver> for Compared {
  fn from_driver(driver: &OptionsDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(WalksHandle(Rc::clone(&driver.0))))
  }
}

impl ReplayDriver for OptionsDriver {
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

impl Driver for OptionsDriver {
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
      main: Some("backoff_options_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = OptionsDriver(Rc::clone(&walks));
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
  assert!(walks.divergences.is_empty(), "the supervisor left the model: {:#?}", walks.divergences);
  for builder in [Builder::OnStop, Builder::OnFailure] {
    let of_builder = || walks.compared.iter().filter(move |(options, _)| options.builder == builder);
    let outcomes: BTreeSet<_> = of_builder().map(|(_, outcome)| *outcome).collect();
    let expected = [
      Outcome::NotBuilt,
      Outcome::Accepted(BackoffReset::ManualReset),
      Outcome::Accepted(BackoffReset::AutoReset(1)),
      Outcome::Accepted(BackoffReset::AutoReset(2)),
      Outcome::Refused(Rule::MinBackoff),
      Outcome::Refused(Rule::MaxBackoff),
      Outcome::Refused(Rule::RandomFactor),
      Outcome::Refused(Rule::ResetBackoff),
    ];
    assert_eq!(outcomes, BTreeSet::from(expected), "{builder:?}: every outcome is compared");
  }
  let factors = |judged: fn(&Outcome) -> bool| -> BTreeSet<Factor> {
    walks.compared.iter().filter(|(_, outcome)| judged(outcome)).map(|(options, _)| options.random_factor).collect()
  };
  let refused = [
    Factor::NotANumber,
    Factor::MinusInfinity,
    Factor::JustBelowZero,
    Factor::JustAboveOne,
    Factor::Largest,
    Factor::PlusInfinity,
  ];
  assert_eq!(factors(|outcome| *outcome == Outcome::Refused(Rule::RandomFactor)), BTreeSet::from(refused));
  let accepted = [Factor::MinusZero, Factor::Zero, Factor::JustAboveZero, Factor::JustBelowOne, Factor::One];
  assert_eq!(factors(|outcome| matches!(outcome, Outcome::Accepted(_))), BTreeSet::from(accepted));
}

/// Whether the outcomes of the model and of the system differ as a mutant makes them.
type Parting<'a> = &'a dyn Fn(Outcome, Outcome) -> bool;

/// Each broken check parts from the supervisor at its own step, in the outcome that it
/// gets wrong.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let refuses_factor = |outcome: Outcome| outcome == Outcome::Refused(Rule::RandomFactor);
  let accepts = |outcome: Outcome| matches!(outcome, Outcome::Accepted(_));
  let mutants: [(&str, &str, Parting<'_>); 6] = [
    ("mutantStepChecksFactorFirst", "mutantChecksFactorFirst", &|model, system| {
      refuses_factor(model) && matches!(system, Outcome::Refused(Rule::MinBackoff | Rule::MaxBackoff))
    }),
    ("mutantStepDefaultsToManualReset", "mutantDefaultsToManualReset", &|model, system| {
      model == Outcome::Accepted(BackoffReset::ManualReset)
        && matches!(system, Outcome::Accepted(BackoffReset::AutoReset(_)))
    }),
    ("mutantStepExcludesOne", "mutantExcludesOne", &|model, system| refuses_factor(model) && accepts(system)),
    ("mutantStepRefusesMinusZero", "mutantRefusesMinusZero", &|model, system| refuses_factor(model) && accepts(system)),
    ("mutantStepAcceptsNotANumber", "mutantAcceptsNotANumber", &|model, system| {
      accepts(model) && refuses_factor(system)
    }),
    ("mutantStepIgnoresResetBounds", "mutantIgnoresResetBounds", &|model, system| {
      accepts(model) && system == Outcome::Refused(Rule::ResetBackoff)
    }),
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
fn backoff_options_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn backoff_options_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn backoff_options_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn backoff_options_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

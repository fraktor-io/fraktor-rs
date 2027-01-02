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

//! Values of the user whose `Drop` panics while a blueprint of `ActorSource`, `ActorSink` or `ActorFlow`,
//! or its stage, lets go of them (#4178), also while the conversion of the target panics (#4224).
//!
//! Two panics at once end the process, so every regression test runs in a child process.
//!
//! Also replays `specs/boundary/actor_ref_stage_drop_boundary.qnt` against the real builders.

extern crate fraktor_actor;

mod dsl_graph {
  mod connect;

  pub(super) use connect::connect;
}

mod actor_ref_drop {
  mod bench;
  mod brittle;
  mod first_difference;
  mod stand_ins;

  pub(super) use bench::{Bench, Builder, Shown, Told, Way};
  pub(super) use brittle::{Bombs, Capture, DROP_PANIC};
  pub(super) use first_difference::{Difference, WatchedDriver};
}

use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, io,
  process::{Command, Output},
  rc::Rc,
};

use fraktor_stream_kernel::kernel::operators::OverflowStrategy;
use fraktor_stream_typed_kernel::actor_source::ActorSource;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use actor_ref_drop::{Bench, Bombs, Builder, Capture, Difference, Shown, Told, WatchedDriver, Way, DROP_PANIC};

const SPEC: &str = "specs/boundary/actor_ref_stage_drop_boundary.qnt";
const MAIN: &str = "actor_ref_stage_drop_boundary";
const SEED: &str = "0x4178";
/// Enough walks for every blueprint to go on every way with every arming.
const WALKS: (usize, usize) = (90, 12);
/// Enough walks for a broken model to show itself at every builder on every way.
const WALKS_OF_MUTANT: (usize, usize) = (200, 1);
const IN_CHILD: &str = "FRAKTOR_ACTOR_REF_DROP_CHILD";

const BUILDERS: [Builder; 5] =
  [Builder::PlainSource, Builder::AckSource, Builder::PlainSink, Builder::AckSink, Builder::AskFlow];
const WAYS: [Way; 6] =
  [Way::Refused, Way::ConversionFails, Way::Discarded, Way::Unwound, Way::Completed, Way::FunctionFails];

/// Every builder with the ways that its blueprints go.
fn every_way() -> impl Iterator<Item = (Builder, Way)> {
  let all = BUILDERS.into_iter().flat_map(|builder| WAYS.map(|way| (builder, way)));
  all.filter(|(builder, way)| match builder {
    // It has no target to convert.
    | Builder::PlainSource => *way != Way::ConversionFails,
    // The model has the blueprint of a flow only.
    | Builder::AskFlow => !matches!(way, Way::Completed | Way::FunctionFails),
    | _ => true,
  })
}

/// The values that go when a blueprint of `builder` goes on `way`.
fn captures(builder: Builder, way: Way) -> BTreeSet<Capture> {
  let handled = (way == Way::FunctionFails).then_some(Capture::Handled);
  builder.captures().iter().copied().chain(handled).collect()
}

/// What is heard on `way`, whatever the drops do.
const fn reason(way: Way) -> Told {
  match way {
    | Way::Refused => Told::Refusal,
    | Way::ConversionFails => Told::ConversionPanic,
    | Way::Discarded | Way::Completed => Told::Nothing,
    | Way::Unwound => Told::OwnerPanic,
    | Way::FunctionFails => Told::FunctionPanic,
  }
}

/// Runs the test `name` of this binary again in a child process.
fn child(name: &str) -> Output {
  Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again")
}

fn is_child() -> bool {
  env::var_os(IN_CHILD).is_some()
}

/// Lets a blueprint of `builder` go on `way` in a child process, which must come to its end by itself.
fn assert_survives(name: &str, builder: Builder, way: Way) {
  if is_child() {
    let all = captures(builder, way);
    let expected = Shown { told: reason(way), dropped: all.clone() };
    assert_eq!(Bench::new().let_go(builder, way, all), expected, "{builder:?} {way:?}");
    return;
  }
  let output = child(name);
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// One test for each builder and way, so that each shows its own verdict.
macro_rules! survives {
  ($($name:ident: $builder:ident $way:ident,)*) => {
    $(#[test]
    fn $name() {
      assert_survives(stringify!($name), Builder::$builder, Way::$way);
    })*
  };
}

survives! {
  a_plain_source_refuses_backpressure: PlainSource Refused,
  an_acknowledging_source_refuses_its_target: AckSource Refused,
  a_plain_sink_refuses_its_target: PlainSink Refused,
  an_acknowledging_sink_refuses_its_target: AckSink Refused,
  an_ask_flow_refuses_its_target: AskFlow Refused,
  the_target_of_an_acknowledging_source_panics: AckSource ConversionFails,
  the_target_of_a_plain_sink_panics: PlainSink ConversionFails,
  the_target_of_an_acknowledging_sink_panics: AckSink ConversionFails,
  the_target_of_an_ask_flow_panics: AskFlow ConversionFails,
  an_ask_flow_is_discarded: AskFlow Discarded,
  an_ask_flow_unwinds: AskFlow Unwound,
  a_plain_source_is_discarded: PlainSource Discarded,
  a_plain_source_unwinds: PlainSource Unwound,
  a_plain_source_completes: PlainSource Completed,
  the_matcher_of_a_plain_source_panics: PlainSource FunctionFails,
  an_acknowledging_source_is_discarded: AckSource Discarded,
  an_acknowledging_source_unwinds: AckSource Unwound,
  an_acknowledging_source_completes: AckSource Completed,
  the_matcher_of_an_acknowledging_source_panics: AckSource FunctionFails,
  a_plain_sink_is_discarded: PlainSink Discarded,
  a_plain_sink_unwinds: PlainSink Unwound,
  a_plain_sink_completes: PlainSink Completed,
  the_failure_function_of_a_plain_sink_panics: PlainSink FunctionFails,
  an_acknowledging_sink_is_discarded: AckSink Discarded,
  an_acknowledging_sink_unwinds: AckSink Unwound,
  an_acknowledging_sink_completes: AckSink Completed,
  the_comparison_of_an_acknowledging_sink_panics: AckSink FunctionFails,
}

/// Negative control of the child processes: a real blueprint outlives the same two values that end the
/// process side by side in one closure, as the builders held them.
#[test]
fn two_values_in_one_closure_end_the_process() {
  if is_child() {
    let all = captures(Builder::PlainSource, Way::Discarded);
    let bombs = Bombs::new(all.clone());
    let matchers = || (bombs.of(Capture::CompletionMatcher), bombs.of(Capture::FailureMatcher));
    let (completion, failure) = matchers();
    let completes = move |_: &u32| {
      completion.stay();
      false
    };
    let fails = move |_: &u32| {
      failure.stay();
      None
    };
    drop(ActorSource::actor_ref(completes, fails, 1, OverflowStrategy::Fail));
    assert_eq!(bombs.take_dropped(), all, "the blueprint drops both");
    let (completion, failure) = matchers();
    let unguarded: Box<dyn Fn()> = Box::new(move || {
      completion.stay();
      failure.stay();
    });
    drop(unguarded);
    return;
  }
  let output = child("two_values_in_one_closure_end_the_process");
  let stderr = String::from_utf8_lossy(&output.stderr);
  // An abort is a signal on Unix, and an exit code elsewhere. The texts below tell it from a failed assertion.
  #[cfg(unix)]
  assert!(output.status.code().is_none(), "no signal ended the child, but {}:\n{stderr}", output.status);
  #[cfg(not(unix))]
  assert!(!output.status.success(), "the child came to its end by itself:\n{stderr}");
  assert_eq!(stderr.matches(DROP_PANIC).count(), 4, "every drop panics:\n{stderr}");
  assert!(stderr.contains("panic in a destructor during cleanup"), "the panics meet:\n{stderr}");
}

/// The blueprints that a replay has let go.
type Taken = BTreeSet<(Builder, Way, BTreeSet<Capture>)>;

/// A builder and the way that its blueprint goes, as the model picks them.
#[derive(Clone, Copy, Deserialize)]
struct Lane {
  builder: Builder,
  way: Way,
}

/// What the model lets go: the drops of the values in `armed` panic.
#[derive(Deserialize)]
struct Blueprint {
  lane: Lane,
  armed: BTreeSet<Capture>,
}

struct BlueprintDriver {
  bench: Bench,
  shown: Shown,
  taken: Rc<RefCell<Taken>>,
}

impl BlueprintDriver {
  fn new(taken: &Rc<RefCell<Taken>>) -> Self {
    Self::on(Bench::new(), taken)
  }

  fn on(bench: Bench, taken: &Rc<RefCell<Taken>>) -> Self {
    Self { bench, shown: Shown::UNTOLD, taken: Rc::clone(taken) }
  }
}

/// What the model has picked for `name`.
fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for BlueprintDriver {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action == "init" {
      self.shown = Shown::UNTOLD;
      return Ok(());
    }
    let (Lane { builder, way }, armed) = match action {
      | "step" => {
        let Blueprint { lane, armed } = picked(step, "blueprint")?;
        (lane, armed)
      },
      | "mutantPanicsMeet" | "mutantDropIsHeard" | "mutantReasonIsLost" => {
        let lane: Lane = picked(step, "lane")?;
        (lane, captures(lane.builder, lane.way))
      },
      | "mutantValueStays" => (picked(step, "lane")?, BTreeSet::from([picked(step, "leaked")?])),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    self.shown = self.bench.let_go(builder, way, armed.clone());
    self.taken.borrow_mut().insert((builder, way, armed));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Shown> {
    State::from_driver(self)
  }
}

impl State<BlueprintDriver> for Shown {
  fn from_driver(driver: &BlueprintDriver) -> QuintResult<Self> {
    Ok(driver.shown.clone())
  }
}

impl Driver for BlueprintDriver {
  type State = Shown;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay<D>(mode: ReplayMode, step: &str, (samples, steps): (usize, usize), driver: D)
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{step}: {error:#}"));
}

fn matches_the_spec(mode: ReplayMode) {
  let taken = Rc::default();
  replay(mode, "step", WALKS, BlueprintDriver::new(&taken));
  let mut every = Taken::new();
  for (builder, way) in every_way() {
    let all = captures(builder, way);
    every.extend(all.iter().map(|only| (builder, way, BTreeSet::from([*only]))));
    every.extend([(builder, way, BTreeSet::new()), (builder, way, all)]);
  }
  assert_eq!(*taken.borrow(), every, "the walks let every blueprint go on every way with every arming");
}

/// A broken model, whether it breaks `way`, and what turns the state behind its broken action into
/// the real one.
type Mutant = (&'static str, fn(Way) -> bool, fn(&mut Shown, &Shown));

/// Whether somebody hears of `way`, so that a broken model can lose it.
fn is_heard(way: Way) -> bool {
  reason(way) != Told::Nothing
}

const MUTANTS: [Mutant; 4] = [
  (
    "mutantPanicsMeet",
    |_| true,
    |model, real| {
      assert_eq!(*model, Shown::UNTOLD);
      model.clone_from(real);
    },
  ),
  (
    "mutantDropIsHeard",
    |_| true,
    |model, real| {
      assert_eq!(model.told, Told::DropPanic);
      model.told = real.told;
    },
  ),
  (
    "mutantValueStays",
    |_| true,
    |model, real| {
      let leaked: Vec<Capture> = real.dropped.difference(&model.dropped).copied().collect();
      assert_eq!(leaked.len(), 1, "one value stays");
      model.dropped.extend(leaked);
    },
  ),
  ("mutantReasonIsLost", is_heard, |model, real| {
    assert_eq!(model.told, Told::Nothing);
    model.told = real.told;
  }),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (action, breaks, repair) in MUTANTS {
    let taken = Rc::default();
    let (watched, found) = WatchedDriver::new(BlueprintDriver::new(&taken));
    replay(mode, action, WALKS_OF_MUTANT, watched);
    let found: Vec<Difference<Shown>> = found();
    assert_eq!(found.len(), WALKS_OF_MUTANT.0, "every walk leaves the model at {action}");
    for first in found {
      let real = first.rust.clone();
      assert!(
        first.is_after(action) && first.is_only(|model| repair(model, &real)),
        "{action} differs in another way: the model has {:?}, and the blueprint has {:?}",
        first.model,
        first.rust
      );
      assert!(real.told != Told::DropPanic && !real.dropped.is_empty(), "{action}: {real:?}");
    }
    let shown: BTreeSet<(Builder, Way)> = taken.borrow().iter().map(|(builder, way, _)| (*builder, *way)).collect();
    let every: BTreeSet<(Builder, Way)> = every_way().filter(|(_, way)| breaks(*way)).collect();
    assert_eq!(shown, every, "{action} shows itself at every builder on every way that it breaks");
  }
}

/// A stage that swallows the panic of the failure function breaks the contract, and the real observation shows it:
/// the function has run, and nobody reports anything.
fn rejects_a_stage_that_swallows_its_failure(mode: ReplayMode) {
  let taken = Rc::default();
  let (watched, found) = WatchedDriver::new(BlueprintDriver::on(Bench::swallowing(), &taken));
  replay(mode, "step", WALKS, watched);
  let found: Vec<Difference<Shown>> = found();
  assert!(!found.is_empty(), "no walk lets a failing plain sink go");
  for first in found {
    let real = first.rust.clone();
    assert_eq!((first.model.told, real.told), (Told::FunctionPanic, Told::Nothing), "only the report is lost");
    assert!(first.is_after("step") && first.is_only(|model| model.told = real.told), "{:?} {real:?}", first.model);
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_ref_stage_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_ref_stage_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn actor_ref_stage_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn actor_ref_stage_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_ref_stage_drop_rejects_a_swallowed_failure() {
  rejects_a_stage_that_swallows_its_failure(mode());
}

#[test]
fn actor_ref_stage_drop_rejects_a_swallowed_failure_on_the_cached_walks() {
  rejects_a_stage_that_swallows_its_failure(ReplayMode::Cache);
}

#[test]
fn a_swallowed_failure_is_no_report() {
  let all = captures(Builder::PlainSink, Way::FunctionFails);
  let shown = Bench::swallowing().let_go(Builder::PlainSink, Way::FunctionFails, BTreeSet::new());
  assert_eq!(shown, Shown { told: Told::Nothing, dropped: all });
}

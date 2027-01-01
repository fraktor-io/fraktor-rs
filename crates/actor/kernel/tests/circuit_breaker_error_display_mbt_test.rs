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

//! A callback of a circuit breaker returns an error whose `Display` panics, and whose `Drop` panics
//! while the breaker still owns it (#4148).
//!
//! Two panics at once end the process, so every regression test runs in a child process.
//!
//! Also replays `specs/boundary/circuit_breaker_error_display_boundary.qnt` against the callbacks of
//! real circuit breakers.

mod support {
  mod breaker_failures;
  mod first_difference;

  pub(super) use breaker_failures::{drop_quietly, return_error, Heard, Site, Told, DROP_PANIC, TEXT, TEXT_PANIC};
  pub(super) use first_difference::{Difference, WatchedDriver};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::env;
use std::fmt;
use std::io;
use std::process::Command;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{drop_quietly, return_error, Difference, Heard, Site, Told, WatchedDriver, DROP_PANIC, TEXT, TEXT_PANIC};

const SPEC: &str = "specs/boundary/circuit_breaker_error_display_boundary.qnt";
const MAIN: &str = "circuit_breaker_error_display_boundary";
const SEED: &str = "0x4148";
/// Enough walks for every callback to return every kind of error.
const WALKS: (usize, usize) = (60, 12);
/// Enough walks for a broken model to show itself at every callback.
const WALKS_OF_MUTANT: (usize, usize) = (60, 1);
const IN_CHILD: &str = "FRAKTOR_CIRCUIT_BREAKER_ERROR_DISPLAY_CHILD";

const SITES: [Site; 9] = [
  Site::OnOpen,
  Site::OnHalfOpen,
  Site::OnClose,
  Site::OnCallBreakerOpen,
  Site::OnCallSuccess,
  Site::OnCallFailure,
  Site::OnCallTimeout,
  Site::JudgedResult,
  Site::JudgedTimeout,
];

/// How the error of a callback behaves.
#[derive(Clone, Copy, Debug)]
struct Case {
  display_panics: bool,
  drop_panics: bool,
  /// The user keeps a copy, so the breaker is not the last owner.
  is_kept: bool,
  /// The error was raised around another one, whose `Drop` panics as well.
  has_cause: bool,
}

/// An error of the user.
#[derive(Debug)]
struct Brittle {
  display_panics: bool,
  drop_panics: bool,
  drops: Arc<AtomicUsize>,
}

impl fmt::Display for Brittle {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    assert!(!self.display_panics, "{TEXT_PANIC}");
    formatter.write_str(TEXT)
  }
}

impl Drop for Brittle {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    assert!(!self.drop_panics, "{DROP_PANIC}");
  }
}

/// What an error of a callback has shown outside. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Shown {
  told: Told,
  dropped: usize,
  goes_on: bool,
  caller_panics: usize,
}

/// Lets the callback at `site` return the error of `case`, and tells what it has shown.
fn report(site: Site, case: Case) -> Shown {
  let drops = Arc::new(AtomicUsize::new(0));
  let brittle = |display_panics| Brittle { display_panics, drop_panics: case.drop_panics, drops: Arc::clone(&drops) };
  let mut error = ActorError::custom(brittle(case.display_panics));
  if case.has_cause {
    error = error.with_cause(ActorError::custom(brittle(false)));
  }
  let kept = case.is_kept.then(|| error.clone());
  let Heard { told, goes_on, caller_panics } = return_error(site, error);
  let shown = Shown { told, dropped: drops.load(Ordering::SeqCst), goes_on, caller_panics };
  drop_quietly(kept);
  shown
}

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Lets the callback at each of `sites` return an error whose `Display` and `Drop` panic.
fn assert_tells_panic_of_text(name: &str, sites: &[Site], has_cause: bool) {
  in_a_child_process(name, || {
    for site in sites {
      let case = Case { display_panics: true, drop_panics: true, is_kept: false, has_cause };
      let expected =
        Shown { told: Told::TextPanic, dropped: 1 + usize::from(has_cause), goes_on: true, caller_panics: 0 };
      assert_eq!(report(*site, case), expected, "{site:?}");
    }
  });
}

#[test]
fn an_error_of_an_open_listener() {
  assert_tells_panic_of_text("an_error_of_an_open_listener", &[Site::OnOpen], false);
}

#[test]
fn an_error_of_any_other_listener() {
  assert_tells_panic_of_text("an_error_of_any_other_listener", &SITES[1..7], false);
}

#[test]
fn an_error_of_the_judgment_of_a_timeout() {
  assert_tells_panic_of_text("an_error_of_the_judgment_of_a_timeout", &[Site::JudgedTimeout], false);
}

#[test]
fn an_error_of_the_judgment_of_a_result() {
  assert_tells_panic_of_text("an_error_of_the_judgment_of_a_result", &[Site::JudgedResult], false);
}

/// The error and the one below it go one by one.
#[test]
fn an_error_that_was_raised_around_another_one() {
  assert_tells_panic_of_text("an_error_that_was_raised_around_another_one", &SITES, true);
}

/// The errors that a replay has let the callbacks return.
type Taken = BTreeSet<(Site, bool, bool, bool)>;

struct BreakerDriver {
  shown: Shown,
  taken: Rc<RefCell<Taken>>,
}

/// What no callback has shown yet.
const UNTOLD: Shown = Shown { told: Told::Nothing, dropped: 0, goes_on: false, caller_panics: 0 };

/// What the model has picked for `name`, or `fixed` where the action leaves no choice.
fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str, fixed: Option<T>) -> QuintResult<T> {
  match (step.nondet_pick(name), fixed) {
    | (Some(value), _) => Ok(T::deserialize(value.clone())?),
    | (None, Some(fixed)) => Ok(fixed),
    | (None, None) => Err(io::Error::other(format!("missing nondet pick `{name}`")).into()),
  }
}

impl ReplayDriver for BreakerDriver {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    // What a broken action fixes instead of picking it.
    let (display, drop, kept) = match action {
      | "init" => {
        self.shown = UNTOLD;
        return Ok(());
      },
      | "step" => (None, None, None),
      | "mutantPanicsMeet" | "mutantDropHidesText" | "mutantTextPanicIsLost" | "mutantTextPanicFailsCaller" => {
        (Some(true), Some(true), Some(false))
      },
      | "mutantErrorStays" => (None, Some(true), Some(false)),
      | "mutantKeptErrorGoes" => (None, Some(true), Some(true)),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    let site = picked(step, "site", None)?;
    let case = Case {
      display_panics: picked(step, "displayPanics", display)?,
      drop_panics: picked(step, "dropPanics", drop)?,
      is_kept: picked(step, "isKept", kept)?,
      has_cause: false,
    };
    self.shown = report(site, case);
    self.taken.borrow_mut().insert((site, case.display_panics, case.drop_panics, case.is_kept));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Shown> {
    State::from_driver(self)
  }
}

impl State<BreakerDriver> for Shown {
  fn from_driver(driver: &BreakerDriver) -> QuintResult<Self> {
    Ok(driver.shown)
  }
}

impl Driver for BreakerDriver {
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
  replay(mode, "step", WALKS, BreakerDriver { shown: UNTOLD, taken: Rc::clone(&taken) });
  let mut every = Taken::new();
  for site in SITES {
    for bits in 0..8 {
      every.insert((site, bits & 1 != 0, bits & 2 != 0, bits & 4 != 0));
    }
  }
  assert_eq!(*taken.borrow(), every, "the walks let every callback return every kind of error");
}

/// A broken model, and what turns the state behind its broken action into the one of the breaker.
type Mutant = (&'static str, fn(&mut Shown));

const MUTANTS: [Mutant; 6] = [
  ("mutantPanicsMeet", |shown| {
    assert_eq!((shown.told, shown.goes_on), (Told::Nothing, false));
    (shown.told, shown.goes_on) = (Told::TextPanic, true);
  }),
  ("mutantDropHidesText", |shown| {
    assert_eq!(shown.told, Told::DropPanic);
    shown.told = Told::TextPanic;
  }),
  ("mutantTextPanicIsLost", |shown| {
    assert_eq!(shown.told, Told::Nothing);
    shown.told = Told::TextPanic;
  }),
  ("mutantErrorStays", |shown| {
    assert_eq!(shown.dropped, 0);
    shown.dropped = 1;
  }),
  ("mutantKeptErrorGoes", |shown| {
    assert_eq!(shown.dropped, 1);
    shown.dropped = 0;
  }),
  ("mutantTextPanicFailsCaller", |shown| {
    assert_eq!(shown.caller_panics, 1);
    shown.caller_panics = 0;
  }),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (action, repair) in MUTANTS {
    let taken = Rc::default();
    let (watched, found) = WatchedDriver::new(BreakerDriver { shown: UNTOLD, taken: Rc::clone(&taken) });
    replay(mode, action, WALKS_OF_MUTANT, watched);
    let found: Vec<Difference<Shown>> = found();
    assert_eq!(found.len(), WALKS_OF_MUTANT.0, "every walk leaves the model at {action}");
    for first in found {
      assert!(
        first.is_after(&[action]) && first.is_only(repair),
        "{action} differs in another way in `{}`: the model has {:?}, and the breaker has {:?}",
        first.context,
        first.model,
        first.rust
      );
    }
    let sites: BTreeSet<Site> = taken.borrow().iter().map(|(site, ..)| *site).collect();
    assert_eq!(sites, BTreeSet::from(SITES), "{action} shows itself at every callback");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn circuit_breaker_error_display_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn circuit_breaker_error_display_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn circuit_breaker_error_display_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn circuit_breaker_error_display_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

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

//! Replays `crates/actor/kernel/specs/boundary/unreported_failure_drop_boundary.qnt` on the places of
//! [`unreported_failure_drop_test`](super::unreported_failure_drop_test), each in a child process
//! (#3992).
//!
//! | spec | the kernel |
//! |---|---|
//! | `failAny`, `failAt` | the walk picks a place, and whether the drop of a failure panics |
//! | `settle` and each mutant | a child process fails at that place and tells what it has shown |

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::rc::Rc;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::cell::RefCell;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::unreported_failure_drop_test::{Raised, Shown, Site, SLOTS};
use crate::kernel::tests::{assert_all_rejected, rejected_as_named};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/unreported_failure_drop_boundary.qnt";
const MAIN: &str = "unreported_failure_drop_boundary";
const SEED: &str = "0x3992";
const WALKS: (usize, usize) = (900, 3);
const MUTANT_WALKS: (usize, usize) = (20, 2);

/// The failures that a walk picks.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "camelCase")]
struct Case {
  site: Site,
  drop_panics: bool,
}

/// The part of `State` of the model that the kernel shows.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Shown,
}

const NOTHING: Shown = Shown { dropped: 0, handed_on: 0, raised: Raised::NoPanic };

struct PlaceDriver {
  case: Option<Case>,
  shown: Shown,
  /// What each place has shown. A walk that comes to one again gets the same.
  places: Rc<RefCell<BTreeMap<Case, Shown>>>,
}

impl PlaceDriver {
  fn new() -> Self {
    Self { case: None, shown: NOTHING, places: Rc::default() }
  }
}

impl State<PlaceDriver> for Seen {
  fn from_driver(driver: &PlaceDriver) -> Result<Self> {
    Ok(Self { state: driver.shown })
  }
}

impl ReplayDriver for PlaceDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => (self.case, self.shown) = (None, NOTHING),
      | "failAny" | "failAt" => {
        let failure = step.nondet_pick("failure").ok_or_else(|| io::Error::other("the walk picks no failure"))?;
        self.case = Some(Case::deserialize(failure.clone())?);
      },
      | action if action == "settle" || action.starts_with("mutant") => {
        let case = self.case.clone().ok_or_else(|| io::Error::other("the walk has no failure"))?;
        let mut places = self.places.borrow_mut();
        self.shown = *places.entry(case.clone()).or_insert_with(|| case.site.show_in_a_child(case.drop_panics));
      },
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PlaceDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay<D>(mode: ReplayMode, step: &str, (samples, steps): (usize, usize), driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(MAIN.to_string()),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(samples),
    max_steps: Some(steps),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("{MAIN} {step}"), gen_config };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = PlaceDriver::new();
  let places = Rc::clone(&driver.places);
  let outcome = replay(mode, "step", WALKS, driver);
  let places = places.borrow();
  let panicked: Vec<_> = places.iter().filter(|(_, shown)| shown.raised != Raised::NoPanic).collect();
  assert!(outcome.is_ok(), "the kernel leaves the model at {panicked:?}: {:#}", outcome.unwrap_err());
  let every: BTreeSet<_> = Site::all()
    .into_iter()
    .flat_map(|site| [false, true].map(|drop_panics| Case { site: site.clone(), drop_panics }))
    .collect();
  assert!(places.keys().eq(&every), "the walks come to every place");
}

/// How a place that drops its failures plainly differs from the kernel: the panic of the drop leaves
/// it, and `work_lost` is the work that no longer goes on.
fn drops_plainly(model: &Seen, kernel: &Seen, work_lost: usize) -> bool {
  let corrected = Shown { handed_on: model.state.handed_on + work_lost, raised: Raised::NoPanic, ..model.state };
  model.state.raised == Raised::ByDrop && model.state.dropped == 1 && kernel.state == corrected
}

type Differs = fn(&Seen, &Seen) -> bool;

const ONLY_THE_PANIC: Differs = |model, kernel| drops_plainly(model, kernel, 0);
const THE_PANIC_AND_THE_WORK: Differs = |model, kernel| drops_plainly(model, kernel, 1);

/// The broken pass stops at the first slot that refuses, whose failure is the only one. The kernel
/// gives each slot its turn.
const THE_REST_OF_THE_PASS: Differs = |model, kernel| {
  let (broken, whole) = (model.state, kernel.state);
  (broken.raised, broken.dropped, whole.raised) == (Raised::ByDrop, 1, Raised::NoPanic)
    && whole.dropped + whole.handed_on == SLOTS
    && broken.handed_on <= whole.handed_on
};

/// A broken version of the model for each place, with what the kernel does instead.
const MUTANTS: [(&str, Differs); 36] = [
  ("FailureBehindSystem", ONLY_THE_PANIC),
  ("TaskFailureBehindSystem", ONLY_THE_PANIC),
  ("InternalTicketRefused", THE_PANIC_AND_THE_WORK),
  ("InternalTicketPanics", THE_PANIC_AND_THE_WORK),
  ("ParkedPass", THE_REST_OF_THE_PASS),
  ("TicketBehindEnd", ONLY_THE_PANIC),
  ("MailboxBehindClose", ONLY_THE_PANIC),
  ("RunWithoutSender", ONLY_THE_PANIC),
  ("TicketRetry", THE_PANIC_AND_THE_WORK),
  ("MailboxRetry", THE_PANIC_AND_THE_WORK),
  ("WaitingTaskRetry", THE_PANIC_AND_THE_WORK),
  ("TaskRetry", ONLY_THE_PANIC),
  ("TaskRefusedTwice", ONLY_THE_PANIC),
  ("TerminationTaskRefused", ONLY_THE_PANIC),
  ("UndelayedTaskRefused", ONLY_THE_PANIC),
  ("KeptTicketBehindEnd", ONLY_THE_PANIC),
  ("KeptMailboxBehindSystem", ONLY_THE_PANIC),
  ("LostMailbox", ONLY_THE_PANIC),
  ("DetourProbe", ONLY_THE_PANIC),
  ("RegistrationBehindSystem", ONLY_THE_PANIC),
  ("UnregisterBehindRegister", ONLY_THE_PANIC),
  ("DeadlineAtEnd", THE_PANIC_AND_THE_WORK),
  ("GatherNotice", THE_PANIC_AND_THE_WORK),
  ("TailChopNotice", THE_PANIC_AND_THE_WORK),
  ("DriverLog", THE_PANIC_AND_THE_WORK),
  ("CloseTaskWithoutLog", THE_PANIC_AND_THE_WORK),
  ("CloseTaskBehindSystem", THE_PANIC_AND_THE_WORK),
  ("BoundaryClose", ONLY_THE_PANIC),
  ("HeldMessages", THE_PANIC_AND_THE_WORK),
  ("CreationReplaced", ONLY_THE_PANIC),
  ("StopFailureReplaced", ONLY_THE_PANIC),
  ("Snapshot", ONLY_THE_PANIC),
  ("SetState", ONLY_THE_PANIC),
  ("RestartedByPanic", THE_PANIC_AND_THE_WORK),
  ("RestartedByError", THE_PANIC_AND_THE_WORK),
  ("RestartedBehindChild", THE_PANIC_AND_THE_WORK),
];

fn rejects_each_mutant(mode: ReplayMode) {
  assert_all_rejected(MUTANTS.map(|(mutant, differs)| {
    let action = format!("mutant{mutant}");
    rejected_as_named(mutant, PlaceDriver::new(), Some(&action), differs, |driver| {
      replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS, driver)
    })
  }));
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
fn unreported_failure_drop_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn unreported_failure_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unreported_failure_drop_matches_quint_spec() {
  matches_the_model(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unreported_failure_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

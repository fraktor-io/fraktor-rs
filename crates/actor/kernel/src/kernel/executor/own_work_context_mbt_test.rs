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

//! Replays `crates/actor/kernel/specs/boundary/own_work_context_boundary.qnt` on real systems whose
//! contexts are named by the host, by the boundary alone, or by nobody (#3952).
//!
//! | spec | the system |
//! |---|---|
//! | `entersReceive`, `entersHook`, `entersAnswer` | the runner stops in `receive`, in `post_stop`, or in the answer to an `Identify` |
//! | `leavesFrame` | the runner goes on until the actor returns, and runs what is left |
//! | `runnerAsks`, `otherAsks` | that thread asks the executor |
//! | `dropsSystem`, `dropsDriver` | the runner drops the system, or the driver that got it |

use alloc::{
  collections::BTreeSet,
  format,
  rc::Rc,
  string::{String, ToString},
};
use core::cell::RefCell;
use std::io;

use fraktor_actor_domain::executor::PoolDrainDecision;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::own_work_context_test::{Frame, Look, Naming, Stage};
use crate::kernel::tests::{assert_all_rejected, pick_enum, rejected_as_named};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/own_work_context_boundary.qnt";
const SEED: &str = "0x3952";
const SAMPLES: usize = 60;
const STEPS: usize = 12;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
#[expect(clippy::enum_variant_names, reason = "the spec names them so")]
enum NamedBy {
  HostNames,
  BoundaryNames,
  NobodyNames,
}

impl From<NamedBy> for Naming {
  fn from(named_by: NamedBy) -> Self {
    match named_by {
      | NamedBy::HostNames => Self::Host,
      | NamedBy::BoundaryNames => Self::Boundary,
      | NamedBy::NobodyNames => Self::Nobody,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Place {
  Outside,
  InReceive,
  InHook,
  InAnswer,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Asker {
  Nobody,
  Runner,
  Other,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotAsked,
  OwnWork,
  WorkOfAnother,
  NoWork,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Ending {
  NotDropped,
  RanOthers,
  LeftOthers,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Observed {
  naming: NamedBy,
  place: Place,
  asker: Asker,
  answer: Answer,
  ending: Ending,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Observed,
}

/// What a walk has asked or dropped: the action, who names the contexts, and the place of the runner.
type Case = (String, NamedBy, Place);

#[derive(Default)]
struct Systems {
  current: Option<(Stage, Observed)>,
  cases: Rc<RefCell<BTreeSet<Case>>>,
}

fn answer_of(look: Look) -> MbtResult<Answer> {
  match look {
    | Look { inside: true, drops_inside: true, decision: PoolDrainDecision::Idle } => Ok(Answer::OwnWork),
    | Look { inside: false, drops_inside: false, decision: PoolDrainDecision::WaitForWorkers } => {
      Ok(Answer::WorkOfAnother)
    },
    | Look { inside: false, drops_inside: false, decision: PoolDrainDecision::Idle } => Ok(Answer::NoWork),
    | _ => Err(io::Error::other(format!("the answers of the executor do not fit together: {look:?}")).into()),
  }
}

impl Systems {
  fn start(&mut self, naming: NamedBy) {
    let state = Observed {
      naming,
      place: Place::Outside,
      asker: Asker::Nobody,
      answer: Answer::NotAsked,
      ending: Ending::NotDropped,
    };
    self.current = Some((Stage::new(naming.into()), state));
  }

  fn act(&mut self, action: &str) -> MbtResult {
    let (stage, state) = self.current.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let is_move = matches!(action, "entersReceive" | "entersHook" | "entersAnswer" | "leavesFrame");
    if !is_move {
      self.cases.borrow_mut().insert((action.to_string(), state.naming, state.place));
    }
    (state.asker, state.answer) = (Asker::Nobody, Answer::NotAsked);
    match action {
      | "entersReceive" => {
        stage.enter(Frame::Receive);
        state.place = Place::InReceive;
      },
      | "entersHook" => {
        stage.enter(Frame::PostStop);
        state.place = Place::InHook;
      },
      | "entersAnswer" => {
        stage.enter(Frame::Identify);
        state.place = Place::InAnswer;
      },
      | "leavesFrame" => {
        stage.leave();
        state.place = Place::Outside;
      },
      | "runnerAsks" | "mutantFrameForgetsRunner" => {
        (state.asker, state.answer) = (Asker::Runner, answer_of(stage.look(&stage.runner))?);
      },
      | "otherAsks" | "mutantOtherIsTheRunner" => {
        (state.asker, state.answer) = (Asker::Other, answer_of(stage.look(&stage.other))?);
      },
      | "dropsSystem" | "mutantSystemRunsOthers" => state.ending = ending_of(stage.drop_system()),
      | "dropsDriver" | "mutantDriverRunsOthers" => state.ending = ending_of(stage.drop_driver()),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }
}

fn ending_of(ran_others: bool) -> Ending {
  if ran_others {
    Ending::RanOthers
  } else {
    Ending::LeftOthers
  }
}

impl State<Systems> for Seen {
  fn from_driver(driver: &Systems) -> MbtResult<Self> {
    let (_, state) = driver.current.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    Ok(Self { state: *state })
  }
}

impl ReplayDriver for Systems {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    match step.action_taken() {
      | "init" | "startsAgain" => {
        self.start(pick_enum(step, "naming")?);
        Ok(())
      },
      | action => self.act(action),
    }
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Systems {
  type State = Seen;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay<D>(step: &str, driver: D, mode: ReplayMode) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(String::from("own_work_context_boundary")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("own_work_context {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

/// The walks ask and drop in every kind of frame while only the boundary names the runner.
fn matches_the_model(mode: ReplayMode) {
  let driver = Systems::default();
  let cases = Rc::clone(&driver.cases);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the system leaves the model: {:#}", outcome.unwrap_err());
  let cases = cases.borrow();
  for place in [Place::Outside, Place::InReceive, Place::InHook, Place::InAnswer] {
    for action in ["runnerAsks", "otherAsks", "dropsSystem", "dropsDriver"] {
      let case = (action.to_string(), NamedBy::BoundaryNames, place);
      assert!(cases.contains(&case), "no walk takes {case:?}");
    }
  }
}

/// `state` of the system, where only the boundary names the runner and the runner is in a frame.
fn is_named_by_boundary_alone(state: Observed) -> bool {
  state.naming == NamedBy::BoundaryNames && state.place != Place::Outside
}

/// Each broken model differs in the one field that its mutation names, and nowhere else.
fn rejects_each_mutant(mode: ReplayMode) {
  type Differs = fn(&Seen, &Seen) -> bool;
  let forgets: Differs = |model, system| {
    is_named_by_boundary_alone(system.state)
      && model.state.answer == Answer::WorkOfAnother
      && system.state == Observed { answer: Answer::OwnWork, ..model.state }
  };
  let mistakes: Differs = |model, system| {
    is_named_by_boundary_alone(system.state)
      && model.state.answer == Answer::OwnWork
      && system.state == Observed { answer: Answer::WorkOfAnother, ..model.state }
  };
  let runs_others: Differs = |model, system| {
    is_named_by_boundary_alone(system.state)
      && model.state.ending == Ending::RanOthers
      && system.state == Observed { ending: Ending::LeftOthers, ..model.state }
  };
  assert_all_rejected(
    [
      ("mutantFrameForgetsRunner", "mutantStepFrameForgetsRunner", forgets),
      ("mutantOtherIsTheRunner", "mutantStepOtherIsTheRunner", mistakes),
      ("mutantSystemRunsOthers", "mutantStepSystemRunsOthers", runs_others),
      ("mutantDriverRunsOthers", "mutantStepDriverRunsOthers", runs_others),
    ]
    .map(|(mutant, step, differs)| {
      rejected_as_named(mutant, Systems::default(), Some(mutant), differs, |driver| replay(step, driver, mode))
    }),
  );
}

#[test]
fn own_work_context_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn own_work_context_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn own_work_context_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn own_work_context_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

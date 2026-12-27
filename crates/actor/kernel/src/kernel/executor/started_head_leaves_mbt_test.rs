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

//! Replays `crates/actor/kernel/specs/impl/started_head_leaves_impl.qnt` on a real
//! [`Executor`]: an actor leaves its parent on one thread while another one ends the system
//! by force (#3144, #3148). The first state of a walk picks the [`Way`] out.
//!
//! | spec | the call that goes on, and the place where it stops |
//! |---|---|
//! | `endClosesRoutes` | `Executor::force_release`, with the routes closed |
//! | `endTakesRecords` | the same call, with `orphaned_stopping` taken |
//! | `endWalksTree` | the same call, with every node claimed and no mailbox closed yet |
//! | `endClosesFound` | the same call, at its end |
//! | `leaverIsRecorded` | the call that takes the actor out, with the actor recorded |
//! | `leaverIsDetached` | the same call, with the pool taken out of its parent |
//! | `leaverLooks` | the same call, at its end |
//!
//! Every compared value is read from the system or from the threads. Where the end has
//! walked the parent, the parent has lost the pool already, so the stop of
//! `leaverIsDetached` comes just before the pool is taken out in vain.

use alloc::{
  format,
  rc::Rc,
  string::{String, ToString},
};
use std::cell::Cell;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::started_head_leaves_test::{Race, Way};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::tests::{assert_all_rejected, rejected_as_named};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/started_head_leaves_impl.qnt";
const SEED: &str = "0x3144";
const SAMPLES: usize = 150;
/// Both calls have seven steps.
const STEPS: usize = 8;

/// How far the forced end is.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum End {
  Running,
  RoutesClosed,
  RecordsTaken,
  TreeWalked,
  Ended,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Life {
  Open,
  Closed,
}

impl Life {
  fn of(actor: &ActorRef) -> Self {
    if actor.mailbox_is_closed() {
      Self::Closed
    } else {
      Self::Open
    }
  }
}

/// Who has claimed the actor that leaves. The system tells only whether somebody has.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Closer {
  Nobody,
  TheEnd,
  TheLeaver,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Promised {
  has_left: bool,
  leaver: Life,
  below: Life,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  way: Way,
  end: End,
  is_recorded: bool,
  is_in_parent: bool,
  closer: Closer,
  seen: Promised,
}

#[derive(Debug, Deserialize)]
struct Vars {
  state: Model,
}

/// What the model says of the two calls, and what the system shows.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(from = "Vars")]
struct Seen {
  way: Way,
  end: End,
  is_recorded: bool,
  is_in_parent: bool,
  is_claimed: bool,
  promised: Promised,
}

impl From<Vars> for Seen {
  fn from(Vars { state }: Vars) -> Self {
    Self {
      way: state.way,
      end: state.end,
      is_recorded: state.is_recorded,
      is_in_parent: state.is_in_parent,
      is_claimed: state.closer != Closer::Nobody,
      promised: state.seen,
    }
  }
}

impl Seen {
  fn of(race: &Race) -> Self {
    let system = &race.executor;
    let end = if race.end_has_finished() {
      End::Ended
    } else if !system.has_entry(&system.root_guardian) {
      End::TreeWalked
    } else if race.end_has_taken_records() {
      End::RecordsTaken
    } else if system.is_terminated() {
      End::RoutesClosed
    } else {
      End::Running
    };
    Self {
      way: race.way,
      end,
      is_recorded: race.is_recorded(&race.leaver),
      is_in_parent: race.parent.child_by_name("pool").is_some(),
      is_claimed: !system.has_entry(&race.leaver),
      promised: Promised { has_left: race.has_left(), leaver: Life::of(&race.leaver), below: Life::of(&race.below) },
    }
  }
}

#[derive(Default)]
struct LeavingDriver {
  race: Option<Race>,
  /// The ways of the walks so far, for the test that owns the driver.
  walked: Rc<Cell<[usize; 3]>>,
}

impl State<LeavingDriver> for Seen {
  fn from_driver(driver: &LeavingDriver) -> MbtResult<Self> {
    let race = driver.race.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    Ok(Self::of(race))
  }
}

impl ReplayDriver for LeavingDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if action == "init" {
      let way = step.nondet_pick("way").ok_or_else(|| io::Error::other("`init` picks a way"))?;
      let way = Way::deserialize(way.clone())?;
      let mut walked = self.walked.get();
      walked[way as usize] += 1;
      self.walked.set(walked);
      self.race = Some(Race::new(way));
      return Ok(());
    }
    let race = self.race.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    match action {
      | "endClosesRoutes" | "endTakesRecords" | "endWalksTree" | "endClosesFound" => race.end_goes_on(),
      | "leaverIsRecorded"
      | "leaverIsDetached"
      | "leaverLooks"
      | "mutantStartedHeadLooksNowhere"
      | "mutantRefusedHeadLooksNowhere"
      | "mutantEndedParentLooksNowhere" => race.leaver_goes_on(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LeavingDriver {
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
    main: Some(String::from("started_head_leaves_impl")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("started_head_leaves {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = LeavingDriver::default();
  let walked = Rc::clone(&driver.walked);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the system leaves the model: {:#}", outcome.unwrap_err());
  let walked = walked.get();
  assert!(Way::ALL.iter().all(|way| walked[*way as usize] > 0), "every way is walked: {walked:?}");
}

/// A call that does not look for an end behind its back leaves the actor open in the model.
/// The system closes it and what is below it at that action, and differs in nothing else.
fn rejects_each_mutant(mode: ReplayMode) {
  let differs: fn(&Seen, &Seen) -> bool = |model, system| {
    let left = Promised { has_left: true, leaver: Life::Open, below: Life::Open };
    let closed = Promised { leaver: Life::Closed, below: Life::Closed, ..left };
    let expected = Seen { is_recorded: false, is_claimed: true, promised: closed, ..model.clone() };
    model.promised == left && !model.is_claimed && *system == expected
  };
  let mutants = [
    ("mutantStartedHeadLooksNowhere", "mutantStepStartedHeadLooksNowhere"),
    ("mutantRefusedHeadLooksNowhere", "mutantStepRefusedHeadLooksNowhere"),
    ("mutantEndedParentLooksNowhere", "mutantStepEndedParentLooksNowhere"),
  ];
  assert_all_rejected(mutants.map(|(mutant, step)| {
    rejected_as_named(mutant, LeavingDriver::default(), Some(mutant), differs, |driver| replay(step, driver, mode))
  }));
}

#[test]
fn started_head_leaves_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn started_head_leaves_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn started_head_leaves_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn started_head_leaves_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

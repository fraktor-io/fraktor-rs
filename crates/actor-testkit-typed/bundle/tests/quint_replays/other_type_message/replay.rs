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

//! Replays `crates/actor-testkit-typed/bundle/specs/boundary/other_type_message_boundary.qnt` on a real
//! `TestProbe` and on real `BehaviorTestKit`s (#4073).

use std::{cell::RefCell, collections::BTreeSet, io, rc::Rc};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{
  stand::{Check, Letter, Origin, Outcome, Stand},
  unhandled::{Owner, Unhandled},
};
use crate::{
  test_kit_queue_drop::Notes,
  walks::{Recorder, Walks, SEED},
};

const SPEC: &str = "specs/boundary/other_type_message_boundary.qnt";
const SAMPLES: usize = 60;
const STEPS: usize = 14;
const MUTANT_SAMPLES: usize = 20;
const MUTANT_STEPS: usize = 8;

/// The broken models, each with the fields that differ.
const MUTANTS: [(&str, &[&str]); 5] = [
  ("SenderFails", &["dropped", "senderFailures"]),
  ("DropMeetsFailure", &["testsGoOn"]),
  ("OtherIsSkipped", &["outcome"]),
  ("InnerIsMissed", &["read"]),
  ("InnerComesLast", &["read"]),
];

/// What the test has seen. The fields have the names of the model.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  sender_failures: usize,
  outcome: Outcome,
  read: Vec<usize>,
  dropped: usize,
  tests_go_on: bool,
}

/// The checks of the walks with their outcomes, and the owners whose messages of both types were read.
type Made = Rc<RefCell<BTreeSet<String>>>;

/// A probe and a context, each with the messages that it holds.
struct Holders {
  notes: Notes,
  stand: Stand,
  owner: Owner,
  unhandled: Unhandled,
  left: BTreeSet<&'static str>,
  next: usize,
  seen: Seen,
  made: Made,
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl Holders {
  fn new(owner: Owner, made: Made) -> Self {
    let notes = Notes::default();
    Self {
      stand: Stand::new(notes.clone()),
      owner,
      unhandled: Unhandled::of(owner, notes.clone()),
      left: BTreeSet::new(),
      next: 0,
      seen: Seen { sender_failures: 0, outcome: Outcome::Unchecked, read: Vec::new(), dropped: 0, tests_go_on: true },
      notes,
      made,
    }
  }

  fn letter(&mut self, origin: Origin) -> Letter {
    let id = self.next;
    self.next += 1;
    Letter { id, origin }
  }

  fn tell(&mut self, origin: Origin) {
    let letter = self.letter(origin);
    self.seen.sender_failures += usize::from(!self.stand.tell(letter));
  }

  fn look(&mut self, check: Check) -> Result {
    // An empty queue has no message whose drop could end the process.
    if !self.stand.waiting().is_empty() && !self.stand.ends_in_a_child_process(check)? {
      // The same check would end this process, too.
      self.seen.tests_go_on = false;
      return Ok(());
    }
    self.seen.outcome = self.stand.look(check)?;
    self.made.borrow_mut().insert(format!("{check:?} {:?}", self.seen.outcome));
    Ok(())
  }

  fn leave(&mut self, origin: Origin) {
    let letter = self.letter(origin);
    self.left.insert(if origin == Origin::Own { "own" } else { "other" });
    self.unhandled.leave(letter);
  }

  fn read(&mut self) -> Result {
    self.seen.read = self.unhandled.read()?;
    if self.left.len() == 2 {
      self.made.borrow_mut().insert(format!("{:?} reads both types", self.owner));
    }
    Ok(())
  }
}

impl ReplayDriver for Holders {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => *self = Self::new(pick(step, "owner")?, Rc::clone(&self.made)),
      | "tell" => self.tell(pick(step, "origin")?),
      | "mutantSenderFails" => self.tell(Origin::Other),
      | "look" | "mutantDropMeetsFailure" | "mutantOtherIsSkipped" => self.look(pick(step, "check")?)?,
      | "leaveUnhandled" => self.leave(pick(step, "origin")?),
      | "readUnhandled" | "mutantInnerIsMissed" | "mutantInnerComesLast" => self.read()?,
      | "clearUnhandled" => {
        self.unhandled.clear();
        self.left.clear();
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.seen.dropped = self.notes.dropped().len();
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Holders {
  type State = Seen;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Holders> for Seen {
  fn from_driver(driver: &Holders) -> Result<Self> {
    Ok(driver.seen.clone())
  }
}

/// Replays `samples` walks of the action `step` of the spec.
fn replay(mode: ReplayMode, step: &str, samples: usize, steps: usize) -> (Walks, BTreeSet<String>) {
  let made = Made::default();
  let (recorder, walks) = Recorder::over(Holders::new(Owner::Kit, Rc::clone(&made)));
  let config = Config {
    test_name: format!("other_type_message {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  (walks.finish(outcome), made.take())
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_follows_the_model(mode: ReplayMode) {
  let (walks, made) = replay(mode, "step", SAMPLES, STEPS);
  assert!(walks.divergences.is_empty(), "a holder differs from the model: {:?}", walks.differences);
  let every_case = [
    ("ExpectMessage", &["Returned", "NamedOther", "TimedOut"][..]),
    ("ExpectNoMessage", &["Returned", "NamedOwn", "NamedOther"]),
    ("ReceiveMessage", &["Returned", "NamedOther", "TimedOut"]),
    ("ReceiveMessages", &["Returned", "NamedOther", "TimedOut"]),
    ("FishForMessage", &["NamedOther", "TimedOut"]),
    ("FishForMessagePf", &["NamedOther", "TimedOut"]),
    ("Kit", &["reads both types"]),
    ("Child", &["reads both types"]),
  ];
  let every_case: BTreeSet<String> =
    every_case.iter().flat_map(|(who, ends)| ends.iter().map(move |end| format!("{who} {end}"))).collect();
  assert_eq!(made, every_case, "the walks see every end of every check, and read both contexts");
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (mutant, fields) in MUTANTS {
    let (walks, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_SAMPLES, MUTANT_STEPS);
    let divergence = (format!("mutant{mutant}"), fields.iter().map(|field| (*field).to_owned()).collect());
    assert_eq!(walks.divergences, [divergence].into(), "only the mutant {mutant} differs, in {fields:?}");
  }
}

#[test]
fn the_holders_follow_the_cached_walks() {
  assert_follows_the_model(ReplayMode::Cache);
}

#[test]
fn the_holders_reject_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_holders_follow_the_spec() {
  assert_follows_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_holders_reject_each_mutant() {
  assert_rejects_each_mutant(from_env());
}

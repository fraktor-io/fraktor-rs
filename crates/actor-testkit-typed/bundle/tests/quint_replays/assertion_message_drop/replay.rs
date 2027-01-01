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

//! Replays `crates/actor-testkit-typed/bundle/specs/boundary/assertion_message_drop_boundary.qnt` on real
//! calls of the test kits (#4003, #4062, #4089). Each test of a walk runs in a child process of its own.

use std::{cell::RefCell, collections::BTreeSet, io, rc::Rc};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{
  failing_test::{Case, Report},
  scene::Call,
};
use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "specs/boundary/assertion_message_drop_boundary.qnt";
/// So many that the walks make every call with every number of waiting values.
const SAMPLES: usize = 100;
const STEPS: usize = 20;

/// The broken models of one call each. They differ when the call fails, because the process goes on.
const BROKEN_CALLS: [Call; 21] = [
  Call::InboxFindsOther,
  Call::ReplyIsOther,
  Call::ReplyIsUnexpected,
  Call::ProbeFindsOther,
  Call::ProbeFindsMessage,
  Call::FisherFails,
  Call::FisherMatchesNothing,
  Call::FishingTimesOut,
  Call::ProbeReceivesTooFew,
  Call::ClassicProbeReceivesTooFew,
  Call::AskIsOver,
  Call::AnswerHasOtherType,
  Call::AnswerMapsToOtherType,
  Call::InputHasOtherType,
  Call::InputMapsToOtherType,
  Call::AdapterRefusesOther,
  Call::SpawnedAdapterRefusesOther,
  Call::ActorHasStopped,
  Call::ActorIsBusy,
  Call::SystemIsGone,
  Call::ActorFails,
];
/// The calls that return. Their broken models refuse the child and drop its values, as a failing call does.
const REFUSED_CHILDREN: [Call; 4] =
  [Call::ChildKeepsOtherType, Call::ChildKeepsOtherTimeout, Call::ChildKeepsOtherTimer, Call::ChildKeepsOtherUnhandled];
const BROKEN_CALL_SAMPLES: usize = 6;
const BROKEN_CALL_STEPS: usize = 4;

/// The other broken models, with the field that differs.
const BROKEN_RULES: [(&str, &str); 3] =
  [("MessageIsHidden", "shown"), ("RestIsLeaked", "dropped"), ("OwnerKeepsValues", "dropped")];
const BROKEN_RULE_SAMPLES: usize = 20;
const BROKEN_RULE_STEPS: usize = 10;

/// What the test binary has seen of a test. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  dropped: usize,
  shown: usize,
  tests_go_on: bool,
}

/// The calls of the walks, each with the number of waiting values.
type Made = Rc<RefCell<BTreeSet<String>>>;

/// Runs each test of a walk.
struct TestBinary {
  case: Option<Case>,
  report: Option<Report>,
  seen: Seen,
  made: Made,
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

fn out_of_order(action: &str) -> io::Error {
  io::Error::other(format!("the walk takes `{action}` before its turn"))
}

impl TestBinary {
  fn new(made: Made) -> Self {
    Self { case: None, report: None, seen: Seen { dropped: 0, shown: 0, tests_go_on: true }, made }
  }

  fn begin(&mut self, case: Case) {
    self.made.borrow_mut().insert(format!("{:?} {}", case.call, case.waiting));
    self.case = Some(case);
    self.seen = Seen { dropped: 0, shown: 0, ..self.seen };
  }

  /// Runs the test, and looks at the moment when the call is over.
  fn end_call(&mut self, action: &str) -> Result {
    let case = self.case.take().ok_or_else(|| out_of_order(action))?;
    let report = case.run()?;
    self.seen = Seen {
      dropped: report.dropped_by_the_call.unwrap_or_default(),
      shown: usize::from(match case.call.message(case.waiting) {
        | Some(message) => report.shows(message),
        | None => report.failure.is_some(),
      }),
      tests_go_on: self.seen.tests_go_on && report.dropped_by_the_call.is_some(),
    };
    self.report = Some(report);
    Ok(())
  }

  /// Looks at the end of the same test.
  fn leave(&mut self, action: &str) -> Result {
    let report = self.report.take().ok_or_else(|| out_of_order(action))?;
    self.seen.dropped = report.dropped_by_the_test.unwrap_or_default();
    self.seen.tests_go_on &= report.ended_as_its_call();
    Ok(())
  }
}

impl ReplayDriver for TestBinary {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    match action {
      | "init" => {
        *self = Self::new(Rc::clone(&self.made));
        Ok(())
      },
      | "begin" | "beginWith" => {
        self.begin(Case { call: pick(step, "call")?, waiting: pick(step, "waiting")? });
        Ok(())
      },
      // The call takes the values and ends in one go.
      | "take" => Ok(()),
      | "leave" | "mutantOwnerKeepsValues" => self.leave(action),
      | action if ["refuse", "answer"].contains(&action) || action.starts_with("mutant") => self.end_call(action),
      | other => Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TestBinary {
  type State = Seen;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<TestBinary> for Seen {
  fn from_driver(driver: &TestBinary) -> Result<Self> {
    Ok(driver.seen)
  }
}

/// Replays `samples` walks of the action `step` of the spec.
fn replay(mode: ReplayMode, step: &str, samples: usize, steps: usize) -> (Walks, BTreeSet<String>) {
  let made = Made::default();
  let (recorder, walks) = Recorder::over(TestBinary::new(Rc::clone(&made)));
  let config = Config {
    test_name: format!("assertion_message_drop {step}"),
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

/// The numbers of values that may wait for `call`, as `canWait` of the spec has them.
fn waiting_for(call: Call) -> &'static [usize] {
  match call {
    | Call::ReplyIsUnexpected
    | Call::ProbeFindsMessage
    | Call::FisherFails
    | Call::FisherMatchesNothing
    | Call::AdapterRefusesOther
    | Call::ChildKeepsOtherType
    | Call::ChildKeepsOtherTimeout
    | Call::ChildKeepsOtherTimer
    | Call::ChildKeepsOtherUnhandled => &[1, 2],
    | Call::InboxFindsOther
    | Call::ReplyIsOther
    | Call::ProbeFindsOther
    | Call::FishingTimesOut
    | Call::ProbeReceivesTooFew
    | Call::ClassicProbeReceivesTooFew => &[0, 1, 2],
    | Call::AskIsOver
    | Call::AnswerHasOtherType
    | Call::AnswerMapsToOtherType
    | Call::InputHasOtherType
    | Call::InputMapsToOtherType
    | Call::SpawnedAdapterRefusesOther
    | Call::ActorHasStopped
    | Call::ActorIsBusy
    | Call::SystemIsGone
    | Call::ActorFails => &[0],
  }
}

fn assert_follows_the_model(mode: ReplayMode) {
  let (walks, made) = replay(mode, "step", SAMPLES, STEPS);
  assert!(walks.divergences.is_empty(), "a call differs from the model: {:?}", walks.differences);
  let every_case: BTreeSet<String> = BROKEN_CALLS
    .iter()
    .chain(&REFUSED_CHILDREN)
    .flat_map(|call| waiting_for(*call).iter().map(move |waiting| format!("{call:?} {waiting}")))
    .collect();
  assert_eq!(made, every_case, "the walks make every call with every number of waiting values");
}

fn assert_rejects(mode: ReplayMode, mutant: &str, fields: &[&str], samples: usize, steps: usize) {
  let (walks, _) = replay(mode, &format!("mutantStep{mutant}"), samples, steps);
  let divergence = (format!("mutant{mutant}"), fields.iter().map(|field| (*field).to_owned()).collect());
  assert_eq!(walks.divergences, [divergence].into(), "only the mutant {mutant} differs, in {fields:?}");
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for call in BROKEN_CALLS {
    assert_rejects(mode, &format!("{call:?}"), &["testsGoOn"], BROKEN_CALL_SAMPLES, BROKEN_CALL_STEPS);
  }
  for call in REFUSED_CHILDREN {
    assert_rejects(mode, &format!("{call:?}"), &["dropped", "shown"], BROKEN_CALL_SAMPLES, BROKEN_CALL_STEPS);
  }
  for (mutant, field) in BROKEN_RULES {
    assert_rejects(mode, mutant, &[field], BROKEN_RULE_SAMPLES, BROKEN_RULE_STEPS);
  }
}

#[test]
fn the_failing_calls_follow_the_cached_walks() {
  assert_follows_the_model(ReplayMode::Cache);
}

#[test]
fn the_failing_calls_reject_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_failing_calls_follow_the_spec() {
  assert_follows_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_failing_calls_reject_each_mutant() {
  assert_rejects_each_mutant(from_env());
}

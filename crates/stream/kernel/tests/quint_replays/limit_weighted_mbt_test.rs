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

//! Replays `specs/interface/limit_weighted_contract.qnt` on `Flow::limit_weighted` and
//! `Flow::try_limit_weighted`, in a running stream whose sender and receiver do only what the spec says.

use fraktor_stream_kernel::kernel::{dsl::Flow, error::StreamLimitReachedError};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  operator_bench::{Callback, CallbackFailed, Ending, OperatorBench, Sender},
};

const SPEC: &str = "specs/interface/limit_weighted_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("emptySourceWithoutABudgetTest", 3),
  ("limitOfTheLengthTest", 6),
  ("moreElementsThanTheLimitTest", 5),
  ("negativeLimitTest", 3),
  ("negativeLimitOfAnEmptySourceTest", 3),
  ("negativeLimitWithAFreeElementTest", 3),
  ("freeElementsPassTest", 7),
  ("costsAboveTheLimitTest", 5),
  ("negativeCostGivesBackTest", 7),
  ("theBudgetWrapsAroundTest", 7),
  ("costFailureStopsTest", 3),
  ("resumeKeepsTheBudgetTest", 6),
  ("restartGivesTheBudgetBackTest", 6),
  ("noStrategyResumesBehindTheLimitTest", 3),
  ("senderFailsTest", 3),
  ("receiverLeavesTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugStopGoesOn",
    run: "costFailureStopsTest",
    edits: &[("| Stop => ended(s, GotCostFailure)", "| Stop => { ...s, asked: true }")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "costFailureStopsTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugResumeForgetsTheBudget",
    run: "resumeKeepsTheBudgetTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => { ...s, asked: true, left: s.max }")],
    violates: ("theBudgetPaysForWhatPassed", "senderGives"),
    diverges: "resumeKeepsTheBudgetTest step 5 SenderGives.got: \
               expected [{\"tag\":\"One\"},{\"tag\":\"One\"}], got [{\"tag\":\"One\"}]",
  },
  Mutant {
    name: "BugFailureLosesTheDemand",
    run: "resumeKeepsTheBudgetTest",
    edits: &[
      ("| Resume => { ...s, asked: true }", "| Resume => s"),
      (
        "\n    .then(senderGives(One))\
         .expect(state.receiver == GotLimitFailure(1) and state.got == [One] and invariant)",
        "",
      ),
    ],
    violates: ("demandReachesTheSender", "senderGives"),
    diverges: "resumeKeepsTheBudgetTest step 4 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugRestartKeepsTheBudget",
    run: "restartGivesTheBudgetBackTest",
    edits: &[("asked: true, left: s.max, counted: 0,", "asked: true, counted: 0,")],
    violates: ("theBudgetPaysForWhatPassed", "senderGives"),
    diverges: "restartGivesTheBudgetBackTest step 5 SenderGives.got: \
               expected [{\"tag\":\"One\"}], got [{\"tag\":\"One\"},{\"tag\":\"One\"}]",
  },
  Mutant {
    name: "BugPassesTheElementThatOverdraws",
    run: "moreElementsThanTheLimitTest",
    edits: &[("if (after.left >= 0)", "if (s.left >= 0)")],
    violates: ("onlyAnOverdraftReachesTheLimit", "senderGives"),
    diverges: "moreElementsThanTheLimitTest step 4 SenderGives.got: \
               expected [{\"tag\":\"One\"},{\"tag\":\"One\"}], got [{\"tag\":\"One\"}]",
  },
  Mutant {
    name: "BugSupervisesTheLimit",
    run: "noStrategyResumesBehindTheLimitTest",
    edits: &[("else ended(after, GotLimitFailure(s.max))", "else failed(after)")],
    violates: ("onlyAnOverdraftReachesTheLimit", "senderGives"),
    diverges: "noStrategyResumesBehindTheLimitTest step 2 SenderGives.asked: expected true, got false",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Element {
  Free,
  One,
  Two,
  Refund,
  Huge,
  Bad,
}

const ELEMENTS: [Element; 6] =
  [Element::Free, Element::One, Element::Two, Element::Refund, Element::Huge, Element::Bad];

impl Element {
  const fn from_number(number: u32) -> Self {
    ELEMENTS[number as usize]
  }

  const fn cost(self) -> Result<i64, CallbackFailed> {
    match self {
      | Self::Free => Ok(0),
      | Self::One => Ok(1),
      | Self::Two => Ok(2),
      | Self::Refund => Ok(-1),
      | Self::Huge => Ok(i64::MAX),
      | Self::Bad => Err(CallbackFailed),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotSenderFailure,
  GotCostFailure,
  GotLimitFailure(i64),
  Left,
}

/// What the two neighbours of the operator see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  asked: bool,
  wanted: bool,
  got: Vec<Element>,
  sender: Sender,
  receiver: Receiver,
}

struct Limited {
  threads: bool,
  callback: Callback,
  bench: Option<OperatorBench>,
}

impl Limited {
  const fn new(threads: bool, callback: Callback) -> Self {
    Self { threads, callback, bench: None }
  }

  fn start(&self, step: &dyn StepView) -> OperatorBench {
    let max = pick(step, "max");
    let elements = Flow::from_function(|number: u32| number);
    let limited = match self.callback {
      | Callback::Panics => {
        elements.limit_weighted(max, |number| Element::from_number(*number).cost().expect("the callback failed"))
      },
      | Callback::ReturnsErr => elements.try_limit_weighted(max, |number| Element::from_number(*number).cost()),
    };
    OperatorBench::start(self.threads, pick(step, "strategy"), limited)
  }

  fn play(&mut self, step: &dyn StepView) {
    let bench = self.bench.as_mut().expect("Start comes first");
    bench.play(step, || pick::<Element>(step, "element") as u32);
  }

  fn seen(&self) -> Seen {
    let bench = self.bench.as_ref().expect("Start comes first");
    Seen {
      asked: bench.asked(),
      wanted: bench.wanted(),
      got: bench.got().into_iter().map(Element::from_number).collect(),
      sender: bench.sender(),
      receiver: match bench.ending() {
        | None => Receiver::Receiving,
        | Some(Ending::Completed) => Receiver::GotCompletion,
        | Some(Ending::SenderFailed) => Receiver::GotSenderFailure,
        | Some(Ending::Left) => Receiver::Left,
        | Some(Ending::Failed(error)) => match error.downcast_ref::<StreamLimitReachedError>() {
          | Some(limit) => Receiver::GotLimitFailure(limit.n()),
          | None => {
            CallbackFailed::assert_is(&error);
            Receiver::GotCostFailure
          },
        },
      },
    }
  }
}

impl ReplayDriver for Limited {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      self.bench = Some(self.start(step));
    } else {
      self.play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen())
  }
}

impl Driver for Limited {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Limited> for Seen {
  fn from_driver(driver: &Limited) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn limit_weighted_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || Limited::new(false, Callback::Panics));
  replay_mbt(SPEC, RUNS, || Limited::new(false, Callback::ReturnsErr));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn limit_weighted_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, || Limited::new(true, Callback::Panics));
  replay_mbt(SPEC, RUNS, || Limited::new(true, Callback::ReturnsErr));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn limit_weighted_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Limited::new(false, Callback::Panics));
}

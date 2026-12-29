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

//! Replays `specs/interface/flow_with_context_supervision_contract.qnt` on the operators of
//! `FlowWithContext`, in a running stream whose sender and receiver do only what the spec says.

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  resting_system::RestingSystem,
  supervised_bench::{Numbers, Seen, SupervisedBench},
};

const SPEC: &str = "specs/interface/flow_with_context_supervision_contract.qnt";

const LIMIT: u64 = 1;
const BAD: u32 = 2;
const BROKEN: u32 = 3;

const RUNS: &[(&str, usize)] = &[
  ("limitStopsTest", 3),
  ("limitKeepsTheBudgetOnResumeTest", 6),
  ("limitForgetsTheBudgetOnRestartTest", 7),
  ("repeatedStopsTest", 5),
  ("repeatedKeepsTheLastOnResumeTest", 7),
  ("repeatedForgetsTheLastOnRestartTest", 6),
  ("concatGoesOnAfterTheCallbackTest", 5),
  ("brokenExpansionStopsTest", 4),
  ("brokenExpansionResumesTest", 7),
  ("brokenExpansionRestartsTest", 5),
  ("brokenExpansionCompletesBehindTheSenderTest", 5),
  ("brokenExpansionHoldsBackTheCompletionTest", 5),
];

/// The rest of a run whose stream a mutant ends, or leaves without a demand, too early.
const REST_OF_LIMIT_RESUME: (&str, &str) = (
  "\n    .then(senderGives(3)).expect(state.receiver == GotLimitFailure and state.got.length() == 1 and invariant)",
  "",
);
const REST_OF_LIMIT_RESTART: (&str, &str) = (
  "{ element: 3, context: 3 }] and invariant)\n    .then(senderCompletes)\
   .expect(state.receiver == GotCompletion and invariant)",
  "{ element: 3, context: 3 }] and invariant)",
);
const REST_OF_BROKEN_RESUME: (&str, &str) = (
  "\n    .then(senderGives(1)).then(receiverAsks)\n    .expect(state.got.length() == 3 and \
   state.got[2] == { element: 1, context: 2 } and invariant)\n    .then(senderCompletes)\
   .expect(state.receiver == GotCompletion and invariant)",
  "",
);

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugResumeFailsTheStream",
    run: "limitKeepsTheBudgetOnResumeTest",
    edits: &[("| Resume => wentOn(s)", "| Resume => ended(s, GotCallbackFailure)"), REST_OF_LIMIT_RESUME],
    violates: ("onlyStopFails", "receiverAsks"),
    diverges: "limitKeepsTheBudgetOnResumeTest step 4 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "brokenExpansionStopsTest",
    edits: &[("| Stop => ended(s, GotCallbackFailure)", "| Stop => wentOn(s)")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "brokenExpansionStopsTest step 3 ReceiverAsks.asked: expected true, got false",
  },
  Mutant {
    name: "BugRestartKeepsTheBudget",
    run: "limitForgetsTheBudgetOnRestartTest",
    edits: &[("{ ...s, left: LIMIT, last: Nothing,", "{ ...s, last: Nothing,"), REST_OF_LIMIT_RESTART],
    violates: ("onlyRestartForgets", "senderGives"),
    diverges: "limitForgetsTheBudgetOnRestartTest step 5 SenderGives.got: \
               expected [{\"context\":1,\"element\":1}], \
               got [{\"context\":1,\"element\":1},{\"context\":3,\"element\":3}]",
  },
  Mutant {
    name: "BugRestartKeepsTheLast",
    run: "repeatedForgetsTheLastOnRestartTest",
    edits: &[("{ ...s, left: LIMIT, last: Nothing,", "{ ...s, left: LIMIT,")],
    violates: ("onlyRestartForgets", "senderGives"),
    diverges: "repeatedForgetsTheLastOnRestartTest step 5 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugResumeForgetsTheBudget",
    run: "limitKeepsTheBudgetOnResumeTest",
    edits: &[("| Resume => wentOn(s)", "| Resume => wentOn({ ...s, left: LIMIT })")],
    violates: ("onlyRestartForgets", "senderGives"),
    diverges: "limitKeepsTheBudgetOnResumeTest step 5 SenderGives.got: \
               expected [{\"context\":1,\"element\":1},{\"context\":3,\"element\":3}], \
               got [{\"context\":1,\"element\":1}]",
  },
  Mutant {
    name: "BugResumeForgetsTheLast",
    run: "repeatedKeepsTheLastOnResumeTest",
    edits: &[("| Resume => wentOn(s)", "| Resume => wentOn({ ...s, last: Nothing })")],
    violates: ("onlyRestartForgets", "senderGives"),
    diverges: "repeatedKeepsTheLastOnResumeTest step 5 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugFailureLosesTheDemand",
    run: "brokenExpansionResumesTest",
    edits: &[("| Resume => wentOn(s)", "| Resume => s"), REST_OF_BROKEN_RESUME],
    violates: ("demandReachesTheSender", "senderGives"),
    diverges: "brokenExpansionResumesTest step 3 ReceiverAsks.asked: expected false, got true",
  },
  Mutant {
    name: "BugFailedExpansionGoesOn",
    run: "brokenExpansionCompletesBehindTheSenderTest",
    edits: &[("| Panic => failed({ ...s, rest: s.rest.tail() })", "| Panic => emitted({ ...s, rest: [] }, BROKEN)")],
    violates: ("failureEndsTheExpansion", "receiverAsks"),
    diverges: "brokenExpansionCompletesBehindTheSenderTest step 4 ReceiverAsks.got: \
               expected [{\"context\":1,\"element\":3},{\"context\":1,\"element\":3}], \
               got [{\"context\":1,\"element\":3}]",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  LimitWeighted,
  DropRepeated,
  MapConcat,
}

/// The callback of the operators: it fails for [`BAD`].
fn called_with(element: u32) -> u32 {
  assert_ne!(element, BAD, "the callback failed");
  element
}

/// The answers of the iterator for `element`, `None` for a failure.
fn expansion_of(element: u32) -> Vec<Option<u32>> {
  let element = Some(element);
  if element == Some(BROKEN) {
    vec![element, None, element]
  } else {
    vec![element, element]
  }
}

impl Operator {
  /// Appends the operator to `numbers`.
  fn append_to(self, numbers: Numbers) -> Numbers {
    match self {
      | Operator::LimitWeighted => numbers.limit_weighted(LIMIT, |element| u64::from(called_with(*element) > 0)),
      | Operator::DropRepeated => numbers.drop_repeated_with(|last, element| *last == called_with(*element)),
      | Operator::MapConcat => numbers.map_concat(|element| {
        expansion_of(called_with(element)).into_iter().map(|answer| answer.expect("the callback failed"))
      }),
    }
  }
}

struct Supervised {
  threads: bool,
  bench: Option<SupervisedBench>,
}

impl Supervised {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Supervised {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(SupervisedBench::start(system, pick(step, "strategy"), |numbers| {
        pick::<Operator>(step, "operator").append_to(numbers)
      }));
      return Ok(());
    }
    self.bench.as_mut().expect("Start comes first").play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for Supervised {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Supervised> for Seen {
  fn from_driver(driver: &Supervised) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Supervised {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flow_with_context_supervision_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Supervised::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flow_with_context_supervision_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Supervised::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn flow_with_context_supervision_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Supervised::on_this_thread);
}

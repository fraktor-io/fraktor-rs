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

//! Replays `specs/interface/collect_first_while_contract.qnt` on `collect_first` and `collect_while` of
//! `Flow`, in a running stream whose sender and receiver do only what the spec says. The same runs are
//! replayed on `try_collect_first` and `try_collect_while`, whose callback returns an error, not a panic.

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{dsl::Flow, traversal::NotUsed};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  resting_system::RestingSystem,
  supervised_bench::{Seen, SupervisedBench, CONTEXT},
};

const SPEC: &str = "specs/interface/collect_first_while_contract.qnt";

const UNDEFINED: u32 = 2;
const BAD: u32 = 9;
const RAISE: u32 = 4;

const RUNS: &[(&str, usize)] = &[
  ("collectFirstEndsWithTheFirstAnswerTest", 5),
  ("collectFirstOfAnEmptyStreamCompletesTest", 3),
  ("collectFirstWithoutAnAnswerCompletesTest", 4),
  ("collectFirstRestartSkipsTheFailedElementTest", 4),
  ("collectFirstResumeSkipsTheFailedElementTest", 4),
  ("collectFirstStopFailsTheStreamTest", 3),
  ("collectWhileEndsWithoutAnAnswerTest", 6),
  ("collectWhileWithoutAFirstAnswerEmitsNothingTest", 3),
  ("collectWhileRestartSkipsTheFailedElementTest", 8),
  ("collectWhileResumeCompletesBehindAFailedLastElementTest", 5),
  ("collectWhileStopFailsTheStreamTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  // What `collect` does with an answer.
  Mutant {
    name: "BugCollectFirstGoesOnBehindAnAnswer",
    run: "collectFirstRestartSkipsTheFailedElementTest",
    edits: &[("| CollectFirst => ended(emitted(s, answer), GotCompletion)", "| CollectFirst => emitted(s, answer)")],
    violates: ("firstDecisionEndsTheStream", "senderGives"),
    diverges: "collectFirstRestartSkipsTheFailedElementTest step 3 SenderGives.receiver: expected {\"tag\":\"Receiving\"}, got {\"tag\":\"GotCompletion\"}",
  },
  Mutant {
    name: "BugCollectFirstEndsWithoutAnAnswer",
    run: "collectFirstWithoutAnAnswerCompletesTest",
    edits: &[
      ("| CollectFirst => { ...s, asked: true }", "| CollectFirst => ended(s, GotCompletion)"),
      (".then(senderGives(UNDEFINED)).then(senderGivesLast(UNDEFINED))", ".then(senderGives(UNDEFINED))"),
    ],
    violates: ("onlyADecisionCancels", "senderGives"),
    diverges: "collectFirstWithoutAnAnswerCompletesTest step 2 SenderGives.asked: expected false, got true",
  },
  // What `collect` does without an answer.
  Mutant {
    name: "BugCollectWhileGoesOnWithoutAnAnswer",
    run: "collectWhileWithoutAFirstAnswerEmitsNothingTest",
    edits: &[("| CollectWhile => ended(s, GotCompletion)", "| CollectWhile => { ...s, asked: true }")],
    violates: ("firstDecisionEndsTheStream", "senderGives"),
    diverges: "collectWhileWithoutAFirstAnswerEmitsNothingTest step 2 SenderGives.asked: expected true, got false",
  },
  // What an inclusive `takeWhile` does with the element that it refuses.
  Mutant {
    name: "BugCollectWhileEmitsTheElementWithoutAnAnswer",
    run: "collectWhileWithoutAFirstAnswerEmitsNothingTest",
    edits: &[(
      "| CollectWhile => ended(s, GotCompletion)",
      "| CollectWhile => ended(emitted(s, UNDEFINED), GotCompletion)",
    )],
    violates: ("onlyAnswersPass", "senderGivesLast"),
    diverges: "collectWhileWithoutAFirstAnswerEmitsNothingTest step 2 SenderGives.got: expected [{\"context\":1,\"element\":2}], got []",
  },
  Mutant {
    name: "BugTheElementPassesInsteadOfItsAnswer",
    run: "collectFirstEndsWithTheFirstAnswerTest",
    edits: &[("else answered(s, element + RAISE)", "else answered(s, element)")],
    violates: ("onlyAnswersPass", "senderGivesLast"),
    diverges: "collectFirstEndsWithTheFirstAnswerTest step 3 SenderGives.got: expected [{\"context\":2,\"element\":3}], got [{\"context\":2,\"element\":7}]",
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "collectFirstStopFailsTheStreamTest",
    edits: &[("| Stop => ended(s, GotCallbackFailure)", "| Stop => { ...s, asked: true }")],
    violates: ("onlyStopFails", "senderGivesLast"),
    diverges: "collectFirstStopFailsTheStreamTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugResumeFailsTheStream",
    run: "collectWhileResumeCompletesBehindAFailedLastElementTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => ended(s, GotCallbackFailure)")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "collectWhileResumeCompletesBehindAFailedLastElementTest step 4 SenderGivesLast.receiver: expected {\"tag\":\"GotCallbackFailure\"}, got {\"tag\":\"GotCompletion\"}",
  },
  Mutant {
    name: "BugRestartFailsTheStream",
    run: "collectWhileRestartSkipsTheFailedElementTest",
    edits: &[
      ("| Restart => { ...s, asked: true }", "| Restart => ended(s, GotCallbackFailure)"),
      (
        "\n    .then(senderGives(3))\
         \n    .expect(state.got == [{ element: 5, context: 1 }, { element: 7, context: 3 }] and invariant)\
         \n    .then(receiverAsks).then(senderCompletes)",
        "",
      ),
    ],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "collectWhileRestartSkipsTheFailedElementTest step 4 SenderGives.asked: expected false, got true",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  CollectFirst,
  CollectWhile,
}

#[derive(Debug)]
struct CallbackFailed;

impl fmt::Display for CallbackFailed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the callback failed")
  }
}

impl Error for CallbackFailed {}

/// The partial function of the spec, which keeps the context. It fails for [`BAD`].
fn try_answer(number: u32) -> Result<Option<(u32, u32)>, CallbackFailed> {
  let (element, context) = (number % CONTEXT, number / CONTEXT);
  if element == BAD {
    return Err(CallbackFailed);
  }
  Ok((element != UNDEFINED).then_some((element + RAISE, context)))
}

/// The same function, which fails with a panic.
fn answer(number: u32) -> Option<(u32, u32)> {
  try_answer(number).unwrap_or_else(|failed| panic!("{failed}"))
}

struct Collecting {
  threads: bool,
  /// The function fails with an `Err`, and not with a panic.
  fallible: bool,
  bench: Option<SupervisedBench>,
}

impl Collecting {
  const fn on_this_thread() -> Self {
    Self { threads: false, fallible: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, fallible: false, bench: None }
  }

  const fn with_errors() -> Self {
    Self { threads: false, fallible: true, bench: None }
  }

  fn flow(&self, operator: Operator) -> Flow<u32, (u32, u32), NotUsed> {
    let numbers = Flow::from_function(|number| number);
    match (operator, self.fallible) {
      | (Operator::CollectFirst, false) => numbers.collect_first(answer),
      | (Operator::CollectFirst, true) => numbers.try_collect_first(try_answer),
      | (Operator::CollectWhile, false) => numbers.collect_while(answer),
      | (Operator::CollectWhile, true) => numbers.try_collect_while(try_answer),
    }
  }
}

impl ReplayDriver for Collecting {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      let flow = self.flow(pick(step, "operator"));
      self.bench = Some(SupervisedBench::start_flow(system, pick(step, "strategy"), flow));
      return Ok(());
    }
    self.bench.as_mut().expect("Start comes first").play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for Collecting {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Collecting> for Seen {
  fn from_driver(driver: &Collecting) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Collecting {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn collect_first_while_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Collecting::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn collect_first_while_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Collecting::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn try_collect_first_while_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Collecting::with_errors);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn collect_first_while_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Collecting::on_this_thread);
}

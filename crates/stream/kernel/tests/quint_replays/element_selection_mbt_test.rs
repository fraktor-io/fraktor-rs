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

//! Replays `specs/interface/element_selection_contract.qnt` on `collect`, `drop`, `take` and
//! `zip_with_index` of `Flow`, in a running stream whose sender and receiver do only what the spec says. The
//! runs of `collect` are replayed on `try_collect` too, whose callback returns an error instead of a panic.

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{dsl::Flow, traversal::NotUsed};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  resting_system::RestingSystem,
  supervised_bench::{Seen, Strategy, SupervisedBench, CONTEXT},
};

const SPEC: &str = "specs/interface/element_selection_contract.qnt";

const REFUSED: u32 = 2;
const BAD: u32 = 9;
const RAISE: u32 = 4;

const RUNS: &[(&str, usize)] = &[
  ("collectSkipsWhatItIsNotDefinedForTest", 6),
  ("collectGoesOnAfterRestartTest", 8),
  ("collectGoesOnAfterResumeTest", 4),
  ("collectStopsTest", 3),
  ("dropSkipsTheFirstElementsTest", 5),
  ("dropOfANegativeCountDropsNothingTest", 6),
  ("takeCompletesWithItsLastElementTest", 5),
  ("takeOfZeroCompletesWithoutTheSenderTest", 2),
  ("takeOfANegativeCountTakesNothingTest", 2),
  ("zipWithIndexCountsFromZeroTest", 6),
];

/// The runs of `collect`, which are replayed on `try_collect` as well.
const COLLECT_RUNS: &[(&str, usize)] = RUNS.split_at(4).0;

const MUTANTS: &[Mutant<'_>] = &[
  // What `MapStage::new_optional` does with `None`.
  Mutant {
    name: "BugCollectFailsWhereItIsNotDefined",
    run: "collectSkipsWhatItIsNotDefinedForTest",
    edits: &[
      ("if (element == REFUSED) { ...s, asked: true }", "if (element == REFUSED) failed(s, strategy)"),
      (
        "\n    .then(senderGives(1)).expect(state.got == [{ element: 5, context: 2 }] and invariant)\
         \n    .then(senderCompletes).then(idle).expect(state.receiver == GotCompletion and invariant)",
        "",
      ),
    ],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "collectSkipsWhatItIsNotDefinedForTest step 2 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugCollectGoesOnUnderStop",
    run: "collectStopsTest",
    edits: &[("if (strategy == Stop) ended(s, GotCallbackFailure) else { ...s, asked: true }", "{ ...s, asked: true }")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "collectStopsTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugCollectStopsUnderRestart",
    run: "collectGoesOnAfterRestartTest",
    edits: &[
      ("if (strategy == Stop)", "if (strategy != Resume)"),
      (
        "\n    .then(senderGives(3))\
         \n    .expect(state.got == [{ element: 5, context: 1 }, { element: 7, context: 3 }] and invariant)\
         \n    .then(receiverAsks).then(senderCompletes).expect(state.receiver == GotCompletion and invariant)",
        "",
      ),
    ],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "collectGoesOnAfterRestartTest step 4 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugDropCountsOneTooMany",
    run: "dropSkipsTheFirstElementsTest",
    edits: &[("if (s.left > 0) { ...s, left: s.left - 1, asked: true }", "if (s.left >= 0) { ...s, left: s.left - 1, asked: true }")],
    violates: ("onlyTheSelectedElementsPass", "senderGives"),
    diverges: "dropSkipsTheFirstElementsTest step 4 SenderGives.asked: expected true, got false",
  },
  // A count without a sign: -1 becomes the greatest number.
  Mutant {
    name: "BugDropReadsANegativeCountAsAHugeOne",
    run: "dropOfANegativeCountDropsNothingTest",
    edits: &[
      ("if (s.left > 0) { ...s, left: s.left - 1, asked: true }", "if (s.left != 0) { ...s, left: s.left - 1, asked: true }"),
      (
        "\n    .then(receiverAsks).then(senderGives(3)).expect(state.got.length() == 2 and invariant)\
         \n    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)",
        "",
      ),
    ],
    violates: ("onlyTheSelectedElementsPass", "senderGives"),
    diverges: "dropOfANegativeCountDropsNothingTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugTakeWaitsForAnotherDemand",
    run: "takeCompletesWithItsLastElementTest",
    edits: &[("if (after.left <= 0) ended(after, GotCompletion) else after", "after")],
    violates: ("takeEndsWithItsLastElement", "senderGives"),
    diverges: "takeCompletesWithItsLastElementTest step 4 SenderGives.receiver: expected {\"tag\":\"Receiving\"}, got {\"tag\":\"GotCompletion\"}",
  },
  Mutant {
    name: "BugTakeOfZeroAsksTheSender",
    run: "takeOfZeroCompletesWithoutTheSenderTest",
    edits: &[("if (s.left > 0) { ...s, asked: true } else ended(s, GotCompletion)", "{ ...s, asked: true }")],
    violates: ("takeEndsWithItsLastElement", "receiverAsks"),
    diverges: "takeOfZeroCompletesWithoutTheSenderTest step 1 ReceiverAsks.asked: expected true, got false",
  },
  Mutant {
    name: "BugTheIndexStartsAtOne",
    run: "zipWithIndexCountsFromZeroTest",
    edits: &[("emitted(s, element, s.index)", "emitted(s, element, s.index + 1)")],
    violates: ("onlyTheSelectedElementsPass", "senderGives"),
    diverges: "zipWithIndexCountsFromZeroTest step 2 SenderGives.got: expected [{\"context\":1,\"element\":1}], got [{\"context\":0,\"element\":1}]",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Operator {
  Collect(Strategy),
  Drop(i64),
  Take(i64),
  ZipWithIndex,
}

/// The partial function of the spec, which keeps the context. It fails for [`BAD`].
fn collected(number: u32) -> Option<(u32, u32)> {
  let (element, context) = split(number);
  assert_ne!(element, BAD, "the callback failed");
  (element != REFUSED).then_some((element + RAISE, context))
}

#[derive(Debug)]
struct CallbackFailed;

impl fmt::Display for CallbackFailed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the callback failed")
  }
}

impl Error for CallbackFailed {}

/// Like [`collected`], but returns the failure.
fn try_collected(number: u32) -> Result<Option<(u32, u32)>, CallbackFailed> {
  if split(number).0 == BAD {
    Err(CallbackFailed)
  } else {
    Ok(collected(number))
  }
}

const fn split(number: u32) -> (u32, u32) {
  (number % CONTEXT, number / CONTEXT)
}

impl Operator {
  const fn strategy(self) -> Strategy {
    match self {
      | Self::Collect(strategy) => strategy,
      | Self::Drop(_) | Self::Take(_) | Self::ZipWithIndex => Strategy::Stop,
    }
  }

  fn flow(self, fallible: bool) -> Flow<u32, (u32, u32), NotUsed> {
    let numbers = Flow::from_function(|number| number);
    match self {
      | Self::Collect(_) if fallible => numbers.try_collect(try_collected),
      | Self::Collect(_) => numbers.collect(collected),
      | Self::Drop(count) => numbers.drop(count).via(Flow::from_function(split)),
      | Self::Take(count) => numbers.take(count).via(Flow::from_function(split)),
      | Self::ZipWithIndex => numbers
        .zip_with_index()
        .via(Flow::from_function(|(number, index)| (split(number).0, u32::try_from(index).expect("a small index")))),
    }
  }
}

struct Selection {
  threads: bool,
  /// Whether `try_collect` stands for `collect`.
  fallible: bool,
  bench: Option<SupervisedBench>,
}

impl Selection {
  const fn on_this_thread() -> Self {
    Self { threads: false, fallible: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, fallible: false, bench: None }
  }

  const fn with_try_collect(mut self) -> Self {
    self.fallible = true;
    self
  }
}

impl ReplayDriver for Selection {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      let operator: Operator = pick(step, "operator");
      self.bench = Some(SupervisedBench::start_flow(system, operator.strategy(), operator.flow(self.fallible)));
      return Ok(());
    }
    self.bench.as_mut().expect("Start comes first").play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for Selection {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Selection> for Seen {
  fn from_driver(driver: &Selection) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Selection {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn element_selection_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Selection::on_this_thread);
  replay_mbt(SPEC, COLLECT_RUNS, || Selection::on_this_thread().with_try_collect());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn element_selection_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Selection::on_threads);
  replay_mbt(SPEC, COLLECT_RUNS, || Selection::on_threads().with_try_collect());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn element_selection_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Selection::on_this_thread);
}

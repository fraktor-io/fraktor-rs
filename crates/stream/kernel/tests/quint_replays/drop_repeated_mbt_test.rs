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

//! Replays `specs/interface/drop_repeated_contract.qnt` on `FlowWithContext::drop_repeated_with`, in
//! a running stream whose sender and receiver do only what the spec says.

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  resting_system::RestingSystem,
  supervised_bench::{Seen, SupervisedBench},
};

const SPEC: &str = "specs/interface/drop_repeated_contract.qnt";

const TOLERANCE: u32 = 1;
const BAD: u32 = 9;

const RUNS: &[(&str, usize)] = &[
  ("droppedElementIsThePreviousOneTest", 9),
  ("emittedElementIsThePreviousOneTest", 7),
  ("firstElementIsNotComparedTest", 3),
  ("stopFailsTheStreamTest", 5),
  ("resumeKeepsThePreviousOneTest", 7),
  ("resumeDoesNotStoreTheFailedElementTest", 6),
  ("restartForgetsThePreviousOneTest", 7),
];

const MUTANTS: &[Mutant<'_>] = &[
  // What `drop_repeated_with` did before #3591: 1 and 3 pass from [1, 2, 3, 4], not 1 alone.
  Mutant {
    name: "BugKeepsTheLastEmitted",
    run: "droppedElementIsThePreviousOneTest",
    edits: &[
      ("{ ...s, previous: Element(element), asked: true }", "{ ...s, asked: true }"),
      (
        "\n    .then(senderGives(4)).expect(state.got == [{ element: 1, context: 1 }] and invariant)\
         \n    .then(senderCompletes).then(idle).expect(state.receiver == GotCompletion and invariant)",
        "",
      ),
    ],
    violates: ("previousIsTheLastCompared", "senderGives"),
    diverges: "droppedElementIsThePreviousOneTest step 5 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugResumeForgetsThePrevious",
    run: "resumeKeepsThePreviousOneTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => { ...s, previous: Nothing, asked: true }")],
    violates: ("previousIsTheLastCompared", "senderGives"),
    diverges: "resumeKeepsThePreviousOneTest step 6 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugResumeStoresTheFailedElement",
    run: "resumeDoesNotStoreTheFailedElementTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => { ...s, previous: Element(BAD), asked: true }")],
    violates: ("previousIsTheLastCompared", "senderGives"),
    diverges: "resumeDoesNotStoreTheFailedElementTest step 5 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugRestartKeepsThePrevious",
    run: "restartForgetsThePreviousOneTest",
    edits: &[("| Restart => { ...s, previous: Nothing, asked: true }", "| Restart => { ...s, asked: true }")],
    violates: ("previousIsTheLastCompared", "senderGives"),
    diverges: "restartForgetsThePreviousOneTest step 6 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "stopFailsTheStreamTest",
    edits: &[("| Stop => ended(s, GotCallbackFailure)", "| Stop => { ...s, asked: true }")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "stopFailsTheStreamTest step 4 SenderGives.asked: expected true, got false",
  },
];

/// The predicate of the spec. It is not transitive, and it fails for [`BAD`].
fn repeats(previous: u32, element: u32) -> bool {
  assert_ne!(element, BAD, "the callback failed");
  element <= previous + TOLERANCE
}

struct Repeated {
  threads: bool,
  bench: Option<SupervisedBench>,
}

impl Repeated {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Repeated {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(SupervisedBench::start(system, pick(step, "strategy"), |numbers| {
        numbers.drop_repeated_with(|previous, element| repeats(*previous, *element))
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

impl Driver for Repeated {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Repeated> for Seen {
  fn from_driver(driver: &Repeated) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Repeated {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn drop_repeated_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Repeated::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn drop_repeated_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Repeated::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn drop_repeated_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Repeated::on_this_thread);
}

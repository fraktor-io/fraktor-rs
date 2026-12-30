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

//! Replays `specs/interface/take_while_contract.qnt` on `Flow::take_while` and on
//! `FlowWithContext::take_while`, in a running stream whose sender and receiver do only what the spec
//! says.

use std::{error::Error, fmt};

use fraktor_stream_kernel::kernel::{async_time::FlowWithContext, dsl::Flow};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  resting_system::RestingSystem,
  supervised_bench::{Numbers, Seen, SupervisedBench},
};

const SPEC: &str = "specs/interface/take_while_contract.qnt";

const LIMIT: u32 = 3;
const BAD: u32 = 9;

const RUNS: &[(&str, usize)] = &[
  ("firstRefusedElementEndsTheStreamTest", 7),
  ("emptyStreamCompletesTest", 4),
  ("inclusiveEmitsTheRefusedElementTest", 5),
  ("resumeSkipsTheFailedElementTest", 7),
  ("restartSkipsTheFailedElementTest", 4),
  ("stopFailsTheStreamTest", 3),
  ("lastElementFailsUnderResumeTest", 3),
  ("lastElementPassesTest", 3),
  ("contextStaysWithItsElementTest", 6),
  ("contextFlowDropsTheRefusedElementTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugExclusiveEmitsTheRefusedElement",
    run: "contextFlowDropsTheRefusedElementTest",
    edits: &[(
      "ended(if (s.inclusive) emitted(s, element) else s, GotCompletion)",
      "ended(emitted(s, element), GotCompletion)",
    )],
    violates: ("onlyAcceptedElementsPass", "senderGivesLast"),
    diverges: r#"contextFlowDropsTheRefusedElementTest step 2 SenderGives.got: expected [{"context":1,"element":4}], got []"#,
  },
  Mutant {
    name: "BugInclusiveDropsTheRefusedElement",
    run: "inclusiveEmitsTheRefusedElementTest",
    edits: &[("ended(if (s.inclusive) emitted(s, element) else s, GotCompletion)", "ended(s, GotCompletion)")],
    violates: ("onlyAcceptedElementsPass", "senderGivesLast"),
    diverges: r#"inclusiveEmitsTheRefusedElementTest step 4 SenderGives.got: expected [{"context":1,"element":1}], got [{"context":1,"element":1},{"context":2,"element":3}]"#,
  },
  Mutant {
    name: "BugRefusalGoesOn",
    run: "firstRefusedElementEndsTheStreamTest",
    edits: &[(
      "ended(if (s.inclusive) emitted(s, element) else s, GotCompletion)",
      "if (s.inclusive) emitted(s, element) else { ...s, asked: true }",
    )],
    violates: ("firstRefusalEndsTheStream", "senderGives"),
    diverges: "firstRefusedElementEndsTheStreamTest step 6 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugResumeFailsTheStream",
    run: "lastElementFailsUnderResumeTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => ended(s, GotCallbackFailure)")],
    violates: ("onlyStopFails", "senderGivesLast"),
    diverges: r#"lastElementFailsUnderResumeTest step 2 SenderGivesLast.receiver: expected {"tag":"GotCallbackFailure"}, got {"tag":"GotCompletion"}"#,
  },
  Mutant {
    name: "BugRestartFailsTheStream",
    run: "restartSkipsTheFailedElementTest",
    edits: &[
      ("| Restart => { ...s, asked: true }", "| Restart => ended(s, GotCallbackFailure)"),
      ("\n    .then(senderGives(4)).expect(state.got == [{ element: 4, context: 2 }] and invariant)", ""),
    ],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "restartSkipsTheFailedElementTest step 2 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "stopFailsTheStreamTest",
    edits: &[("| Stop => ended(s, GotCallbackFailure)", "| Stop => { ...s, asked: true }")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "stopFailsTheStreamTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugFailureLosesTheDemand",
    run: "resumeSkipsTheFailedElementTest",
    edits: &[
      ("| Resume => { ...s, asked: true }", "| Resume => s"),
      (
        "\n    .then(senderGives(2)).expect(state.got.length() == 2 and invariant)\
         \n    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)",
        "",
      ),
    ],
    violates: ("failureAsksAgain", "senderGives"),
    diverges: "resumeSkipsTheFailedElementTest step 4 SenderGives.asked: expected false, got true",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  OfFlow,
  OfFlowWithContext,
}

#[derive(Debug)]
struct Failed;

impl fmt::Display for Failed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the callback failed")
  }
}

impl Error for Failed {}

/// The predicate of the spec, which fails for [`BAD`].
const fn accepts(element: u32) -> Result<bool, Failed> {
  if element == BAD {
    return Err(Failed);
  }
  Ok(element < LIMIT)
}

/// The same predicate, which fails with a panic.
fn judged(element: u32) -> bool {
  accepts(element).unwrap_or_else(|failed| panic!("{failed}"))
}

struct TakeWhile {
  threads: bool,
  /// The predicate fails with an `Err`, and not with a panic.
  fallible: bool,
  bench: Option<SupervisedBench>,
}

impl TakeWhile {
  const fn on_this_thread() -> Self {
    Self { threads: false, fallible: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, fallible: false, bench: None }
  }

  const fn with_errors() -> Self {
    Self { threads: false, fallible: true, bench: None }
  }

  fn append(&self, numbers: Numbers, operator: Operator, inclusive: bool) -> Numbers {
    let pairs = Flow::from_function(|pair: (u32, u32)| pair);
    match (operator, self.fallible) {
      | (Operator::OfFlow, false) => {
        numbers.via(FlowWithContext::from_tuples(pairs.take_while(|(element, _)| judged(*element), inclusive)))
      },
      | (Operator::OfFlow, true) => {
        numbers.via(FlowWithContext::from_tuples(pairs.try_take_while(|(element, _)| accepts(*element), inclusive)))
      },
      | (Operator::OfFlowWithContext, false) => numbers.take_while(|element| judged(*element), inclusive),
      | (Operator::OfFlowWithContext, true) => numbers.try_take_while(|element| accepts(*element), inclusive),
    }
  }
}

impl ReplayDriver for TakeWhile {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      let (operator, inclusive) = (pick(step, "operator"), pick(step, "inclusive"));
      self.bench = Some(SupervisedBench::start(system, pick(step, "strategy"), |numbers| {
        self.append(numbers, operator, inclusive)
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

impl Driver for TakeWhile {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<TakeWhile> for Seen {
  fn from_driver(driver: &TakeWhile) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for TakeWhile {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn take_while_replays_the_runs() {
  replay_mbt(SPEC, RUNS, TakeWhile::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn take_while_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, TakeWhile::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn try_take_while_replays_the_runs() {
  replay_mbt(SPEC, RUNS, TakeWhile::with_errors);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn take_while_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, TakeWhile::on_this_thread);
}

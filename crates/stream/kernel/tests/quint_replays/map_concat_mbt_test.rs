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

//! Replays `specs/interface/map_concat_contract.qnt` on `Flow::map_concat` and `Flow::try_map_concat`, in
//! a running stream whose sender and receiver do only what the spec says.

use fraktor_stream_kernel::kernel::dsl::Flow;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  operator_bench::{Callback, CallbackFailed, Ending, OperatorBench, Sender},
};

const SPEC: &str = "specs/interface/map_concat_contract.qnt";

/// The sender gives one number, `from * FROM + element`.
const FROM: u32 = 10;

const RUNS: &[(&str, usize)] = &[
  ("mapAndConcatTest", 9),
  ("lastCopyCompletesTest", 5),
  ("completionBehindTheLastCopyTest", 4),
  ("emptySourceTest", 2),
  ("callbackStopsTest", 3),
  ("callbackResumesTest", 5),
  ("iteratorResumesAtOnceTest", 4),
  ("iteratorStopsAtOnceTest", 3),
  ("iteratorStopsOnDemandTest", 4),
  ("iteratorRestartsOnDemandTest", 7),
  ("iteratorThrowsBehindTheSenderTest", 5),
  ("failedIteratorHoldsBackTheCompletionTest", 6),
  ("senderFailsBeforeTheRestTest", 4),
  ("receiverLeavesBeforeTheRestTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugStopGoesOn",
    run: "callbackStopsTest",
    edits: &[("| Stop => ended(s, GotCallbackFailure)", "| Stop => wentOn(s)")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "callbackStopsTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugFailureLosesTheDemand",
    run: "iteratorThrowsBehindTheSenderTest",
    edits: &[("| Resume => wentOn(s)", "| Resume => s")],
    violates: ("demandReachesTheSender", "senderGives"),
    diverges: "iteratorThrowsBehindTheSenderTest step 4 ReceiverAsks.receiver: \
               expected {\"tag\":\"Receiving\"}, got {\"tag\":\"GotCompletion\"}",
  },
  Mutant {
    name: "BugThrowMakesACopy",
    run: "iteratorStopsOnDemandTest",
    edits: &[("if (s.rest.head() == Throw) failed(taken)", "if (false) failed(taken)")],
    violates: ("copiesArriveInOrder", "senderGives"),
    diverges: "iteratorStopsOnDemandTest step 3 ReceiverAsks.got: \
               expected [{\"element\":{\"tag\":\"Broken\"},\"from\":1},{\"element\":{\"tag\":\"Broken\"},\"from\":1}], \
               got [{\"element\":{\"tag\":\"Broken\"},\"from\":1}]",
  },
  Mutant {
    name: "BugCompletesBeforeTheRest",
    run: "lastCopyCompletesTest",
    edits: &[
      ("state' = if (s.rest == []) ended(s, GotCompletion) else s,", "state' = ended(s, GotCompletion),"),
      (
        "\n    .then(receiverAsks)\
         .expect(state.receiver == GotCompletion and state.got.length() == 2 and invariant)",
        "",
      ),
    ],
    violates: ("copiesArriveInOrder", "senderCompletes"),
    diverges: "lastCopyCompletesTest step 3 SenderCompletes.receiver: \
               expected {\"tag\":\"GotCompletion\"}, got {\"tag\":\"Receiving\"}",
  },
  Mutant {
    name: "BugLastCopyLeavesTheStreamOpen",
    run: "lastCopyCompletesTest",
    edits: &[("if (after.rest == [] and s.sender == Completed) ended(after, GotCompletion) else after", "after")],
    violates: ("nothingIsLeftToWaitFor", "receiverAsks"),
    diverges: "lastCopyCompletesTest step 4 ReceiverAsks.receiver: \
               expected {\"tag\":\"Receiving\"}, got {\"tag\":\"GotCompletion\"}",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Element {
  Empty,
  Single,
  Double,
  Broken,
  BrokenAtOnce,
  Bad,
}

const ELEMENTS: [Element; 6] =
  [Element::Empty, Element::Single, Element::Double, Element::Broken, Element::BrokenAtOnce, Element::Bad];

/// What the function makes of `number`: the answers of the iterator.
fn answers_of(number: u32) -> Result<Vec<Result<u32, CallbackFailed>>, CallbackFailed> {
  match ELEMENTS[(number % FROM) as usize] {
    | Element::Empty => Ok(vec![]),
    | Element::Single => Ok(vec![Ok(number)]),
    | Element::Double => Ok(vec![Ok(number), Ok(number)]),
    | Element::Broken => Ok(vec![Ok(number), Err(CallbackFailed), Ok(number)]),
    | Element::BrokenAtOnce => Ok(vec![Err(CallbackFailed), Ok(number)]),
    | Element::Bad => Err(CallbackFailed),
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Received {
  element: Element,
  from: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotSenderFailure,
  GotCallbackFailure,
  Left,
}

/// What the two neighbours of the operator see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  asked: bool,
  wanted: bool,
  got: Vec<Received>,
  sender: Sender,
  receiver: Receiver,
}

struct Expanded {
  threads: bool,
  callback: Callback,
  given: u32,
  bench: Option<OperatorBench>,
}

impl Expanded {
  const fn new(threads: bool, callback: Callback) -> Self {
    Self { threads, callback, given: 0, bench: None }
  }

  fn start(&self, step: &dyn StepView) -> OperatorBench {
    let elements = Flow::from_function(|number: u32| number);
    let expanded = match self.callback {
      | Callback::Panics => elements.map_concat(|number| {
        let answers = answers_of(number).expect("the callback failed");
        answers.into_iter().map(|answer| answer.expect("the callback failed"))
      }),
      | Callback::ReturnsErr => elements.try_map_concat(answers_of),
    };
    OperatorBench::start(self.threads, pick(step, "strategy"), expanded)
  }

  fn play(&mut self, step: &dyn StepView) {
    let (bench, given) = (self.bench.as_mut().expect("Start comes first"), &mut self.given);
    bench.play(step, || {
      *given += 1;
      *given * FROM + pick::<Element>(step, "element") as u32
    });
  }

  fn seen(&self) -> Seen {
    let bench = self.bench.as_ref().expect("Start comes first");
    let received = |number: u32| Received { element: ELEMENTS[(number % FROM) as usize], from: number / FROM };
    Seen {
      asked: bench.asked(),
      wanted: bench.wanted(),
      got: bench.got().into_iter().map(received).collect(),
      sender: bench.sender(),
      receiver: match bench.ending() {
        | None => Receiver::Receiving,
        | Some(Ending::Completed) => Receiver::GotCompletion,
        | Some(Ending::SenderFailed) => Receiver::GotSenderFailure,
        | Some(Ending::Left) => Receiver::Left,
        | Some(Ending::Failed(error)) => {
          CallbackFailed::assert_is(&error);
          Receiver::GotCallbackFailure
        },
      },
    }
  }
}

impl ReplayDriver for Expanded {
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

impl Driver for Expanded {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Expanded> for Seen {
  fn from_driver(driver: &Expanded) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn map_concat_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || Expanded::new(false, Callback::Panics));
  replay_mbt(SPEC, RUNS, || Expanded::new(false, Callback::ReturnsErr));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn map_concat_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, || Expanded::new(true, Callback::Panics));
  replay_mbt(SPEC, RUNS, || Expanded::new(true, Callback::ReturnsErr));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn map_concat_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Expanded::new(false, Callback::Panics));
}

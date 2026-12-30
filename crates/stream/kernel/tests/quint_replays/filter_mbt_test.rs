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

//! Replays `specs/interface/filter_contract.qnt` on `filter`, `filter_not`, `try_filter` and `try_filter_not` of
//! `Source` and `Flow`, in a running stream whose sender and receiver do only what the spec says.

use std::{
  io,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  shape::{Inlet, Outlet},
  supervision::SupervisionDecider,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
  supervised_bench::Strategy,
};

const SPEC: &str = "specs/interface/filter_contract.qnt";

const LIMIT: u32 = 2;
const BAD: u32 = 9;
const PREDICATE_FAILURE: &str = "the predicate failed";
const SENDER_FAILURE: &str = "the sender failed";

const RUNS: &[(&str, usize)] = &[
  ("dropsWithoutDemandAndHoldsOneTest", 6),
  ("completionWaitsForTheHeldElementTest", 5),
  ("completesWithoutDemandTest", 3),
  ("completesWithTheLastDroppedElementTest", 2),
  ("lastElementArrivesOnDemandTest", 3),
  ("lastElementIsHeldTest", 3),
  ("oneDemandOutlivesTheDroppedElementsTest", 6),
  ("filterNotKeepsTheOthersTest", 6),
  ("resumeDropsTheFailedElementTest", 6),
  ("restartDropsTheFailedElementTest", 4),
  ("stopFailsTheStreamTest", 2),
  ("stopFailsOnTheLastElementTest", 2),
  ("resumeCompletesOnTheLastElementTest", 2),
  ("failureOvertakesTheHeldElementTest", 3),
  ("cancellationWhileHoldingTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  // What `FlowWithContext::filter` does: it asks only for a demand of its receiver.
  Mutant {
    name: "BugDroppingWaitsForADemand",
    run: "completesWithoutDemandTest",
    edits: &[("pure def dropped(s: State): State = { ...s, asked: true }", "pure def dropped(s: State): State = { ...s, asked: s.demand }")],
    violates: ("asksUnlessItHolds", "senderGives"),
    diverges: "completesWithoutDemandTest step 1 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugHoldingAsksAgain",
    run: "dropsWithoutDemandAndHoldsOneTest",
    edits: &[("{ ...s, buffer: Holding(element) }", "{ ...s, buffer: Holding(element), asked: true }")],
    violates: ("asksUnlessItHolds", "senderGives"),
    diverges: "dropsWithoutDemandAndHoldsOneTest step 3 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugCompletionOvertakesTheHeldElement",
    run: "completionWaitsForTheHeldElementTest",
    edits: &[
      ("if (s.receiver == Receiving and s.buffer == Nothing) ended", "if (s.receiver == Receiving) ended"),
      (
        ".then(senderCompletes).expect(state.receiver == Receiving and state.got == [] and invariant)\
         \n    .then(receiverAsks).then(idle)",
        ".then(senderCompletes).then(idle)",
      ),
    ],
    violates: ("completionWaitsOnlyForTheHeldElement", "senderGivesTheLast"),
    diverges: "completionWaitsForTheHeldElementTest step 2 SenderCompletes.receiver: expected {\"tag\":\"GotCompletion\"}, got {\"tag\":\"Receiving\"}",
  },
  Mutant {
    name: "BugCompletionNeverFollowsTheHeldElement",
    run: "lastElementIsHeldTest",
    edits: &[("if (s.sender == Sending) after else ended(after, GotCompletion)", "{ ...after, asked: s.sender == Sending }")],
    violates: ("completionWaitsOnlyForTheHeldElement", "receiverAsks"),
    diverges: "lastElementIsHeldTest step 2 ReceiverAsks.receiver: expected {\"tag\":\"Receiving\"}, got {\"tag\":\"GotCompletion\"}",
  },
  Mutant {
    name: "BugDroppedElementsUseUpTheDemand",
    run: "oneDemandOutlivesTheDroppedElementsTest",
    edits: &[
      ("else if (s.demand) emitted(taken, element)", "else if (s.demand and s.given == []) emitted(taken, element)"),
    ],
    violates: ("holdsOnlyWithoutDemand", "senderGivesTheLast"),
    diverges: "oneDemandOutlivesTheDroppedElementsTest step 4 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugFilterNotKeepsTheSameElements",
    run: "filterNotKeepsTheOthersTest",
    edits: &[("| FilterNot => not(element > LIMIT)", "| FilterNot => element > LIMIT")],
    violates: ("onlyPassingElementsArrive", "senderGivesTheLast"),
    diverges: "filterNotKeepsTheOthersTest step 2 SenderGives.got: expected [3], got []",
  },
  Mutant {
    name: "BugResumeFailsTheStream",
    run: "resumeDropsTheFailedElementTest",
    edits: &[
      ("| Resume => { ...s, asked: true }", "| Resume => ended(s, GotCallbackFailure)"),
      (".expect(state.asked and invariant)\n    .then(senderGives(4)).expect(state.got == [3, 4] and invariant)", ""),
    ],
    violates: ("onlyStopFails", "senderGivesTheLast"),
    diverges: "resumeDropsTheFailedElementTest step 4 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "stopFailsTheStreamTest",
    edits: &[("| Stop => ended(s, GotCallbackFailure)", "| Stop => { ...s, asked: true }")],
    violates: ("onlyStopFails", "senderGivesTheLast"),
    diverges: "stopFailsTheStreamTest step 1 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugAFailureWaitsForTheHeldElement",
    run: "failureOvertakesTheHeldElementTest",
    edits: &[(
      "state' = ended({ ...state, sender: Failed }, GotSenderFailure),",
      "state' = if (state.buffer == Nothing) ended({ ...state, sender: Failed }, GotSenderFailure)\n      else { ...state, sender: Failed },",
    )],
    violates: ("aFailureOfTheSenderDoesNotWait", "senderFails"),
    diverges: "failureOvertakesTheHeldElementTest step 2 SenderFails.receiver: expected {\"tag\":\"Receiving\"}, got {\"tag\":\"GotSenderFailure\"}",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  Filter,
  FilterNot,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Completed,
  Failed,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotCallbackFailure,
  GotSenderFailure,
  Left,
}

/// What the two neighbours of the operator see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  asked: bool,
  got: Vec<u32>,
  sender: Sender,
  receiver: Receiver,
}

/// Where the operator is called, and whether its predicate returns a failure or panics.
#[derive(Clone, Copy, Debug)]
enum Form {
  Source,
  Flow,
  TrySource,
  TryFlow,
}

const FORMS: [Form; 4] = [Form::Source, Form::Flow, Form::TrySource, Form::TryFlow];

fn exceeds(element: u32) -> bool {
  assert_ne!(element, BAD, "{PREDICATE_FAILURE}");
  element > LIMIT
}

fn try_exceeds(element: u32) -> io::Result<bool> {
  if element == BAD {
    return Err(io::Error::other(PREDICATE_FAILURE));
  }
  Ok(element > LIMIT)
}

/// Appends the operator, which runs next to the source unless `form` is a flow of its own.
fn filtered(source: Source<u32>, form: Form, operator: Operator) -> Source<u32> {
  let flow = || Flow::from_function(|element: u32| element);
  match (form, operator) {
    | (Form::Source, Operator::Filter) => source.filter(|element| exceeds(*element)),
    | (Form::Source, Operator::FilterNot) => source.filter_not(|element| exceeds(*element)),
    | (Form::TrySource, Operator::Filter) => source.try_filter(|element| try_exceeds(*element)),
    | (Form::TrySource, Operator::FilterNot) => source.try_filter_not(|element| try_exceeds(*element)),
    | (Form::Flow, Operator::Filter) => source.via(flow().filter(|element| exceeds(*element))),
    | (Form::Flow, Operator::FilterNot) => source.via(flow().filter_not(|element| exceeds(*element))),
    | (Form::TryFlow, Operator::Filter) => source.via(flow().try_filter(|element| try_exceeds(*element))),
    | (Form::TryFlow, Operator::FilterNot) => source.via(flow().try_filter_not(|element| try_exceeds(*element))),
  }
}

/// A running stream of one operator between a sender and a receiver that the spec moves.
struct Bench {
  system: RestingSystem,
  sender: PortUser,
  receiver: PortUser,
  /// How the test ended the sender.
  ended: Option<Sender>,
  got: Arc<Mutex<Vec<u32>>>,
}

impl Bench {
  fn start(system: RestingSystem, form: Form, operator: Operator, strategy: Strategy) -> Self {
    let (sender, receiver) = (PortUser::default(), PortUser::default());
    let got = Arc::new(Mutex::new(Vec::new()));
    let decider = match strategy {
      | Strategy::Stop => SupervisionDecider::stopping(),
      | Strategy::Resume => SupervisionDecider::resuming(),
      | Strategy::Restart => SupervisionDecider::restarting(),
    };
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    let elements = got.clone();
    let recorded = Flow::from_function(move |element| {
      elements.lock().expect("elements").push(element);
      element
    });
    filtered(source, form, operator)
      .add_attributes(Attributes::supervision_strategy(decider))
      .via(recorded)
      .to(sink)
      .run(&system.materializer)
      .expect("a running stream");
    let mut bench = Self { system, sender, receiver, ended: None, got };
    bench.system.rest();
    bench
  }

  fn end_sender(&mut self, end: Sender, act: Act) {
    self.ended = Some(end);
    self.sender.act(act);
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "ReceiverAsks" => self.receiver.act(Act::Ask),
      | "ReceiverCancels" => self.receiver.act(Act::CancelWithoutCause),
      | "SenderGives" => self.sender.act(Act::Give(pick(step, "element"))),
      | "SenderGivesTheLast" => self.end_sender(Sender::Completed, Act::GiveTheLast(pick(step, "element"))),
      | "SenderCompletes" => self.end_sender(Sender::Completed, Act::Complete),
      | "SenderFails" => self.end_sender(Sender::Failed, Act::Fail(StreamError::from_message(SENDER_FAILURE))),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn seen(&self) -> Seen {
    let (sender, receiver) = (self.sender.sight(), self.receiver.sight());
    Seen {
      asked: sender.asked && sender.output_end.is_none(),
      got: self.got.lock().expect("elements").clone(),
      sender: match sender.output_end {
        | None => Sender::Sending,
        | Some("cancelled") => Sender::Cancelled,
        | Some(_) => self.ended.expect("the test ended the sender"),
      },
      receiver: match (receiver.input_end, receiver.failure.as_ref().map(ToString::to_string)) {
        | (None, _) => Receiver::Receiving,
        | (Some("completed"), None) => Receiver::GotCompletion,
        | (Some("left"), None) => Receiver::Left,
        | (Some("failed"), Some(error)) if error == SENDER_FAILURE => Receiver::GotSenderFailure,
        | (Some("failed"), Some(error)) if error.contains(PREDICATE_FAILURE) => Receiver::GotCallbackFailure,
        | end => panic!("the spec has no such end: {end:?}"),
      },
    }
  }
}

struct Filtering {
  threads: bool,
  form: Form,
  bench: Option<Bench>,
}

impl Filtering {
  const fn on_this_thread(form: Form) -> Self {
    Self { threads: false, form, bench: None }
  }

  const fn on_threads(form: Form) -> Self {
    Self { threads: true, form, bench: None }
  }
}

impl ReplayDriver for Filtering {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, self.form, pick(step, "operator"), pick(step, "strategy")));
      return Ok(());
    }
    self.bench.as_mut().expect("Start comes first").play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for Filtering {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Filtering> for Seen {
  fn from_driver(driver: &Filtering) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Filtering {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn filter_replays_the_runs() {
  for form in FORMS {
    replay_mbt(SPEC, RUNS, || Filtering::on_this_thread(form));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn filter_replays_the_runs_on_threads() {
  for form in FORMS {
    replay_mbt(SPEC, RUNS, || Filtering::on_threads(form));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn filter_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Filtering::on_this_thread(Form::Source));
}

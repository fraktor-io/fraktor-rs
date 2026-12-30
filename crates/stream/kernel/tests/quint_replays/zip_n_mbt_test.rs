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

//! Replays `specs/interface/zip_n_contract.qnt` on `ZipN` and `ZipWithN`, in a running stream whose senders
//! and receiver do only what the spec says.

use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  fmt,
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph},
  error::StreamError,
  graph_ops::{
    zip_unzip::{ZipN, ZipWithN},
    GraphDsl,
  },
  shape::{Inlet, Outlet, UniformFanInShape},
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

const SPEC: &str = "specs/interface/zip_n_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("rowsArriveInOrderTest", 9),
  ("otherInputHoldsAnElementTest", 4),
  ("completionNeedsNoDemandTest", 5),
  ("bothCompleteBehindTheirElementsTest", 6),
  ("lastElementWaitsForItsRowTest", 4),
  ("emptyInputEndsTheStreamTest", 4),
  ("failureLosesTheWaitingElementsTest", 3),
  ("receiverCancelsAllInputsTest", 3),
  ("threeInputsTest", 5),
  ("oneInputTest", 5),
  ("noInputTest", 4),
  ("noInputLosesTheDemandTest", 2),
  ("stopFailsTheStreamTest", 4),
  ("stopFailsAtTheDemandTest", 4),
  ("resumeDropsTheRowTest", 6),
  ("restartDropsTheRowTest", 9),
  ("droppedLastRowEndsTheStreamTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugEveryRowIsTheFirst",
    run: "oneInputTest",
    edits: &[("got: s.got.append(zipped(s, s.rows))", "got: s.got.append(zipped(s, 1))")],
    violates: ("rowsStayAligned", "receiverAsks"),
    diverges: "oneInputTest step 4 ReceiverAsks.got: expected [[1],[1]], got [[1],[2]]",
  },
  Mutant {
    name: "BugDemandMissesTheFullRow",
    run: "otherInputHoldsAnElementTest",
    edits: &[("if (s.waiting == s.inputs) rowLeaves(s) else s", "s")],
    violates: ("fullRowLeavesOnDemand", "receiverAsks"),
    diverges: "otherInputHoldsAnElementTest step 3 ReceiverAsks.cancelled: expected [], got [0]",
  },
  Mutant {
    name: "BugNoRowWithoutInput",
    run: "noInputTest",
    edits: &[("if (s.waiting == s.inputs) rowLeaves(s) else s", "if (s.inputs != Set() and s.waiting == s.inputs) rowLeaves(s) else s"), ("start(ZipN, Set(), Stop, 1)\n    .then(receiverAsks).then(receiverAsks)", "start(ZipN, Set(), Stop, 1)\n    .then(receiverAsks)")],
    violates: ("fullRowLeavesOnDemand", "receiverAsks"),
    diverges: "noInputTest step 1 ReceiverAsks.demanded: expected true, got false",
  },
  Mutant {
    name: "BugRowIsNotAskedAgain",
    run: "completionNeedsNoDemandTest",
    edits: &[("ended(s, GotCompletion) else { ...s, asks: s.inputs }", "ended(s, GotCompletion) else s")],
    violates: ("emptyInputsAreAsked", "receiverAsks"),
    diverges: "completionNeedsNoDemandTest step 3 SenderGives.asks: expected [], got [0,1]",
  },
  Mutant {
    name: "BugStreamOutlivesAnEmptyInput",
    run: "emptyInputEndsTheStreamTest",
    edits: &[("if (s.waiting.contains(input)) s else ended(s, GotCompletion)", "s")],
    violates: ("noStreamOutlivesAnEmptyInput", "senderCompletes"),
    diverges: "emptyInputEndsTheStreamTest step 3 SenderCompletes.asks: expected [0], got []",
  },
  Mutant {
    name: "BugCompletionTakesAnExtraPull",
    run: "lastElementWaitsForItsRowTest",
    edits: &[("if (s.gone != Set()) ended(s, GotCompletion) else { ...s, asks: s.inputs }", "{ ...s, asks: s.inputs.exclude(s.gone) }")],
    violates: ("noStreamOutlivesAnEmptyInput", "senderGivesLast"),
    diverges: r#"lastElementWaitsForItsRowTest step 3 SenderGivesLast.receiver: expected {"tag":"Receiving"}, got {"tag":"GotCompletion"}"#,
  },
  Mutant {
    name: "BugCompletionLosesTheLastElement",
    run: "bothCompleteBehindTheirElementsTest",
    edits: &[("if (s.waiting.contains(input)) s else ended(s, GotCompletion)", "ended(s, GotCompletion)"), (".then(senderCompletes(0)).then(senderCompletes(1))\n    .expect(state.receiver == Receiving and state.asks == Set() and invariant)\n    .then(receiverAsks)\n", ".then(senderCompletes(0))\n")],
    violates: ("lastElementsGetTheirRow", "senderCompletes"),
    diverges: "bothCompleteBehindTheirElementsTest step 3 SenderCompletes.cancelled: expected [1], got []",
  },
  Mutant {
    name: "BugFailureIsACompletion",
    run: "failureLosesTheWaitingElementsTest",
    edits: &[("failed: Set(input) }, GotSenderFailure)", "failed: Set(input) }, GotCompletion)")],
    violates: ("failureEndsAtOnce", "senderFails"),
    diverges: r#"failureLosesTheWaitingElementsTest step 2 SenderFails.receiver: expected {"tag":"GotCompletion"}, got {"tag":"GotSenderFailure"}"#,
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "stopFailsTheStreamTest",
    edits: &[("if (s.strategy == Stop) ended(s, GotCallbackFailure) else goesOn(s)", "goesOn(s)")],
    violates: ("onlyStopFails", "receiverAsks"),
    diverges: "stopFailsTheStreamTest step 3 SenderGives.asks: expected [0,1], got []",
  },
  Mutant {
    name: "BugResumeFailsTheStream",
    run: "droppedLastRowEndsTheStreamTest",
    edits: &[("if (s.strategy == Stop) ended", "if (s.strategy != Restart) ended")],
    violates: ("onlyStopFails", "receiverAsks"),
    diverges: r#"droppedLastRowEndsTheStreamTest step 3 ReceiverAsks.receiver: expected {"tag":"GotCallbackFailure"}, got {"tag":"GotCompletion"}"#,
  },
  Mutant {
    name: "BugRestartFailsTheStream",
    run: "restartDropsTheRowTest",
    edits: &[("if (s.strategy == Stop) ended", "if (s.strategy != Resume) ended"), (" and state.demanded and invariant)\n    .then(senderGives(1)).then(senderGives(0))\n    .expect(state.got == [[1, 11, 2], [3, 13, 2]] and invariant)", " and state.demanded and invariant)")],
    violates: ("onlyStopFails", "receiverAsks"),
    diverges: "restartDropsTheRowTest step 6 SenderGives.asks: expected [], got [0,1]",
  },
  Mutant {
    name: "BugDroppedRowTakesTheDemand",
    run: "resumeDropsTheRowTest",
    edits: &[("GotCallbackFailure) else goesOn(s)", "GotCallbackFailure) else goesOn({ ...s, demanded: false })")],
    violates: ("droppedRowKeepsTheDemand", "receiverAsks"),
    diverges: "resumeDropsTheRowTest step 3 ReceiverAsks.demanded: expected false, got true",
  },
  Mutant {
    name: "BugEndCancelsNoInput",
    run: "receiverCancelsAllInputsTest",
    edits: &[("cancelled: s.inputs.exclude(s.gone), demanded", "cancelled: Set(), demanded")],
    violates: ("endCancelsTheRest", "receiverCancels"),
    diverges: "receiverCancelsAllInputsTest step 2 ReceiverCancels.cancelled: expected [], got [0,2]",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  ZipN,
  ZipWithN,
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

/// What the neighbours of the operator see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  asks: BTreeSet<u32>,
  cancelled: BTreeSet<u32>,
  demanded: bool,
  got: Vec<Vec<u32>>,
  receiver: Receiver,
}

#[derive(Debug)]
struct Failed;

impl fmt::Display for Failed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the zipper failed")
  }
}

impl Error for Failed {}

/// The zipper of the spec, which puts the size of the row behind it and fails for row `fails_at`.
fn zipper(fails_at: u32) -> impl Fn(Vec<u32>) -> Result<Vec<u32>, Failed> + Send + Sync + 'static {
  let rows = AtomicU32::new(0);
  move |mut row| {
    if rows.fetch_add(1, Ordering::SeqCst) + 1 == fails_at {
      return Err(Failed);
    }
    row.push(u32::try_from(row.len()).expect("a short row"));
    Ok(row)
  }
}

struct Sender {
  user: PortUser,
  given: u32,
}

struct Bench {
  system: RestingSystem,
  senders: BTreeMap<u32, Sender>,
  receiver: PortUser,
  demands: usize,
  got: Arc<Mutex<Vec<Vec<u32>>>>,
}

impl Bench {
  fn start(system: RestingSystem, fallible: bool, step: &dyn StepView) -> Self {
    let inputs: BTreeSet<u32> = pick(step, "inputs");
    let decider = match pick(step, "strategy") {
      | Strategy::Stop => SupervisionDecider::stopping(),
      | Strategy::Resume => SupervisionDecider::resuming(),
      | Strategy::Restart => SupervisionDecider::restarting(),
    };
    let mut b = GraphDsl::new();
    let supervised = Attributes::supervision_strategy(decider);
    let (ports, zipper) = (inputs.len(), zipper(pick(step, "failsAt")));
    let (zip, mat): (UniformFanInShape<u32, Vec<u32>>, _) = match (pick(step, "operator"), fallible) {
      | (Operator::ZipN, _) => b.add_mat_with_attributes(ZipN::new(ports).expect("ports"), supervised),
      | (Operator::ZipWithN, true) => {
        b.add_mat_with_attributes(ZipWithN::try_new(ports, zipper).expect("ports"), supervised)
      },
      | (Operator::ZipWithN, false) => {
        let zipper = move |row| zipper(row).unwrap_or_else(|failed| panic!("{failed}"));
        b.add_mat_with_attributes(ZipWithN::new(ports, zipper).expect("ports"), supervised)
      },
    };
    b.discard(mat).expect("a value of the graph");
    let senders: BTreeMap<_, _> =
      inputs.into_iter().map(|input| (input, Sender { user: PortUser::default(), given: 0 })).collect();
    for sender in senders.values() {
      let outlet = b.add(sender.user.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
      b.from(outlet).to_fan_in(&zip).expect("a free inlet");
    }
    let (receiver, got) = (PortUser::default(), Arc::new(Mutex::new(Vec::new())));
    let rows = got.clone();
    let recorded = Flow::from_function(move |row: Vec<u32>| {
      rows.lock().expect("rows").push(row);
      0_u32
    });
    let (recorder, mat) = recorded.graph().add_to(&mut b).expect("the recorder joins the graph");
    b.discard(mat).expect("a value of the graph");
    let inlet = b.add(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
    b.from(zip.outlet()).via(&recorder).expect("a free outlet").to(inlet).expect("a free inlet");
    RunnableGraph::from_graph(b.build_closed().expect("a closed graph"))
      .run(&system.materializer)
      .expect("a running stream");
    let mut bench = Self { system, senders, receiver, demands: 0, got };
    bench.system.rest();
    bench
  }

  fn sender(&mut self, step: &dyn StepView) -> (u32, &mut Sender) {
    let input = pick(step, "input");
    (input, self.senders.get_mut(&input).expect("an input of the run"))
  }

  /// The next element of an input, as `elementsOf` of the spec has it.
  fn give(&mut self, step: &dyn StepView, last: bool) {
    let (input, sender) = self.sender(step);
    sender.given += 1;
    let give = Act::Give(10 * input + sender.given);
    sender.user.act(if last { Act::All(vec![give, Act::Complete]) } else { give });
  }

  /// Plays one step of the spec behind `Start`.
  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "ReceiverAsks" => {
        self.demands += 1;
        self.receiver.act(Act::Ask);
      },
      | "ReceiverCancels" => self.receiver.act(Act::CancelWithoutCause),
      | "SenderGives" => self.give(step, false),
      | "SenderGivesLast" => self.give(step, true),
      | "SenderCompletes" => self.sender(step).1.user.act(Act::Complete),
      | "SenderFails" => self.sender(step).1.user.act(Act::Fail(StreamError::from_message("the sender failed"))),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn inputs_where(&self, holds: impl Fn(&PortUser) -> bool) -> BTreeSet<u32> {
    self.senders.iter().filter(|(_, sender)| holds(&sender.user)).map(|(input, _)| *input).collect()
  }

  fn seen(&self) -> Seen {
    let receiver = self.receiver.sight();
    let got = self.got.lock().expect("rows").clone();
    Seen {
      asks: self.inputs_where(|user| {
        let sight = user.sight();
        sight.asked && sight.output_end.is_none()
      }),
      cancelled: self.inputs_where(|user| user.sight().output_end == Some("cancelled")),
      demanded: receiver.input_end.is_none() && self.demands > got.len(),
      got,
      receiver: match (receiver.input_end, receiver.failure.as_ref().map(ToString::to_string).as_deref()) {
        | (None, _) => Receiver::Receiving,
        | (Some("completed"), None) => Receiver::GotCompletion,
        | (Some("left"), None) => Receiver::Left,
        | (Some("failed"), Some("the sender failed")) => Receiver::GotSenderFailure,
        | (Some("failed"), Some(error)) if error.contains("the zipper failed") => Receiver::GotCallbackFailure,
        | end => panic!("the spec has no such end: {end:?}"),
      },
    }
  }
}

struct Zip {
  threads: bool,
  /// The zipper fails with an `Err`, and not with a panic.
  fallible: bool,
  bench: Option<Bench>,
}

impl Zip {
  const fn on_this_thread() -> Self {
    Self { threads: false, fallible: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, fallible: false, bench: None }
  }

  const fn with_errors() -> Self {
    Self { threads: false, fallible: true, bench: None }
  }
}

impl ReplayDriver for Zip {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, self.fallible, step));
      return Ok(());
    }
    self.bench.as_mut().expect("Start comes first").play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for Zip {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Zip> for Seen {
  fn from_driver(driver: &Zip) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Zip {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_n_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Zip::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_n_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Zip::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn try_zip_with_n_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Zip::with_errors);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_n_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Zip::on_this_thread);
}

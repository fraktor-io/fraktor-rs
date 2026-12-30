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

//! Replays `specs/interface/zip_latest_with_contract.qnt` on `ZipLatestWith` and on the operators of the DSL that
//! add it, in a running stream whose senders and receiver do only what the spec says.

use std::{
  collections::{BTreeMap, BTreeSet},
  convert::identity,
  error::Error,
  fmt,
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Source},
  error::StreamError,
  graph_ops::{zip_unzip::latest_with::ZipLatestWith, GraphDsl, GraphFragment, PortOps},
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

const SPEC: &str = "specs/interface/zip_latest_with_contract.qnt";

/// The runs with two inputs, which `zipLatestWith` of a source or a flow can play as well.
const PAIR_RUNS: &[(&str, usize)] = &[
  ("everyNewElementMakesARowTest", 9),
  ("aNewerElementReplacesTheOldTest", 5),
  ("theSameElementsLeaveOnceTest", 6),
  ("eagerCompletionWaitsForTheRowTest", 5),
  ("theLastCompletionEndsTheStreamTest", 8),
  ("theLastRowOutlivesEveryInputTest", 4),
  ("anEmptyInputEndsTheStreamTest", 4),
  ("aFailureLosesTheWaitingRowTest", 4),
  ("aFailedZipperEndsTheStreamTest", 6),
  ("resumeDoesNotSaveTheStreamTest", 4),
  ("restartDoesNotSaveTheStreamTest", 4),
];

const RUNS_OF_THREE: &[(&str, usize)] = &[
  ("elementsWithoutADemandShareARowTest", 8),
  ("theLastElementsMakeARowTest", 5),
  ("anEmptyInputEndsAPatientStreamTest", 3),
  ("theReceiverCancelsTheOpenInputsTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugRowNeedsOneInput",
    run: "aNewerElementReplacesTheOldTest",
    edits: &[("fresh and hasAllValues(s.inputs, given)", "fresh and s.inputs.exists(i => given.get(i) > 0)")],
    violates: ("rowsNeedEveryInput", "senderGives"),
    diverges: "aNewerElementReplacesTheOldTest step 2 ReceiverAsks.demanded: expected false, got true",
  },
  Mutant {
    name: "BugRowTakesTheElementBefore",
    run: "aNewerElementReplacesTheOldTest",
    edits: &[("latest(s.inputs, given) else s.row", "latest(s.inputs, s.given) else s.row")],
    violates: ("rowsAreTheLatest", "senderGivesLast"),
    diverges: "aNewerElementReplacesTheOldTest step 4 SenderGives.row: expected [2,10], got [2,11]",
  },
  Mutant {
    name: "BugTheSameElementsLeaveAgain",
    run: "theSameElementsLeaveOnceTest",
    edits: &[("val leaves = demanded and fresh and hasAllValues", "val leaves = demanded and hasAllValues"), (".then(receiverAsks).expect(state.rows == 1 and state.demanded and invariant)", ".then(receiverAsks).then(receiverAsks)")],
    violates: ("everyRowTakesANewElement", "receiverAsks"),
    diverges: "theSameElementsLeaveOnceTest step 4 ReceiverAsks.demanded: expected false, got true",
  },
  Mutant {
    name: "BugElementWaitsForTheNextDemand",
    run: "aNewerElementReplacesTheOldTest",
    edits: &[("val leaves = demanded and fresh and", "val leaves = demanded and not(s.demanded) and fresh and")],
    violates: ("newElementsLeaveOnDemand", "senderGives"),
    diverges: "aNewerElementReplacesTheOldTest step 4 SenderGives.asks: expected [], got [0,1]",
  },
  Mutant {
    name: "BugRowIsNotAskedAgain",
    run: "theSameElementsLeaveOnceTest",
    edits: &[("else if (leaves) s.inputs.exclude(gone) else asks", "else asks")],
    violates: ("seenInputsAreAsked", "senderGivesLast"),
    diverges: "theSameElementsLeaveOnceTest step 3 SenderGives.asks: expected [], got [0,1]",
  },
  Mutant {
    name: "BugStreamOutlivesAnEmptyInput",
    run: "anEmptyInputEndsAPatientStreamTest",
    edits: &[("if (isEmpty or isOver) GotCompletion", "if (isOver) GotCompletion")],
    violates: ("noStreamOutlivesAnEmptyInput", "senderCompletes"),
    diverges: "anEmptyInputEndsAPatientStreamTest step 2 SenderCompletes.asks: expected [1], got []",
  },
  Mutant {
    name: "BugEagerStreamWaitsForEveryInput",
    run: "everyNewElementMakesARowTest",
    edits: &[("val isOver = willShutDown(state, gone)", "val isOver = gone == state.inputs")],
    violates: ("completionWaitsOnlyForARow", "senderCompletes"),
    diverges: "everyNewElementMakesARowTest step 8 SenderCompletes.asks: expected [0], got []",
  },
  Mutant {
    name: "BugTheLastRowDoesNotEndTheStream",
    run: "eagerCompletionWaitsForTheRowTest",
    edits: &[("val ends = fails or (leaves and willShutDown(s, gone))", "val ends = fails")],
    violates: ("completionWaitsOnlyForARow", "senderGivesLast"),
    diverges: "eagerCompletionWaitsForTheRowTest step 4 ReceiverAsks.asks: expected [1], got []",
  },
  Mutant {
    name: "BugPatientStreamEndsWithTheFirstInput",
    run: "theLastCompletionEndsTheStreamTest",
    edits: &[("val isOver = willShutDown(state, gone)", "val isOver = gone != Set()"), ("\n    .then(senderGives(0)).then(receiverAsks).expect(state.row == [2, 11] and invariant)\n    .then(senderCompletes(0)).expect(state.receiver == GotCompletion and state.rows == 2 and invariant)", "")],
    violates: ("completionLosesNoRow", "senderCompletes"),
    diverges: "theLastCompletionEndsTheStreamTest step 4 SenderCompletes.asks: expected [], got [0]",
  },
  Mutant {
    name: "BugCompletionLosesTheRow",
    run: "eagerCompletionWaitsForTheRowTest",
    edits: &[("val isOver = willShutDown(state, gone) and not(state.fresh)", "val isOver = willShutDown(state, gone)"), (".then(senderCompletes(0)).expect(state.receiver == Receiving and invariant)\n    .then(receiverAsks)\n", ".then(senderCompletes(0))\n")],
    violates: ("completionLosesNoRow", "senderCompletes"),
    diverges: "eagerCompletionWaitsForTheRowTest step 3 SenderCompletes.cancelled: expected [1], got []",
  },
  Mutant {
    name: "BugFailureIsACompletion",
    run: "aFailureLosesTheWaitingRowTest",
    edits: &[("true, GotSenderFailure)", "true, GotCompletion)")],
    violates: ("failureEndsAtOnce", "senderFails"),
    diverges: r#"aFailureLosesTheWaitingRowTest step 3 SenderFails.receiver: expected {"tag":"GotCompletion"}, got {"tag":"GotSenderFailure"}"#,
  },
  Mutant {
    name: "BugEndCancelsNoInput",
    run: "theReceiverCancelsTheOpenInputsTest",
    edits: &[("cancelled: if (receiver == Receiving) Set() else s.inputs.exclude(gone)", "cancelled: Set()")],
    violates: ("endCancelsTheRest", "receiverCancels"),
    diverges: "theReceiverCancelsTheOpenInputsTest step 2 ReceiverCancels.cancelled: expected [], got [0,2]",
  },
  Mutant {
    name: "BugResumeDropsTheRow",
    run: "resumeDoesNotSaveTheStreamTest",
    edits: &[("val ends = fails or (leaves and willShutDown(s, gone))", "val ends = leaves and willShutDown(s, gone)"), ("if (fails) GotCallbackFailure else if (ends)", "if (ends)")],
    violates: ("rowsAreTheLatest", "senderGives"),
    diverges: "resumeDoesNotSaveTheStreamTest step 3 ReceiverAsks.asks: expected [0,1], got []",
  },
];

/// How the stream gets its junction.
#[derive(Clone, Copy)]
enum Operator {
  Junction,
  Source,
  Flow,
  Ports,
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
  rows: usize,
  row: Vec<u32>,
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

/// The zipper of the spec, which fails for row `fails_at`.
struct Zipper {
  rows: AtomicU32,
  fails_at: u32,
}

impl Zipper {
  fn try_zip(&self, row: Vec<u32>) -> Result<Vec<u32>, Failed> {
    if self.rows.fetch_add(1, Ordering::SeqCst) + 1 == self.fails_at {
      return Err(Failed);
    }
    Ok(row)
  }

  fn zip(&self, row: Vec<u32>) -> Vec<u32> {
    self.try_zip(row).unwrap_or_else(|failed| panic!("{failed}"))
  }
}

/// What a driver runs the spec on.
#[derive(Clone, Copy)]
struct Setting {
  operator: Operator,
  /// The zipper fails with an `Err`, and not with a panic.
  fallible: bool,
  threads: bool,
}

impl Setting {
  /// Leads the senders through the operator, and what it emits to `emitted`.
  fn combine(self, b: &mut GraphDsl, senders: Vec<Source<u32>>, eager: bool, zipper: Zipper, emitted: Inlet<Vec<u32>>) {
    match (self.operator, <[Source<u32>; 2]>::try_from(senders)) {
      | (Operator::Junction, Ok([first, second])) => {
        let (in0, in1, out) = self.junction_of_two(b, eager, zipper);
        add_source(b, &first).to(in0).expect("a free inlet");
        add_source(b, &second).to(in1).expect("a free inlet");
        b.connect(out, emitted).expect("free ports");
      },
      | (Operator::Junction, Err(senders)) => {
        let ([in0, in1, in2], out) = self.junction_of_three(b, eager, zipper);
        for (sender, inlet) in senders.iter().zip([in0, in1, in2]) {
          add_source(b, sender).to(inlet).expect("a free inlet");
        }
        b.connect(out, emitted).expect("free ports");
      },
      | (Operator::Source, Ok([first, second])) => {
        let combined = if self.fallible {
          first.try_zip_latest_with(second, eager, move |left, right| zipper.try_zip(vec![left, right]))
        } else {
          first.zip_latest_with(second, eager, move |left, right| zipper.zip(vec![left, right]))
        };
        add_source(b, &combined).to(emitted).expect("a free inlet");
      },
      | (Operator::Flow, Ok([first, second])) => {
        let flow = Flow::from_function(identity);
        let combined = if self.fallible {
          flow.try_zip_latest_with(second, eager, move |left, right| zipper.try_zip(vec![left, right]))
        } else {
          flow.zip_latest_with(second, eager, move |left, right| zipper.zip(vec![left, right]))
        };
        let (combined, mat) = combined.graph().add_to(b).expect("the flow joins the graph");
        b.discard(mat).expect("a value of the graph");
        add_source(b, &first).via(&combined).expect("a free inlet").to(emitted).expect("a free inlet");
      },
      | (Operator::Ports, Ok([first, second])) => {
        let outlet = add_source(b, &first);
        let combined = if self.fallible {
          outlet.try_zip_latest_with(second, eager, move |left, right| zipper.try_zip(vec![left, right]))
        } else {
          outlet.zip_latest_with(second, eager, move |left, right| zipper.zip(vec![left, right]))
        };
        combined.expect("a free outlet").to(emitted).expect("a free inlet");
      },
      | (_, Err(senders)) => panic!("the operator has two inputs, not {}", senders.len()),
    }
  }

  fn junction_of_two(
    self,
    b: &mut GraphDsl,
    eager: bool,
    zipper: Zipper,
  ) -> (Inlet<u32>, Inlet<u32>, Outlet<Vec<u32>>) {
    let zip = b.add(if self.fallible {
      ZipLatestWith::try_new(move |(first, second)| zipper.try_zip(vec![first, second]), eager)
    } else {
      ZipLatestWith::new(move |(first, second)| zipper.zip(vec![first, second]), eager)
    });
    let (in0, in1) = zip.inlets();
    (in0, in1, zip.out())
  }

  fn junction_of_three(self, b: &mut GraphDsl, eager: bool, zipper: Zipper) -> ([Inlet<u32>; 3], Outlet<Vec<u32>>) {
    let zip = b.add(if self.fallible {
      ZipLatestWith::try_new(move |(first, second, third)| zipper.try_zip(vec![first, second, third]), eager)
    } else {
      ZipLatestWith::new(move |(first, second, third)| zipper.zip(vec![first, second, third]), eager)
    });
    let (in0, in1, in2) = zip.inlets();
    ([in0, in1, in2], zip.out())
  }
}

fn add_source<'a, T: Send + 'static>(b: &'a mut GraphDsl, source: &Source<T>) -> PortOps<'a, T> {
  let (outlet, mat) = source.graph().add_to(b).expect("the source joins the graph");
  b.discard(mat).expect("a value of the graph");
  b.from(outlet)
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
  fn start(setting: Setting, step: &dyn StepView) -> Self {
    let system = if setting.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
    let decider = match pick(step, "strategy") {
      | Strategy::Stop => SupervisionDecider::stopping(),
      | Strategy::Resume => SupervisionDecider::resuming(),
      | Strategy::Restart => SupervisionDecider::restarting(),
    };
    let senders: BTreeMap<_, _> = pick::<BTreeSet<u32>>(step, "inputs")
      .into_iter()
      .map(|input| (input, Sender { user: PortUser::default(), given: 0 }))
      .collect();
    let sources = senders.values().map(|sender| {
      let stage = sender.user.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
      Source::from_graph(GraphFragment::from_stage(stage))
    });
    let (receiver, got) = (PortUser::default(), Arc::new(Mutex::new(Vec::new())));
    let rows = got.clone();
    let recorded = Flow::from_function(move |row: Vec<u32>| {
      rows.lock().expect("rows").push(row);
      0_u32
    });
    let mut b = GraphDsl::new();
    let (recorder, mat) = recorded.graph().add_to(&mut b).expect("the recorder joins the graph");
    b.discard(mat).expect("a value of the graph");
    let inlet = b.add(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
    b.connect(recorder.outlet(), inlet).expect("free ports");
    let zipper = Zipper { rows: AtomicU32::new(0), fails_at: pick(step, "failsAt") };
    setting.combine(&mut b, sources.collect(), pick(step, "eager"), zipper, recorder.inlet());
    RunnableGraph::from_graph(b.build_closed().expect("a closed graph"))
      .with_attributes(Attributes::supervision_strategy(decider))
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

  /// The next element of an input, as `latest` of the spec has it.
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
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn inputs_where(&self, holds: impl Fn(&PortUser) -> bool) -> BTreeSet<u32> {
    self.senders.iter().filter(|(_, sender)| holds(&sender.user)).map(|(input, _)| *input).collect()
  }

  fn seen(&self) -> Seen {
    let receiver = self.receiver.sight();
    let got = self.got.lock().expect("rows");
    Seen {
      asks: self.inputs_where(|user| {
        let sight = user.sight();
        sight.asked && sight.output_end.is_none()
      }),
      cancelled: self.inputs_where(|user| user.sight().output_end == Some("cancelled")),
      demanded: receiver.input_end.is_none() && self.demands > got.len(),
      rows: got.len(),
      row: got.last().cloned().unwrap_or_default(),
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
  setting: Setting,
  bench: Option<Bench>,
}

impl Zip {
  const fn new(operator: Operator, fallible: bool) -> Self {
    Self { setting: Setting { operator, fallible, threads: false }, bench: None }
  }

  const fn on_threads() -> Self {
    Self { setting: Setting { operator: Operator::Junction, fallible: false, threads: true }, bench: None }
  }
}

impl ReplayDriver for Zip {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      self.bench = Some(Bench::start(self.setting, step));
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
      assert_eq!(bench.system.pooled_runs() > 0, self.setting.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_latest_with_replays_the_runs() {
  replay_mbt(SPEC, PAIR_RUNS, || Zip::new(Operator::Junction, false));
  replay_mbt(SPEC, RUNS_OF_THREE, || Zip::new(Operator::Junction, false));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_latest_with_replays_the_runs_on_threads() {
  replay_mbt(SPEC, PAIR_RUNS, Zip::on_threads);
  replay_mbt(SPEC, RUNS_OF_THREE, Zip::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn try_zip_latest_with_replays_the_runs() {
  replay_mbt(SPEC, PAIR_RUNS, || Zip::new(Operator::Junction, true));
  replay_mbt(SPEC, RUNS_OF_THREE, || Zip::new(Operator::Junction, true));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_operators_replay_the_runs() {
  for operator in [Operator::Source, Operator::Flow, Operator::Ports] {
    replay_mbt(SPEC, PAIR_RUNS, || Zip::new(operator, false));
    replay_mbt(SPEC, PAIR_RUNS, || Zip::new(operator, true));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_latest_with_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Zip::new(Operator::Junction, false));
}

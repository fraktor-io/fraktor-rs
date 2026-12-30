// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/unzip_with_contract.qnt` on `UnzipWith` in a running graph, between a sender and
//! two receivers that do only what the spec says.

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_domain::graph_ops::GraphWiringError;
use fraktor_stream_kernel::kernel::{
  dsl::RunnableGraph,
  error::StreamError,
  graph_ops::{zip_unzip::tuple_junction::UnzipWith, GraphDsl},
  shape::{Inlet, Outlet},
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  log_records::LogRecords,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser, Sight},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/unzip_with_contract.qnt";

/// What the sender adds to the number of an element for which the function fails.
const FAULT: u32 = 1000;

/// What the function adds to the part for the right output.
const RIGHT: u32 = 100;

const FUNCTION_FAILED: &str = "the function failed";
const LEFT_CAUSE: &str = "the left receiver left";
const RIGHT_CAUSE: &str = "the right receiver left";

const RUNS: &[(&str, usize)] = &[
  ("anEmptySenderCompletesTest", 4),
  ("aFailedSenderFailsBothTest", 4),
  ("happyCaseTest", 8),
  ("sadCaseTest", 7),
  ("theLastCauseGoesUpstreamTest", 3),
  ("theCauseOfTheLeftOutputCanBeTheLastTest", 4),
  ("anOutputThatLeftOwesNoPullTest", 3),
  ("leavingReleasesTheOtherOutputTest", 6),
  ("leavingAfterAPullAsksForNothingTest", 4),
  ("leavingAfterTheStagePulledAsksOnceTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugAsksAfterTheFirstPull",
    run: "happyCaseTest",
    edits: &[("(s.leftPulled or s.leftEnd != Receiving) and (", "(s.leftPulled or s.leftEnd != Receiving) or (")],
    violates: ("asksOnceEveryRunningOutputPulled", "leave"),
    diverges: "happyCaseTest step 1 Ask.asked: expected true, got false",
  },
  Mutant {
    name: "BugAnOutputThatLeftStillOwes",
    run: "anOutputThatLeftOwesNoPullTest",
    edits: &[("(s.leftPulled or s.leftEnd != Receiving)", "s.leftPulled")],
    violates: ("asksOnceEveryRunningOutputPulled", "ask"),
    diverges: "anOutputThatLeftOwesNoPullTest step 2 Leave.asked: expected false, got true",
  },
  Mutant {
    name: "BugTheFirstCauseGoesUpstream",
    run: "theLastCauseGoesUpstreamTest",
    edits: &[("| RightOut => CancelledByRight", "| RightOut => CancelledByLeft")],
    violates: ("theLastCauseGoesUpstream", "leave"),
    diverges: r#"theLastCauseGoesUpstreamTest step 2 Leave.sender: expected {"tag":"CancelledByLeft"}, got {"tag":"CancelledByRight"}"#,
  },
  Mutant {
    name: "BugAFailedFunctionIsSilent",
    run: "sadCaseTest",
    edits: &[("reports: s.reports + 1", "reports: s.reports")],
    violates: ("aFailedFunctionIsReportedOnce", "senderGivesAny"),
    diverges: "sadCaseTest step 6 SenderGives.reports: expected 0, got 1",
  },
  Mutant {
    name: "BugTheRightOutputMissesTheElement",
    run: "happyCaseTest",
    edits: &[("rightGot: s.rightGot + 1, rightLast: s.given, rightPulled: false", "rightPulled: false")],
    violates: ("everyRunningOutputGetsTheElement", "senderGivesAny"),
    diverges: "happyCaseTest step 3 SenderGives.rightGot: expected 0, got 1",
  },
  Mutant {
    name: "BugFailureCompletesTheStream",
    run: "aFailedSenderFailsBothTest",
    edits: &[("ended(s, SenderFailed)", "ended(s, Completed)")],
    violates: ("theEndOfTheSenderReachesTheOutputs", "senderFails"),
    diverges: r#"aFailedSenderFailsBothTest step 3 SenderFails.leftEnd: expected {"tag":"Completed"}, got {"tag":"SenderFailed"}"#,
  },
  Mutant {
    name: "BugTheFirstToLeaveCancels",
    run: "theLastCauseGoesUpstreamTest",
    edits: &[(
      "fewer.leftEnd != Receiving and fewer.rightEnd != Receiving",
      "fewer.leftEnd != Receiving or fewer.rightEnd != Receiving",
    )],
    violates: ("runsWhileAnOutputRuns", "leave"),
    diverges: r#"theLastCauseGoesUpstreamTest step 1 Leave.sender: expected {"tag":"CancelledByLeft"}, got {"tag":"Sending"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Port {
  LeftOut,
  RightOut,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  Completed,
  SenderFailed,
  FunctionFailed,
  Left,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Finished,
  Broke,
  CancelledByLeft,
  CancelledByRight,
  CancelledByFunction,
}

/// The part of the state of the spec that the sender, the receivers and the log show.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  left_got: usize,
  right_got: usize,
  left_last: u32,
  right_last: u32,
  left_end: Receiver,
  right_end: Receiver,
  sender: Sender,
  asked: bool,
  reports: usize,
}

/// How the function fails.
#[derive(Clone, Copy)]
enum Failure {
  Returned,
  Panicked,
}

/// Returns the number of the element for each output, or `None` for a faulty one.
fn parts(element: u32) -> Option<(u32, u32)> {
  (element < FAULT).then_some((element, RIGHT + element))
}

impl Failure {
  fn unzip(self) -> UnzipWith<u32, (u32, u32)> {
    match self {
      | Self::Returned => {
        UnzipWith::try_new(|element| parts(element).ok_or_else(|| StreamError::from_message(FUNCTION_FAILED)))
      },
      | Self::Panicked => UnzipWith::new(|element| parts(element).expect(FUNCTION_FAILED)),
    }
  }
}

fn end_of(receiver: &Sight) -> Receiver {
  match (receiver.input_end, &receiver.failure) {
    | (None, _) => Receiver::Receiving,
    | (Some("completed"), _) => Receiver::Completed,
    | (_, Some(error)) if error.to_string().contains(FUNCTION_FAILED) => Receiver::FunctionFailed,
    | (_, Some(_)) => Receiver::SenderFailed,
    | (Some(_), None) => Receiver::Left,
  }
}

struct Bench {
  system: RestingSystem,
  logs: LogRecords,
  failure: Failure,
  sender: PortUser,
  given: u32,
  /// How the sender has ended by itself.
  sender_end: Option<Sender>,
  left: PortUser,
  right: PortUser,
}

impl Bench {
  fn new(mut system: RestingSystem, failure: Failure) -> Self {
    let logs = system.log_records();
    Self {
      system,
      logs,
      failure,
      sender: PortUser::default(),
      given: 0,
      sender_end: None,
      left: PortUser::default(),
      right: PortUser::default(),
    }
  }

  fn graph(&self) -> Result<RunnableGraph<NotUsed>, GraphWiringError> {
    let mut builder = GraphDsl::new();
    let unzip = builder.add(self.failure.unzip());
    let sent = builder.add(self.sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
    builder.connect(sent, unzip.inlet())?;
    let (left, right) = unzip.outlets();
    for (receiver, outlet) in [(&self.left, left), (&self.right, right)] {
      let received = builder.add(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
      builder.connect(outlet, received)?;
    }
    let mat = builder.not_used();
    Ok(RunnableGraph::from_graph(builder.build(mat)?))
  }

  fn receiver(&self, step: &dyn StepView) -> (&PortUser, &'static str) {
    match pick(step, "port") {
      | Port::LeftOut => (&self.left, LEFT_CAUSE),
      | Port::RightOut => (&self.right, RIGHT_CAUSE),
    }
  }

  fn finish(&mut self, end: Sender, act: Act) {
    self.sender_end = Some(end);
    self.sender.act(act);
  }

  fn apply(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Begin" => {
        let graph = self.graph().expect("a closed graph");
        graph.run(&self.system.materializer).expect("a running graph");
      },
      | "Ask" => self.receiver(step).0.act(Act::Ask),
      | "Leave" => {
        let (receiver, cause) = self.receiver(step);
        receiver.act(Act::Cancel(StreamError::from_message(cause)));
      },
      | "SenderGives" => {
        self.given += 1;
        let element = if pick(step, "faulty") { FAULT + self.given } else { self.given };
        self.sender.act(Act::Give(element));
      },
      | "SenderCompletes" => self.finish(Sender::Finished, Act::Complete),
      | "SenderFails" => self.finish(Sender::Broke, Act::Fail(StreamError::from_message("the sender failed"))),
      // The stream is over: the graph only settles before the state is compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn sender_sees(&self) -> (Sender, bool) {
    let sight = self.sender.sight();
    let sender = match (self.sender_end, sight.output_end) {
      | (Some(end), _) => end,
      | (None, None) => Sender::Sending,
      | (None, Some(_)) => {
        let cause = sight.cancel_cause.as_ref().expect("a cause").to_string();
        let causes = [
          (LEFT_CAUSE, Sender::CancelledByLeft),
          (RIGHT_CAUSE, Sender::CancelledByRight),
          (FUNCTION_FAILED, Sender::CancelledByFunction),
        ];
        let known = causes.into_iter().find(|(text, _)| cause.contains(text));
        known.unwrap_or_else(|| panic!("nobody cancels with `{cause}`")).1
      },
    };
    (sender, sender == Sender::Sending && sight.asked)
  }

  /// The failures of the stage that the interpreter logged (`GraphInterpreter.scala:454-471`).
  fn reports(&self) -> usize {
    let logged = self.logs.all();
    let of_the_stage = |text: &str| text.starts_with("Error in stage [UnzipWith2") && text.contains(FUNCTION_FAILED);
    logged.iter().filter(|record| record.level == LogLevel::Error && of_the_stage(&record.message)).count()
  }

  fn seen(&self) -> Seen {
    let (sender, asked) = self.sender_sees();
    let (left, right) = (self.left.sight(), self.right.sight());
    Seen {
      left_got: left.got,
      right_got: right.got,
      left_last: left.last,
      right_last: right.last.saturating_sub(RIGHT),
      left_end: end_of(&left),
      right_end: end_of(&right),
      sender,
      asked,
      reports: self.reports(),
    }
  }
}

struct Unzipped {
  threads: bool,
  bench: Bench,
}

impl Unzipped {
  /// The function returns its failures.
  fn on_this_thread() -> Self {
    Self { threads: false, bench: Bench::new(RestingSystem::on_this_thread(), Failure::Returned) }
  }

  /// The function panics.
  fn on_threads() -> Self {
    Self { threads: true, bench: Bench::new(RestingSystem::on_threads(), Failure::Panicked) }
  }
}

impl ReplayDriver for Unzipped {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.bench.apply(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.seen())
  }
}

impl Driver for Unzipped {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Unzipped> for Seen {
  fn from_driver(driver: &Unzipped) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Unzipped {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unzip_with_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Unzipped::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unzip_with_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Unzipped::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unzip_with_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Unzipped::on_this_thread);
}

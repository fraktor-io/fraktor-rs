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

//! Replays `specs/interface/retry_flow_contract.qnt` on `RetryFlow` between users that do only what
//! the spec says.

use std::{sync::Arc, time::Duration};

use fraktor_stream_kernel::{
  async_time::{ManualClock, RetryFlow, SharedClock, StageTimerRegistry},
  kernel::{
    dsl::Flow,
    error::StreamError,
    graph_ops::{GraphDsl, GraphFragment},
    interpreter::GraphInterpreter,
    shape::{FlowShape, Inlet, InletId, Outlet},
    stage::MaterializationEnv,
    traversal::NotUsed,
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant},
  port_user::{Act, PortUser},
};

const SPEC: &str = "specs/interface/retry_flow_contract.qnt";

/// One unit of time of the spec.
const UNIT: Duration = Duration::from_millis(100);
/// No step makes the interpreter handle as many events.
const EVENTS: usize = 1_000;
const MAX_RETRIES: i32 = 2;
/// An answer for which the coordinator tries again, and one that it passes on.
const AGAIN: u32 = 1;
const FINE: u32 = 0;

// The stages in the order in which the graph gets them; the coordinator is stage 1.
const SENDER: usize = 0;
const INNER: usize = 2;
const RECEIVER: usize = 3;

const RUNS: &[(&str, usize)] = &[
  ("elementsGoThroughTest", 6),
  ("retriesEndAtTheLimitTest", 8),
  ("completionWaitsForTheRetryTest", 6),
  ("failuresGoThroughAtOnceTest", 3),
  ("unexpectedAnswerFailsTest", 4),
  ("answerDuringTheWaitFailsTheRetryTest", 5),
  ("innerFailureFailsTest", 3),
  ("innerCompletionCompletesTest", 3),
  ("leavingInnerFlowStillAnswersTest", 5),
  ("retryForAnInnerFlowThatLeftFailsTest", 5),
  ("idleInnerFlowLeavesTest", 2),
  ("receiverLeavesTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugRetriesOnceMore",
    run: "retriesEndAtTheLimitTest",
    edits: &[("x.retryNo != MAX_RETRIES", "x.retryNo != MAX_RETRIES + 1")],
    violates: ("retriesHold", "innerAnswersForRetry"),
    diverges: "retriesEndAtTheLimitTest step 7 InnerAnswersForRetry.asked: expected false, got true",
  },
  Mutant {
    name: "BugCompletesDuringARetry",
    run: "completionWaitsForTheRetryTest",
    edits: &[
      (
        "sender: \"completed\", asked: false } }\n    if (not(x.inProgress)) stopped(y, \"completed\") else y",
        "sender: \"completed\", asked: false } }\n    stopped(y, \"completed\")",
      ),
      // The stage has stopped then, and the run cannot go on.
      (".expect(w.seen.receiver == \"receiving\")\n      .then(timePasses).then(innerAnswers)\n", "\n"),
    ],
    violates: ("completionWaitsForTheResult", "senderCompletes"),
    diverges: "completionWaitsForTheRetryTest step 3 SenderCompletes.input: expected \"completed\", got \"open\"",
  },
  Mutant {
    name: "BugWaitDoesNotGrow",
    run: "retriesEndAtTheLimitTest",
    edits: &[
      ("else if (retryNo == 1) 2 else MAX_WAIT", "else 1"),
      // The retry is not planned any more then, and no time passes.
      (".then(timePasses).expect(w.seen.pushed == 3)\n      .then(innerAnswersForRetry)\n", "\n"),
    ],
    violates: ("retriesWait", "timePasses"),
    diverges: "retriesEndAtTheLimitTest step 5 TimePasses.pushed: expected 3, got 2",
  },
  Mutant {
    name: "BugAsksDuringTheCycle",
    run: "elementsGoThroughTest",
    edits: &[(
      "inProgress: true, retryNo: 0,\n    seen: { ...x.seen, asked: false,",
      "inProgress: true, retryNo: 0,\n    seen: { ...x.seen, asked: true,",
    )],
    violates: ("oneAtATime", "senderGives"),
    diverges: "elementsGoThroughTest step 1 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugLosesAResult",
    run: "elementsGoThroughTest",
    edits: &[("results: x.seen.results + 1", "results: x.seen.results")],
    violates: ("oneResultForEachElement", "innerAnswers"),
    diverges: "elementsGoThroughTest step 2 InnerAnswers.results: expected 0, got 1",
  },
];

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  asked: bool,
  sender: String,
  pushed: usize,
  input: String,
  output: String,
  results: usize,
  receiver: String,
}

struct Bench {
  interpreter: GraphInterpreter,
  timers: StageTimerRegistry,
  clock: Arc<ManualClock>,
  sender: PortUser,
  inner: PortUser,
  receiver: PortUser,
  /// How the outputs of the sender and of the inner flow have ended by themselves.
  sender_end: Option<&'static str>,
  output_end: Option<&'static str>,
}

impl Bench {
  fn start() -> Self {
    let clock = Arc::new(ManualClock::new(Duration::from_secs(1)));
    let timers = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let [sender, inner, receiver] = [(); 3].map(|()| PortUser::default());
    let wrapped = inner.clone().stage((1, 1), |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)));
    let retry: Flow<u32, u32, NotUsed> = RetryFlow::with_backoff(
      UNIT,
      UNIT * 4,
      0.0,
      MAX_RETRIES,
      Flow::from_graph(GraphFragment::from_stage(wrapped)),
      |element, answer| (*answer == AGAIN).then_some(*element),
    );
    let mut builder = GraphDsl::new();
    let source = builder.add(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
    let (shape, _) = retry.graph().add_to(&mut builder).expect("the flow is composed correctly");
    let sink = builder.add(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
    builder.connect(source, shape.inlet()).expect("the input of the flow is open");
    builder.connect(shape.outlet(), sink).expect("the output of the flow is open");
    let env = MaterializationEnv::empty().with_timers(timers.clone());
    let (mut interpreter, _) = builder.build_closed().expect("a closed graph").materialize(&env).expect("one island");
    interpreter.init();
    let mut bench = Self { interpreter, timers, clock, sender, inner, receiver, sender_end: None, output_end: None };
    bench.settle();
    bench
  }

  fn act(&mut self, stage: usize, act: Act) {
    let user = match stage {
      | SENDER => &self.sender,
      | INNER => &self.inner,
      | _ => &self.receiver,
    }
    .clone();
    let done = self.interpreter.with_stage_context(stage, |cx| user.perform(cx, act));
    done.expect("the stage is there").expect("the port allows it");
  }

  /// Runs the graph until it rests. The receiver and the inner flow always ask for more.
  fn settle(&mut self) {
    self.interpreter.execute(EVENTS);
    for stage in [INNER, RECEIVER] {
      let input = InletId::new(0);
      let may_ask =
        self.interpreter.with_stage_context(stage, |cx| !cx.is_closed_in(input) && !cx.has_been_pulled(input));
      if may_ask == Some(true) {
        self.act(stage, Act::Ask);
        self.interpreter.execute(EVENTS);
      }
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "SenderGives" => self.act(SENDER, Act::Give(FINE)),
      | "SenderCompletes" => {
        self.sender_end = Some("completed");
        self.act(SENDER, Act::Complete);
      },
      | "SenderFails" => {
        self.sender_end = Some("failed");
        self.act(SENDER, Act::Fail(StreamError::from_message("the sender failed")));
      },
      | "InnerAnswers" => self.act(INNER, Act::Give(FINE)),
      | "InnerAnswersForRetry" => self.act(INNER, Act::Give(AGAIN)),
      | "InnerCompletes" => {
        self.output_end = Some("completed");
        self.act(INNER, Act::Complete);
      },
      | "InnerFails" => {
        self.output_end = Some("failed");
        self.act(INNER, Act::Fail(StreamError::from_message("the inner flow failed")));
      },
      | "InnerLeaves" => self.act(INNER, Act::CancelWithoutCause),
      | "ReceiverLeaves" => self.act(RECEIVER, Act::CancelWithoutCause),
      | "TimePasses" => {
        self.clock.advance(UNIT);
        self.timers.fire_due(&mut self.interpreter, EVENTS);
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.settle();
  }

  fn seen(&self) -> Seen {
    let (sender, inner, receiver) = (self.sender.sight(), self.inner.sight(), self.receiver.sight());
    Seen {
      asked: sender.asked && sender.output_end.is_none(),
      sender: self.sender_end.or(sender.output_end).unwrap_or("sending").into(),
      pushed: inner.got,
      input: inner.input_end.unwrap_or("open").into(),
      output: self.output_end.or(inner.output_end).unwrap_or("open").into(),
      results: receiver.got,
      receiver: receiver.input_end.unwrap_or("receiving").into(),
    }
  }
}

struct Retries(Bench);

impl Retries {
  fn new() -> Self {
    Self(Bench::start())
  }
}

impl ReplayDriver for Retries {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["w", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    // The bench is new for each run, so the first step finds it as `Begin` leaves it.
    if step.action_taken() != "Begin" {
      self.0.apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.seen())
  }
}

impl Driver for Retries {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Retries> for Seen {
  fn from_driver(driver: &Retries) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retry_flow_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Retries::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retry_flow_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Retries::new);
}

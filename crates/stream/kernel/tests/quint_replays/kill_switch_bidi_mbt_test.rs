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

//! Replays `specs/interface/kill_switch_bidi_contract.qnt` on `KillSwitches::single_bidi` and on
//! `SharedKillSwitch::flow_bidi` between users that do only what the spec says.

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches},
  graph_ops::GraphStage,
  interpreter::{Connection, GraphInterpreter},
  shape::InletId,
  stage::{CreateContext, MaterializationEnv},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
};

const SPEC: &str = "specs/interface/kill_switch_bidi_contract.qnt";

/// No step makes the interpreter handle as many events.
const EVENTS: usize = 1_000;

/// The stages of a way: its index is the one of its ports at the switch.
const DOWN: usize = 0;
const UP: usize = 1;
const SWITCH: usize = 2;
const SENDERS: [usize; 2] = [0, 1];
const RECEIVERS: [usize; 2] = [3, 4];

const RUNS: &[(&str, usize)] = &[
  ("bothWaysPassElementsTest", 4),
  ("shutdownEndsBothWaysTest", 5),
  ("abortFailsBothWaysTest", 4),
  ("completionLeavesTheOtherWayTest", 5),
  ("failureLeavesTheOtherWayTest", 5),
  ("cancellationLeavesTheOtherWayTest", 4),
  ("signalAfterBothWaysEndedTest", 4),
  ("waysEndBeforeTheSignalIsHeardTest", 4),
  ("restsAfterTheSignalIsHeardTest", 5),
  ("restsAfterALateSignalTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugCompletionEndsBothWays",
    run: "completionLeavesTheOtherWayTest",
    edits: &[
      (
        "withDown(state, completed(state.seen.down))",
        "{ ...state, seen: { down: completed(state.seen.down), up: cut(state.seen.up, ShutDown) } }",
      ),
      // The other way has ended too then, and the run cannot go on.
      (
        ".then(upGives)\n    .expect(state.seen.down.receiver == Completed and state.seen.up.got == 1 and invariant)\n    .then(switchAborts).then(stageHears)\n    .expect(state.seen.down.receiver == Completed and state.seen.up.receiver == Failed and invariant)",
        "",
      ),
    ],
    violates: ("aWayEndsForItself", "downCompletes"),
    diverges: r#"completionLeavesTheOtherWayTest step 1 DownCompletes.up: expected {"asked":false,"got":0,"receiver":{"tag":"Completed"},"sender":{"tag":"Cancelled"}}, got {"asked":true,"got":0,"receiver":{"tag":"Receiving"},"sender":{"tag":"Sending"}}"#,
  },
  Mutant {
    name: "BugFailureEndsBothWays",
    run: "failureLeavesTheOtherWayTest",
    edits: &[
      (
        "withUp(state, failed(state.seen.up))",
        "{ ...state, seen: { up: failed(state.seen.up), down: cut(state.seen.down, Aborted) } }",
      ),
      // The other way has ended too then, and the run cannot go on.
      (
        ".then(downGives)\n    .expect(state.seen.up.receiver == Failed and state.seen.down.got == 1 and invariant)\n    .then(switchShutsDown).then(stageHears)\n    .expect(state.seen.up.receiver == Failed and state.seen.down.receiver == Completed and invariant)",
        "",
      ),
    ],
    violates: ("aWayEndsForItself", "upFails"),
    diverges: r#"failureLeavesTheOtherWayTest step 1 UpFails.down: expected {"asked":false,"got":0,"receiver":{"tag":"Failed"},"sender":{"tag":"Cancelled"}}, got {"asked":true,"got":0,"receiver":{"tag":"Receiving"},"sender":{"tag":"Sending"}}"#,
  },
  Mutant {
    name: "BugCancellationEndsBothWays",
    run: "cancellationLeavesTheOtherWayTest",
    edits: &[
      (
        "withDown(state, left(state.seen.down))",
        "{ ...state, seen: { down: left(state.seen.down), up: cut(state.seen.up, ShutDown) } }",
      ),
      // The other way has ended too then, and the run cannot go on.
      (
        ".then(upGives)\n    .expect(state.seen.down.sender == Cancelled and state.seen.up.got == 1 and invariant)\n    .then(upLeaves).expect(state.seen.up.sender == Cancelled and invariant)",
        "",
      ),
    ],
    violates: ("aWayEndsForItself", "downLeaves"),
    diverges: r#"cancellationLeavesTheOtherWayTest step 1 DownLeaves.up: expected {"asked":false,"got":0,"receiver":{"tag":"Completed"},"sender":{"tag":"Cancelled"}}, got {"asked":true,"got":0,"receiver":{"tag":"Receiving"},"sender":{"tag":"Sending"}}"#,
  },
  Mutant {
    name: "BugSwitchEndsOneWay",
    run: "shutdownEndsBothWaysTest",
    edits: &[("up: cut(s.seen.up, s.signal)", "up: s.seen.up")],
    violates: ("theSwitchEndsBothWays", "stageHears"),
    diverges: r#"shutdownEndsBothWaysTest step 4 StageHears.up: expected {"asked":true,"got":1,"receiver":{"tag":"Receiving"},"sender":{"tag":"Sending"}}, got {"asked":false,"got":1,"receiver":{"tag":"Completed"},"sender":{"tag":"Cancelled"}}"#,
  },
  Mutant {
    name: "BugAbortCompletes",
    run: "abortFailsBothWaysTest",
    edits: &[("if (signal == Aborted) Failed else Completed", "Completed")],
    violates: ("theSignalNamesTheEnd", "stageHears"),
    diverges: r#"abortFailsBothWaysTest step 3 StageHears.down: expected {"asked":false,"got":0,"receiver":{"tag":"Completed"},"sender":{"tag":"Cancelled"}}, got {"asked":false,"got":0,"receiver":{"tag":"Failed"},"sender":{"tag":"Cancelled"}}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Ended,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  Left,
  Completed,
  Failed,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Way {
  asked: bool,
  sender: Sender,
  got: usize,
  receiver: Receiver,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  down: Way,
  up: Way,
}

struct Switched {
  interpreter: GraphInterpreter,
  switch: Box<dyn KillSwitch>,
  senders: [PortUser; 2],
  receivers: [PortUser; 2],
}

impl Switched {
  fn single() -> Self {
    Self::start(&KillSwitches::single_bidi::<u32, u32>())
  }

  fn shared() -> Self {
    Self::start(&KillSwitches::shared("switch").flow_bidi::<u32, u32>())
  }

  fn start<S>(stage: &S) -> Self
  where
    S: GraphStage,
    S::Mat: KillSwitch + 'static,
  {
    let env = MaterializationEnv::empty();
    let attributes = Attributes::none();
    let (logic, switch) = stage
      .create_logic_and_materialized_value(vec![0, 1], vec![2, 3], &CreateContext::new(&attributes, &env))
      .expect("the kill switch");
    let senders = [(); 2].map(|()| PortUser::default());
    let receivers = [(); 2].map(|()| PortUser::default());
    let stages = vec![
      senders[DOWN].logic(vec![], vec![0]),
      senders[UP].logic(vec![], vec![1]),
      logic,
      receivers[DOWN].logic(vec![2], vec![]),
      receivers[UP].logic(vec![3], vec![]),
    ];
    let connections = vec![
      Connection::new(Some((SENDERS[DOWN], 0)), Some((SWITCH, 0))),
      Connection::new(Some((SENDERS[UP], 0)), Some((SWITCH, 1))),
      Connection::new(Some((SWITCH, 0)), Some((RECEIVERS[DOWN], 0))),
      Connection::new(Some((SWITCH, 1)), Some((RECEIVERS[UP], 0))),
    ];
    let mut interpreter = GraphInterpreter::new(stages, connections);
    interpreter.init();
    let mut switched = Self { interpreter, switch: Box::new(switch), senders, receivers };
    switched.settle();
    switched
  }

  fn act(&mut self, user: &PortUser, stage: usize, act: Act) {
    let done = self.interpreter.with_stage_context(stage, |cx| user.perform(cx, act));
    done.expect("the stage is there").expect("the port allows it");
  }

  /// Runs the graph until it rests. The receivers always ask for more.
  fn settle(&mut self) {
    self.interpreter.execute(EVENTS);
    for way in [DOWN, UP] {
      let input = InletId::new(0);
      let may_ask =
        self.interpreter.with_stage_context(RECEIVERS[way], |cx| !cx.is_closed_in(input) && !cx.has_been_pulled(input));
      if may_ask == Some(true) {
        self.act(&self.receivers[way].clone(), RECEIVERS[way], Act::Ask);
        self.interpreter.execute(EVENTS);
      }
    }
  }

  fn send(&mut self, way: usize, act: Act) {
    self.act(&self.senders[way].clone(), SENDERS[way], act);
  }

  fn leave(&mut self, way: usize) {
    self.act(&self.receivers[way].clone(), RECEIVERS[way], Act::CancelWithoutCause);
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "DownGives" => self.send(DOWN, Act::Give(1)),
      | "DownCompletes" => self.send(DOWN, Act::Complete),
      | "DownFails" => self.send(DOWN, Act::Fail(StreamError::from_message("the sender failed"))),
      | "DownLeaves" => self.leave(DOWN),
      | "UpGives" => self.send(UP, Act::Give(1)),
      | "UpCompletes" => self.send(UP, Act::Complete),
      | "UpFails" => self.send(UP, Act::Fail(StreamError::from_message("the sender failed"))),
      | "UpLeaves" => self.leave(UP),
      | "SwitchShutsDown" => self.switch.shutdown(),
      | "SwitchAborts" => self.switch.abort(StreamError::from_message("the switch aborted")),
      | "StageHears" => assert_eq!(self.interpreter.run_async_inputs(1, EVENTS), 1, "the signal is on its way"),
      // Both ways have ended: nobody acts, and the graph only settles before the state is compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.settle();
  }

  fn way(&self, way: usize) -> Way {
    let (sender, receiver) = (self.senders[way].sight(), self.receivers[way].sight());
    Way {
      asked: sender.asked && sender.output_end.is_none(),
      sender: match sender.output_end {
        | None => Sender::Sending,
        | Some("ended") => Sender::Ended,
        | Some(_) => Sender::Cancelled,
      },
      got: receiver.got,
      receiver: match receiver.input_end {
        | None => Receiver::Receiving,
        | Some("completed") => Receiver::Completed,
        | Some("failed") => Receiver::Failed,
        | Some(_) => Receiver::Left,
      },
    }
  }
}

impl ReplayDriver for Switched {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    // The graph is new for each run, so the first step finds it as `Begin` leaves it.
    if step.action_taken() != "Begin" {
      self.apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(Seen { down: self.way(DOWN), up: self.way(UP) })
  }
}

impl Driver for Switched {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Switched> for Seen {
  fn from_driver(driver: &Switched) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn kill_switch_bidi_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Switched::single);
  replay_mbt(SPEC, RUNS, Switched::shared);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn kill_switch_bidi_follows_the_cached_runs() {
  replay_cached_runs("kill_switch_bidi_contract", RUNS, Switched::single);
  replay_cached_runs("kill_switch_bidi_contract", RUNS, Switched::shared);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn kill_switch_bidi_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Switched::single);
  assert_rejects_mutants(SPEC, MUTANTS, Switched::shared);
}

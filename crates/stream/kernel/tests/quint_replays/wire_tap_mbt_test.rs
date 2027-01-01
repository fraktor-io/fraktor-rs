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

//! Replays `specs/interface/wire_tap_contract.qnt` on `wire_tap`, `wire_tap_foreach` and
//! `try_wire_tap_foreach` in a running stream, whose sender, main receiver and side sink do only what the spec
//! says. On one thread the operators are those of `Flow`, and on threads those of `Source`.

use std::{
  error::Error,
  fmt,
  future::Future,
  pin::pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{GraphFlow, GraphFragment},
  materializer::{InterpreterSnapshot, LogicSnapshot, MaterializerState},
  shape::{Inlet, Outlet},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/wire_tap_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("procedureIsCalledAfterTheMainTest", 6),
  ("emptyStreamCompletesTest", 3),
  ("firstErrorReachesTheMainTest", 3),
  ("throwingProcedureIsDetachedTest", 6),
  ("throwingProcedureLeavesTheMainAloneTest", 3),
  ("failingProcedureIsDetachedTest", 7),
  ("resumedProcedureIsCalledAgainTest", 5),
  ("restartedProcedureIsCalledAgainTest", 5),
  ("sideSinkGetsEveryElementItAsksForTest", 8),
  ("slowSideSinkGetsTheLastElementTest", 9),
  ("mainAsksWithoutTheSideSinkTest", 2),
  ("mainEndsTheSideSinkTest", 3),
  ("mainGoesOnWithoutTheSideSinkTest", 7),
  ("failedSideSinkLeavesTheMainAloneTest", 2),
  ("mainGoesOnAfterAFailedSideSinkTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  // The procedure runs in the stage that passes the elements on.
  Mutant {
    name: "BugOneStageCallsTheProcedure",
    run: "emptyStreamCompletesTest",
    edits: &[("JunctionAndSideSink else JunctionMapAndIgnore,\n    given", "JunctionAndSideSink else OtherStages,\n    given")],
    violates: ("procedureRunsBehindTheJunction", "init"),
    diverges: "emptyStreamCompletesTest step 0 Start.stages: expected {\"tag\":\"OtherStages\"}, got {\"tag\":\"JunctionMapAndIgnore\"}",
  },
  Mutant {
    name: "BugTheTapComesFirst",
    run: "procedureIsCalledAfterTheMainTest",
    edits: &[(
      "s.arrivals.append({ who: Beside, element: element }) }",
      "s.arrivals.slice(0, s.arrivals.length() - 1)\n      \
       .concat([{ who: Beside, element: element }, s.arrivals[s.arrivals.length() - 1]]) }",
    )],
    violates: ("tapComesAfterTheMain", "senderGives"),
    diverges: "procedureIsCalledAfterTheMainTest step 2 SenderGives.arrivals: \
               expected [{\"element\":1,\"who\":{\"tag\":\"Beside\"}},{\"element\":1,\"who\":{\"tag\":\"Main\"}}], \
               got [{\"element\":1,\"who\":{\"tag\":\"Main\"}},{\"element\":1,\"who\":{\"tag\":\"Beside\"}}]",
  },
  Mutant {
    name: "BugASlowTapHoldsBack",
    run: "mainAsksWithoutTheSideSinkTest",
    edits: &[("mainWants: true, asked: true }", "mainWants: true, asked: state.tapWants }")],
    violates: ("tapNeverHoldsBack", "mainAsks"),
    diverges: "mainAsksWithoutTheSideSinkTest step 1 MainAsks.asked: expected false, got true",
  },
  Mutant {
    name: "BugTheOldestElementWaits",
    run: "slowSideSinkGetsTheLastElementTest",
    edits: &[("else { ...s, pending: Element(element) }", "else if (s.pending != Nothing) s else { ...s, pending: Element(element) }")],
    violates: ("onlyTheLastElementWaits", "senderGives"),
    diverges: "slowSideSinkGetsTheLastElementTest step 5 SideAsks.arrivals: \
               expected [{\"element\":1,\"who\":{\"tag\":\"Main\"}},{\"element\":2,\"who\":{\"tag\":\"Main\"}},{\"element\":1,\"who\":{\"tag\":\"Beside\"}}], \
               got [{\"element\":1,\"who\":{\"tag\":\"Main\"}},{\"element\":2,\"who\":{\"tag\":\"Main\"}},{\"element\":2,\"who\":{\"tag\":\"Beside\"}}]",
  },
  Mutant {
    name: "BugAThrowingProcedureFailsTheStream",
    run: "throwingProcedureLeavesTheMainAloneTest",
    edits: &[("withoutTap(got, Stopped) else got", "ended(got, GotFailure) else got")],
    violates: ("onlyTheSenderEndsTheMain", "senderGives"),
    diverges: "throwingProcedureLeavesTheMainAloneTest step 2 SenderGives.main: expected {\"tag\":\"GotFailure\"}, got {\"tag\":\"Receiving\"}",
  },
  Mutant {
    name: "BugAFailedSideSinkFailsTheStream",
    run: "failedSideSinkLeavesTheMainAloneTest",
    edits: &[(
      "state' = withoutTap(state, Left),\n    lastAction' = SideFails",
      "state' = ended(withoutTap(state, Left), GotFailure),\n    lastAction' = SideFails",
    )],
    violates: ("onlyTheSenderEndsTheMain", "sideFails"),
    diverges: "failedSideSinkLeavesTheMainAloneTest step 1 SideFails.main: expected {\"tag\":\"GotFailure\"}, got {\"tag\":\"Receiving\"}",
  },
  Mutant {
    name: "BugResumeDetachesTheProcedure",
    run: "resumedProcedureIsCalledAgainTest",
    edits: &[("if (element == s.throwsAt and s.strategy == Stop)", "if (element == s.throwsAt)")],
    violates: ("onlyStopDetachesTheProcedure", "senderGives"),
    diverges: "resumedProcedureIsCalledAgainTest step 2 SenderGives.beside: expected {\"tag\":\"Stopped\"}, got {\"tag\":\"Receiving\"}",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Tap {
  SideSink,
  Procedure,
  FallibleProcedure,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
  Restart,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum StagesBuilt {
  JunctionAndSideSink,
  JunctionMapAndIgnore,
  OtherStages,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Who {
  Main,
  Beside,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Arrival {
  who: Who,
  element: u32,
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
  GotFailure,
  Left,
  Stopped,
}

/// The stages of the stream, what its ends see, and in which order the elements arrive.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  stages: StagesBuilt,
  asked: bool,
  arrivals: Vec<Arrival>,
  sender: Sender,
  main: Receiver,
  beside: Receiver,
}

#[derive(Debug)]
struct Thrown(&'static str);

impl fmt::Display for Thrown {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Thrown {}

/// The elements in the order in which the main receiver and the tap get them.
#[derive(Clone, Default)]
struct Arrivals(Arc<Mutex<Vec<Arrival>>>);

impl Arrivals {
  fn add(&self, who: Who, element: u32) {
    self.0.lock().expect("arrivals").push(Arrival { who, element });
  }

  /// The sink that `user` moves. An element arrives in the handler that takes it.
  fn sink_of(&self, user: &PortUser, who: Who) -> Sink<u32, NotUsed> {
    let (arrivals, got) = (self.clone(), Mutex::new(0));
    user.watch(move |sight| {
      let mut got = got.lock().expect("got");
      if sight.got > *got {
        *got = sight.got;
        arrivals.add(who, sight.last);
      }
    });
    Sink::from_graph(GraphFragment::from_stage(user.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))))
  }
}

/// The tap that a run starts.
struct Plan {
  tap: Tap,
  strategy: Strategy,
  throws_at: u32,
}

impl Plan {
  fn attributes(&self) -> Attributes {
    Attributes::supervision_strategy(match self.strategy {
      | Strategy::Stop => SupervisionDecider::stopping(),
      | Strategy::Resume => SupervisionDecider::resuming(),
      | Strategy::Restart => SupervisionDecider::restarting(),
    })
  }

  fn procedure(&self, arrivals: &Arrivals) -> impl Fn(u32) + Send + Sync + 'static {
    let (arrivals, throws_at) = (arrivals.clone(), self.throws_at);
    move |element| {
      arrivals.add(Who::Beside, element);
      assert_ne!(element, throws_at, "the procedure panics");
    }
  }

  fn fallible(&self, arrivals: &Arrivals) -> impl Fn(u32) -> Result<(), Thrown> + Send + Sync + 'static {
    let (arrivals, throws_at) = (arrivals.clone(), self.throws_at);
    move |element| {
      arrivals.add(Who::Beside, element);
      if element == throws_at {
        return Err(Thrown("the procedure returns an error"));
      }
      Ok(())
    }
  }

  /// Taps `numbers` with the operators of `Flow`.
  fn on_flow(&self, numbers: Source<u32>, side: &PortUser, arrivals: &Arrivals) -> Source<u32> {
    let flow = Flow::from_graph(GraphFlow::identity());
    let tapped = match self.tap {
      | Tap::SideSink => flow.wire_tap(arrivals.sink_of(side, Who::Beside)),
      | Tap::Procedure => flow.wire_tap_foreach(self.procedure(arrivals)),
      | Tap::FallibleProcedure => flow.try_wire_tap_foreach(self.fallible(arrivals)),
    };
    numbers.via(tapped.add_attributes(self.attributes()))
  }

  /// Taps `numbers` with the operators of `Source`.
  fn on_source(&self, numbers: Source<u32>, side: &PortUser, arrivals: &Arrivals) -> Source<u32> {
    let tapped = match self.tap {
      | Tap::SideSink => numbers.wire_tap(arrivals.sink_of(side, Who::Beside)),
      | Tap::Procedure => numbers.wire_tap_foreach(self.procedure(arrivals)),
      | Tap::FallibleProcedure => numbers.try_wire_tap_foreach(self.fallible(arrivals)),
    };
    tapped.add_attributes(self.attributes())
  }
}

struct Bench {
  system: RestingSystem,
  tap: Tap,
  cause: StreamError,
  stages: StagesBuilt,
  arrivals: Arrivals,
  sender: PortUser,
  main: PortUser,
  side: PortUser,
  given: u32,
  ended: Option<Sender>,
}

impl Bench {
  fn start(system: RestingSystem, plan: &Plan, on_source: bool) -> Self {
    let (sender, main, side) = (PortUser::default(), PortUser::default(), PortUser::default());
    let arrivals = Arrivals::default();
    let numbers =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let tapped =
      if on_source { plan.on_source(numbers, &side, &arrivals) } else { plan.on_flow(numbers, &side, &arrivals) };
    tapped.to(arrivals.sink_of(&main, Who::Main)).run(&system.materializer).expect("a running stream");
    let mut bench = Self {
      system,
      tap: plan.tap,
      cause: StreamError::from_error(Thrown("ex")),
      stages: StagesBuilt::OtherStages,
      arrivals,
      sender,
      main,
      side,
      given: 0,
      ended: None,
    };
    bench.system.rest();
    let logics = bench.logics();
    let labels: Vec<_> = logics.iter().map(LogicSnapshot::label).collect();
    bench.stages = match labels.as_slice() {
      | [.., "map", "ignoreSink", "WireTap", _] => StagesBuilt::JunctionMapAndIgnore,
      | [.., "WireTap", _] => StagesBuilt::JunctionAndSideSink,
      | _ => StagesBuilt::OtherStages,
    };
    bench
  }

  /// The stages of the stream from the sender to the main receiver, or none when it is over.
  fn logics(&mut self) -> Vec<LogicSnapshot> {
    let mut answer = pin!(MaterializerState::stream_snapshots(&self.system.materializer).expect("a supervisor"));
    self.system.rest();
    let Poll::Ready(snapshots) = answer.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
      panic!("the resting system has not answered");
    };
    let snapshots = snapshots.expect("the snapshots of the streams");
    let interpreters = snapshots.iter().flat_map(|stream| stream.active_interpreters());
    let logics = interpreters.flat_map(|interpreter| match interpreter {
      | InterpreterSnapshot::Running { logics, .. } => logics.as_slice(),
      | InterpreterSnapshot::Uninitialized { .. } => &[],
    });
    logics.cloned().collect()
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "MainAsks" => self.main.act(Act::Ask),
      | "SideAsks" => self.side.act(Act::Ask),
      | "MainLeaves" => self.main.act(Act::CancelWithoutCause),
      | "SideLeaves" => self.side.act(Act::CancelWithoutCause),
      | "SideFails" => self.side.act(Act::Cancel(self.cause.clone())),
      | "SenderGives" => {
        self.given += 1;
        self.sender.act(Act::Give(self.given));
      },
      | "SenderCompletes" => {
        self.ended = Some(Sender::Completed);
        self.sender.act(Act::Complete);
      },
      | "SenderFails" => {
        self.ended = Some(Sender::Failed);
        self.sender.act(Act::Fail(self.cause.clone()));
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn end_of(&self, user: &PortUser) -> Receiver {
    let sight = user.sight();
    match sight.input_end {
      | None => Receiver::Receiving,
      | Some("completed") => Receiver::GotCompletion,
      | Some("failed") => {
        let failure = sight.failure.as_ref().expect("a failure");
        assert!(failure.same_instance(&self.cause), "the receiver got another error: {failure:?}");
        Receiver::GotFailure
      },
      | Some("left") => Receiver::Left,
      | end => panic!("the spec has no such end: {end:?}"),
    }
  }

  /// The two stages of a procedure run or stop together. A stream without them has nothing to look at, and
  /// differs from the spec in its stages.
  fn end_of_procedure(&mut self) -> Receiver {
    if self.stages != StagesBuilt::JunctionMapAndIgnore {
      return Receiver::Receiving;
    }
    let logics = self.logics();
    let running: Vec<_> = logics.iter().rev().skip(2).take(2).map(|logic| !logic.is_stopped()).collect();
    match running.as_slice() {
      | [true, true] => Receiver::Receiving,
      | [false, false] | [] => Receiver::Stopped,
      | _ => panic!("only one stage of the procedure has stopped: {logics:?}"),
    }
  }

  fn seen(&mut self) -> Seen {
    let beside = if self.tap == Tap::SideSink { self.end_of(&self.side) } else { self.end_of_procedure() };
    let sender = self.sender.sight();
    Seen {
      stages: self.stages,
      asked: sender.asked && sender.output_end.is_none(),
      arrivals: self.arrivals.0.lock().expect("arrivals").clone(),
      sender: match (self.ended, sender.output_end) {
        | (Some(end), _) => end,
        | (None, None) => Sender::Sending,
        | (None, Some(_)) => Sender::Cancelled,
      },
      main: self.end_of(&self.main),
      beside,
    }
  }
}

struct Tapped {
  threads: bool,
  bench: Option<Bench>,
  seen: Option<Seen>,
}

impl Tapped {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None, seen: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None, seen: None }
  }
}

impl ReplayDriver for Tapped {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      let plan = Plan { tap: pick(step, "tap"), strategy: pick(step, "strategy"), throws_at: pick(step, "throwsAt") };
      self.bench = Some(Bench::start(system, &plan, self.threads));
    } else {
      self.bench.as_mut().expect("Start comes first").play(step);
    }
    self.seen = self.bench.as_mut().map(Bench::seen);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen.clone().expect("Start comes first"))
  }
}

impl Driver for Tapped {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Tapped> for Seen {
  fn from_driver(driver: &Tapped) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Tapped {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn wire_tap_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Tapped::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn wire_tap_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Tapped::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn wire_tap_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Tapped::on_this_thread);
}

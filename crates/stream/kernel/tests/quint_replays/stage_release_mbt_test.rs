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

//! Replays `specs/interface/stage_release_contract.qnt`: stops the stages of a real `GraphInterpreter` in the ways
//! of the spec, and reads which handlers and connections are left.

use std::{
  collections::BTreeSet,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  thread,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, InOutHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/stage_release_contract.qnt";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 100;

const RUNS: &[(&str, usize)] = &[
  ("aStageBetweenClosedPortsIsReleasedTest", 3),
  ("aStageThatCompletesIsReleasedTest", 4),
  ("aStageThatFailsIsReleasedTest", 3),
  ("aStageThatThrowsIsReleasedTest", 3),
  ("finishReleasesEveryStageTest", 3),
  ("abortReleasesEveryStageTest", 2),
  ("panickingDestructorsKeepNothingTest", 4),
  ("aPanickingDestructorBehindAnExceptionKeepsNothingTest", 3),
  ("finishGoesOnBehindAPanickingDestructorTest", 2),
  ("abortGoesOnBehindAPanickingDestructorTest", 3),
];

const KEPT_HANDLERS: &str = "    handlers: kept(s.seen.handlers, stopped),\n";
const KEPT_OWNERS: &str = "    owners: kept(s.seen.owners, stopped),\n";

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugAStoppedStageKeepsItsHandlers",
    run: "aStageThatFailsIsReleasedTest",
    edits: &[(KEPT_HANDLERS, "    handlers: s.seen.handlers,\n")],
    violates: ("aStoppedStageHasNoHandler", "shutDown"),
    diverges: r#"aStageThatFailsIsReleasedTest step 1 EndStage.handlers: expected [{"tag":"UpstreamOut"},{"tag":"GIn"},{"tag":"GOut"},{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}], got [{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}]"#,
  },
  Mutant {
    name: "BugASurvivorLosesItsHandler",
    run: "aStageThatFailsIsReleasedTest",
    edits: &[(
      KEPT_HANDLERS,
      "    handlers: kept(s.seen.handlers, stopped).filter(p => not(stopped.contains(stageOf(peerOf(p))))),\n",
    )],
    violates: ("aSurvivorKeepsItsHandlers", "closePort"),
    diverges: r#"aStageThatFailsIsReleasedTest step 1 EndStage.handlers: expected [{"tag":"PassOut"},{"tag":"DownstreamIn"}], got [{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}]"#,
  },
  Mutant {
    name: "BugASurvivorLosesItsConnection",
    run: "aStageThatFailsIsReleasedTest",
    edits: &[(
      KEPT_OWNERS,
      "    owners: kept(s.seen.owners, stopped).filter(p => not(stopped.contains(stageOf(peerOf(p))))),\n",
    )],
    violates: ("aSurvivorKeepsItsConnections", "closePort"),
    diverges: r#"aStageThatFailsIsReleasedTest step 1 EndStage.owners: expected [{"tag":"PassOut"},{"tag":"DownstreamIn"}], got [{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}]"#,
  },
  // What the interpreter did before #3885.
  Mutant {
    name: "BugAPanickingDestructorStopsTheRelease",
    run: "panickingDestructorsKeepNothingTest",
    edits: &[
      (
        KEPT_HANDLERS,
        "    handlers: s.seen.handlers.filter(p =>\n      \
         not(stopped.contains(stageOf(p))) or (p == GOut and s.brittle.contains(GIn))),\n",
      ),
      (KEPT_OWNERS, "    owners: kept(s.seen.owners, stopped.exclude(failing(s.brittle, stopped))),\n"),
      ("    failedStops: failing(s.brittle, stopped),\n", "    failedStops: Set(),\n"),
      ("    completed: completed,\n", "    completed: completed and failing(s.brittle, stopped) == Set(),\n"),
      ("    escaped: 0,\n", "    escaped: failing(s.brittle, stopped).size(),\n"),
    ],
    violates: ("noFailureOfAnEndEscapes", "shutDown"),
    diverges: r#"panickingDestructorsKeepNothingTest step 2 ClosePort.escaped: expected 1, got 0"#,
  },
  Mutant {
    name: "BugFinishStopsBehindAPanickingDestructor",
    run: "finishGoesOnBehindAPanickingDestructorTest",
    edits: &[(
      "released(s, STAGES, s.seen.completed)",
      "released(s, if (failing(s.brittle, STAGES) == Set()) STAGES else s.stopped, s.seen.completed)",
    )],
    violates: ("everyStoppedStageRanItsPostStop", "shutDown"),
    diverges: r#"finishGoesOnBehindAPanickingDestructorTest step 1 ShutDown.failedStops: expected [], got [{"tag":"Upstream"},{"tag":"G"}]"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Port {
  UpstreamOut,
  GIn,
  GOut,
  PassIn,
  PassOut,
  DownstreamIn,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Stage {
  Upstream,
  G,
  PassThrough,
  Downstream,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Ending {
  Completes,
  Fails,
  Throws,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Shutdown {
  Finish,
  Abort,
}

const STAGES: [Stage; 4] = [Stage::Upstream, Stage::G, Stage::PassThrough, Stage::Downstream];
/// Each connection with the ports at its ends.
const CONNECTIONS: [(Port, Port); 3] =
  [(Port::UpstreamOut, Port::GIn), (Port::GOut, Port::PassIn), (Port::PassOut, Port::DownstreamIn)];

impl Port {
  const fn stage(self) -> usize {
    match self {
      | Self::UpstreamOut => Stage::Upstream as usize,
      | Self::GIn | Self::GOut => Stage::G as usize,
      | Self::PassIn | Self::PassOut => Stage::PassThrough as usize,
      | Self::DownstreamIn => Stage::Downstream as usize,
    }
  }
}

/// The part of the state of the spec that the owner of the interpreter sees.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  handlers: BTreeSet<Port>,
  owners: BTreeSet<Port>,
  post_stops: usize,
  failed_stops: BTreeSet<Stage>,
  completed: bool,
  escaped: usize,
}

/// A handler that ignores the end of its neighbours and that a pull makes panic. It also panics in its destructor
/// while it is `armed`.
struct Brittle {
  armed: Option<Arc<AtomicBool>>,
}

impl Drop for Brittle {
  fn drop(&mut self) {
    let armed = self.armed.as_ref().is_some_and(|armed| armed.load(Ordering::SeqCst));
    assert!(!armed || thread::panicking(), "the destructor of a handler");
  }
}

impl InHandler for Brittle {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Brittle {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    panic!("the exception of onPull")
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InOutHandler for Brittle {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    InHandler::on_push(self, cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    InHandler::on_upstream_finish(self, cx)
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    InHandler::on_upstream_failure(self, cx, error)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    OutHandler::on_pull(self, cx)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    OutHandler::on_downstream_finish(self, cx, cause)
  }
}

struct Releasing {
  graph: GraphInterpreter,
  armed: Arc<AtomicBool>,
  escaped: usize,
}

impl Drop for Releasing {
  /// The handlers that a run leaves go without a panic.
  fn drop(&mut self) {
    self.armed.store(false, Ordering::SeqCst);
  }
}

impl Releasing {
  fn new(brittle: &BTreeSet<Port>) -> Self {
    let armed = Arc::new(AtomicBool::new(true));
    let handler = |ports: &[Port]| {
      let armed = ports.iter().any(|port| brittle.contains(port)).then(|| armed.clone());
      Box::new(Brittle { armed })
    };
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, handler(&[Port::UpstreamOut]));
    let mut g = StageLogic::new(vec![0], vec![1]);
    g.set_in_handler(0, handler(&[Port::GIn]));
    g.set_out_handler(0, handler(&[Port::GOut]));
    let mut pass_through = StageLogic::new(vec![1], vec![2]);
    pass_through.set_in_out_handler(handler(&[Port::PassIn, Port::PassOut]));
    let mut downstream = StageLogic::new(vec![2], vec![]);
    downstream.set_in_handler(0, handler(&[Port::DownstreamIn]));
    let connections =
      CONNECTIONS.map(|(from, to)| Connection::new(Some((from.stage(), 0)), Some((to.stage(), 0)))).into();
    let mut graph = GraphInterpreter::new(vec![upstream, g, pass_through, downstream], connections);
    graph.init();
    Self { graph, armed, escaped: 0 }
  }

  /// Runs `act` and the events that it causes, and counts a panic that the interpreter lets through.
  fn drive(&mut self, act: impl FnOnce(&mut GraphInterpreter)) {
    let graph = &mut self.graph;
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      act(graph);
      graph.execute(EVENTS);
    }));
    self.escaped += usize::from(outcome.is_err());
  }

  fn in_stage(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>)) {
    self.drive(|graph| graph.with_stage_context(stage, act).expect("the stage has not stopped"));
  }

  fn close(&mut self, port: Port) {
    let is_outlet = CONNECTIONS.iter().any(|&(from, _)| from == port);
    self.in_stage(port.stage(), |cx| if is_outlet { cx.complete(OUT) } else { cx.cancel(IN, None) });
  }

  fn end(&mut self, stage: Stage, ending: Ending) {
    match ending {
      | Ending::Completes => self.in_stage(stage as usize, |cx| cx.complete_stage()),
      | Ending::Fails => {
        self.in_stage(stage as usize, |cx| cx.fail_stage(StreamError::from_message("the stage fails")));
      },
      // The stage behind this one pulls, and `on_pull` panics.
      | Ending::Throws => self.in_stage(stage as usize + 1, |cx| cx.pull(IN).expect("an open inlet")),
    }
  }

  fn shut_down(&mut self, by: Shutdown) {
    self.drive(|graph| match by {
      | Shutdown::Finish => graph.finish(),
      | Shutdown::Abort => graph.try_abort(StreamError::from_message("the interpreter aborts")),
    });
  }
}

impl ReplayDriver for Releasing {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => *self = Self::new(&pick(step, "brittle")),
      | "ClosePort" => self.close(pick(step, "port")),
      | "EndStage" => self.end(pick(step, "stage"), pick(step, "ending")),
      | "ShutDown" => self.shut_down(pick(step, "by")),
      // The model has ended: the graph only settles before the state is compared again.
      | "Idle" => self.drive(|_| {}),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let mut handlers = BTreeSet::new();
    let mut owners = BTreeSet::new();
    for (index, (from, to)) in CONNECTIONS.into_iter().enumerate() {
      let connection = self.graph.connection(index);
      handlers.extend(self.graph.stage(from.stage()).has_out_handler(0).then_some(from));
      handlers.extend(self.graph.stage(to.stage()).has_in_handler(0).then_some(to));
      owners.extend((connection.out_owner() == Some((from.stage(), 0))).then_some(from));
      owners.extend((connection.in_owner() == Some((to.stage(), 0))).then_some(to));
    }
    let stage = |stage: Stage| self.graph.stage(stage as usize);
    Ok(Seen {
      handlers,
      owners,
      post_stops: STAGES.into_iter().map(|id| stage(id).post_stop_count()).sum(),
      failed_stops: STAGES.into_iter().filter(|&id| stage(id).post_stop_error_seen()).collect(),
      completed: self.graph.is_completed(),
      escaped: self.escaped,
    })
  }
}

impl Driver for Releasing {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Releasing> for Seen {
  fn from_driver(driver: &Releasing) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_release_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || Releasing::new(&BTreeSet::new()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_release_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Releasing::new(&BTreeSet::new()));
}

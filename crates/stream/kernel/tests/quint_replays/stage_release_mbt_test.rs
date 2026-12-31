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
//! of the spec, or drops it without `finish`, and reads what is left. Weak references and a counter outside the
//! interpreter tell that, so they also answer behind its drop.

use std::{
  collections::BTreeSet,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex, Weak,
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
  ("anUnfinishedDropReleasesEveryStageTest", 4),
  ("anUnfinishedDropGoesOnBehindAPanickingDestructorTest", 2),
  ("anUnfinishedDropBehindAFailedStopKeepsNothingTest", 3),
  ("anUnfinishedDropBehindTheLastStageTest", 4),
];

const KEPT_HANDLERS: &str = "    handlers: kept(s.seen.handlers, stopped),\n";
const KEPT_OWNERS: &str = "    owners: kept(s.seen.owners, stopped),\n";
const DROPPED: &str = "{ ...s.seen, handlers: Set(), owners: Set(), panicked: failing(s.brittle, STAGES) }";

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugAStoppedStageKeepsItsHandlers",
    run: "aStageThatFailsIsReleasedTest",
    edits: &[(KEPT_HANDLERS, "    handlers: s.seen.handlers,\n")],
    violates: ("aStoppedStageHasNoHandler", "endStage"),
    diverges: r#"aStageThatFailsIsReleasedTest step 1 EndStage.handlers: expected [{"tag":"UpstreamOut"},{"tag":"GIn"},{"tag":"GOut"},{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}], got [{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}]"#,
  },
  Mutant {
    name: "BugASurvivorLosesItsHandler",
    run: "aStageThatFailsIsReleasedTest",
    edits: &[(
      KEPT_HANDLERS,
      "    handlers: kept(s.seen.handlers, stopped).filter(p => not(stopped.contains(stageOf(peerOf(p))))),\n",
    )],
    violates: ("aSurvivorKeepsItsHandlers", "endStage"),
    diverges: r#"aStageThatFailsIsReleasedTest step 1 EndStage.handlers: expected [{"tag":"PassOut"},{"tag":"DownstreamIn"}], got [{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}]"#,
  },
  Mutant {
    name: "BugASurvivorLosesItsConnection",
    run: "aStageThatFailsIsReleasedTest",
    edits: &[(
      KEPT_OWNERS,
      "    owners: kept(s.seen.owners, stopped).filter(p => not(stopped.contains(stageOf(peerOf(p))))),\n",
    )],
    violates: ("aSurvivorKeepsItsConnections", "endStage"),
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
  // Without a release, the first panic of the drop reaches the owner. This mutant has that panic alone.
  Mutant {
    name: "BugAnUnfinishedDropLetsAPanicEscape",
    run: "anUnfinishedDropGoesOnBehindAPanickingDestructorTest",
    edits: &[(
      DROPPED,
      "{\n      ...s.seen, handlers: Set(), owners: Set(), panicked: failing(s.brittle, STAGES),\n      \
       escaped: if (failing(s.brittle, STAGES) == s.seen.panicked) 0 else 1,\n    }",
    )],
    violates: ("noFailureOfAnEndEscapes", "dropUnfinished"),
    diverges: r#"anUnfinishedDropGoesOnBehindAPanickingDestructorTest step 1 DropUnfinished.escaped: expected 1, got 0"#,
  },
  Mutant {
    name: "BugAnUnfinishedDropKeepsTheHandlers",
    run: "anUnfinishedDropBehindAFailedStopKeepsNothingTest",
    edits: &[(DROPPED, "{ ...s.seen, owners: Set(), panicked: failing(s.brittle, STAGES) }")],
    violates: ("aDroppedInterpreterKeepsNothing", "dropUnfinished"),
    diverges: r#"anUnfinishedDropBehindAFailedStopKeepsNothingTest step 2 DropUnfinished.handlers: expected [{"tag":"GIn"},{"tag":"GOut"},{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}], got []"#,
  },
  Mutant {
    name: "BugAnUnfinishedDropKeepsTheConnections",
    run: "anUnfinishedDropBehindAFailedStopKeepsNothingTest",
    edits: &[(DROPPED, "{ ...s.seen, handlers: Set(), panicked: failing(s.brittle, STAGES) }")],
    violates: ("aDroppedInterpreterKeepsNothing", "dropUnfinished"),
    diverges: r#"anUnfinishedDropBehindAFailedStopKeepsNothingTest step 2 DropUnfinished.owners: expected [{"tag":"GIn"},{"tag":"GOut"},{"tag":"PassIn"},{"tag":"PassOut"},{"tag":"DownstreamIn"}], got []"#,
  },
  Mutant {
    name: "BugAnUnfinishedDropRunsThePostStops",
    run: "anUnfinishedDropReleasesEveryStageTest",
    edits: &[(
      DROPPED,
      "{\n      ...s.seen, handlers: Set(), owners: Set(), panicked: failing(s.brittle, STAGES),\n      \
       postStops: STAGES.size(),\n    }",
    )],
    violates: ("everyStoppedStageRanItsPostStop", "dropUnfinished"),
    diverges: "anUnfinishedDropReleasesEveryStageTest step 2 DropUnfinished.postStops: expected 4, got 0",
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
/// The ports of each handler.
const HANDLERS: [&[Port]; 5] =
  [&[Port::UpstreamOut], &[Port::GIn], &[Port::GOut], &[Port::PassIn, Port::PassOut], &[Port::DownstreamIn]];
/// Each connection with the ports at its ends.
const CONNECTIONS: [(Port, Port); 3] =
  [(Port::UpstreamOut, Port::GIn), (Port::GOut, Port::PassIn), (Port::PassOut, Port::DownstreamIn)];

impl Port {
  const fn stage(self) -> Stage {
    match self {
      | Self::UpstreamOut => Stage::Upstream,
      | Self::GIn | Self::GOut => Stage::G,
      | Self::PassIn | Self::PassOut => Stage::PassThrough,
      | Self::DownstreamIn => Stage::Downstream,
    }
  }

  const fn owner(self) -> usize {
    self.stage() as usize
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
  panicked: BTreeSet<Stage>,
  completed: bool,
  escaped: usize,
}

/// What the destructors and the `postStop` hooks tell. It outlives the interpreter.
#[derive(Default)]
struct Record {
  /// Whether the interpreter goes without `finish`, so that the destructors of [`Leftover`] panic too.
  dropping: AtomicBool,
  post_stops: AtomicUsize,
  panicked: Mutex<BTreeSet<Stage>>,
}

/// A value of a stage that the interpreter holds. The driver has the weak reference to `alive`.
struct Held {
  _alive: Arc<()>,
  stage: Stage,
  brittle: bool,
  record: Arc<Record>,
}

impl Held {
  /// The destructor of a brittle value. A second panic would abort the process.
  fn destroy(&self) {
    if self.brittle && !thread::panicking() {
      self.record.panicked.lock().expect("the stages that panicked").insert(self.stage);
      panic!("a destructor of {:?}", self.stage);
    }
  }
}

/// A handler that ignores the end of its neighbours and that a pull makes panic.
struct Brittle(Held);

impl Drop for Brittle {
  fn drop(&mut self) {
    self.0.destroy();
  }
}

/// An element in a connection or an input in the queue.
struct Leftover(Held);

impl Drop for Leftover {
  fn drop(&mut self) {
    if self.0.record.dropping.load(Ordering::SeqCst) {
      self.0.destroy();
    }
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
  /// `None` once it was dropped without `finish`.
  graph: Option<GraphInterpreter>,
  brittle: BTreeSet<Port>,
  record: Arc<Record>,
  /// The handler of each port.
  handlers: Vec<(Port, Weak<()>)>,
  /// What else the interpreter holds for each port: the `postStop`, a queued input, and the element at an inlet.
  leftovers: Vec<(Port, Weak<()>)>,
  failed_stops: BTreeSet<Stage>,
  completed: bool,
  escaped: usize,
}

fn alive(held: &[(Port, Weak<()>)]) -> BTreeSet<Port> {
  held.iter().filter(|(_, held)| held.strong_count() > 0).map(|&(port, _)| port).collect()
}

impl Releasing {
  fn new(brittle: BTreeSet<Port>) -> Self {
    let mut releasing = Self {
      graph: None,
      brittle,
      record: Arc::default(),
      handlers: vec![],
      leftovers: vec![],
      failed_stops: BTreeSet::new(),
      completed: false,
      escaped: 0,
    };
    let [upstream_out, g_in, g_out, pass, downstream_in] = HANDLERS.map(|ports| {
      let (held, alive) = releasing.hold(ports);
      releasing.handlers.extend(ports.iter().map(|&port| (port, alive.clone())));
      Box::new(Brittle(held))
    });
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, upstream_out);
    let mut g = StageLogic::new(vec![0], vec![1]);
    g.set_in_handler(0, g_in);
    g.set_out_handler(0, g_out);
    let mut pass_through = StageLogic::new(vec![1], vec![2]);
    pass_through.set_in_out_handler(pass);
    let mut downstream = StageLogic::new(vec![2], vec![]);
    downstream.set_in_handler(0, downstream_in);
    let mut stages = vec![upstream, g, pass_through, downstream];
    for (stage, logic) in STAGES.into_iter().zip(&mut stages) {
      let post_stop = releasing.leftover(stage);
      logic.set_post_stop(move || {
        post_stop.0.record.post_stops.fetch_add(1, Ordering::SeqCst);
      });
    }
    let connections = CONNECTIONS.map(|(from, to)| {
      let mut connection = Connection::new(Some((from.owner(), 0)), Some((to.owner(), 0)));
      let (element, alive) = releasing.hold(&[to]);
      releasing.leftovers.push((to, alive));
      connection.set_slot(Some(Box::new(Leftover(element))));
      connection
    });
    let mut graph = GraphInterpreter::new(stages, connections.into());
    graph.init();
    releasing.graph = Some(graph);
    releasing
  }

  /// A value for `ports` of one stage, with the reference that tells whether it is still there.
  fn hold(&self, ports: &[Port]) -> (Held, Weak<()>) {
    let alive = Arc::new(());
    let weak = Arc::downgrade(&alive);
    let brittle = ports.iter().any(|port| self.brittle.contains(port));
    (Held { _alive: alive, stage: ports[0].stage(), brittle, record: self.record.clone() }, weak)
  }

  /// A value of the whole `stage`.
  fn leftover(&mut self, stage: Stage) -> Leftover {
    let ports: Vec<_> = HANDLERS.into_iter().flatten().copied().filter(|port| port.stage() == stage).collect();
    let (held, alive) = self.hold(&ports);
    self.leftovers.extend(ports.into_iter().map(|port| (port, alive.clone())));
    Leftover(held)
  }

  fn graph(&mut self) -> &mut GraphInterpreter {
    self.graph.as_mut().expect("the interpreter was not dropped")
  }

  /// Runs `act` and the events that it causes, and counts a panic that the interpreter lets through.
  fn drive(&mut self, act: impl FnOnce(&mut GraphInterpreter)) {
    let graph = self.graph();
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      act(graph);
      graph.execute(EVENTS);
    }));
    self.escaped += usize::from(outcome.is_err());
    let graph = self.graph();
    let completed = graph.is_completed();
    let failed = STAGES.into_iter().filter(|&id| graph.stage(id as usize).post_stop_error_seen()).collect();
    (self.failed_stops, self.completed) = (failed, completed);
  }

  /// Drops the interpreter without `finish`, with an input in the queue for each stage that has not stopped. Every
  /// brittle destructor panics.
  fn drop_unfinished(&mut self) {
    for stage in STAGES {
      let input = self.leftover(stage);
      // A stage that has stopped takes no input, and this one goes here.
      self.graph().with_stage_context(stage as usize, |cx| cx.async_callback(|_cx, _input| Ok(())).invoke(input));
    }
    let graph = self.graph.take().expect("the interpreter was not dropped");
    self.record.dropping.store(true, Ordering::SeqCst);
    let outcome = catch_unwind(AssertUnwindSafe(|| drop(graph)));
    self.escaped += usize::from(outcome.is_err());
  }

  fn in_stage(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>)) {
    self.drive(|graph| graph.with_stage_context(stage, act).expect("the stage has not stopped"));
  }

  fn close(&mut self, port: Port) {
    let is_outlet = CONNECTIONS.iter().any(|&(from, _)| from == port);
    self.in_stage(port.owner(), |cx| if is_outlet { cx.complete(OUT) } else { cx.cancel(IN, None) });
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
      | "Begin" => *self = Self::new(pick(step, "brittle")),
      | "ClosePort" => self.close(pick(step, "port")),
      | "EndStage" => self.end(pick(step, "stage"), pick(step, "ending")),
      | "ShutDown" => self.shut_down(pick(step, "by")),
      | "DropUnfinished" => self.drop_unfinished(),
      // The model has ended: a graph only settles before the state is compared again.
      | "Idle" if self.graph.is_some() => self.drive(|_| {}),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    // A connection names its owners. Without the interpreter, what it held for them tells whether they are gone.
    let owners = self.graph.as_ref().map_or_else(
      || alive(&self.leftovers),
      |graph| {
        let mut owners = BTreeSet::new();
        for (index, (from, to)) in CONNECTIONS.into_iter().enumerate() {
          let connection = graph.connection(index);
          owners.extend((connection.out_owner() == Some((from.owner(), 0))).then_some(from));
          owners.extend((connection.in_owner() == Some((to.owner(), 0))).then_some(to));
        }
        owners
      },
    );
    Ok(Seen {
      handlers: alive(&self.handlers),
      owners,
      post_stops: self.record.post_stops.load(Ordering::SeqCst),
      failed_stops: self.failed_stops.clone(),
      panicked: self.record.panicked.lock().expect("the stages that panicked").clone(),
      completed: self.completed,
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
  replay_mbt(SPEC, RUNS, || Releasing::new(BTreeSet::new()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_release_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Releasing::new(BTreeSet::new()));
}

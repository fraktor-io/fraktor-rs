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

//! Replays `specs/interface/stage_error_log_contract.qnt` over `GraphInterpreter`, reading the logs from the event
//! stream of a real actor system.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, logging::LogLevel};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage},
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  log_records::LogRecords,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/interface/stage_error_log_contract.qnt";
const EVENT_LIMIT: usize = 100;
const SOURCE: usize = 0;
const SINK: usize = 1;

/// What the stage does in `preStart`, `onPull` or an async callback: `how` of the spec's actions.
fn act(how: &str, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  match how {
    | "returns" => Ok(()),
    | "throws" => Err(StreamError::from_message("boom")),
    | "completesThenThrows" => {
      cx.complete_stage();
      Err(StreamError::from_message("boom"))
    },
    | "failsStage" => {
      cx.fail_stage(StreamError::from_message("boom"));
      Ok(())
    },
    | "completes" => {
      cx.complete_stage();
      Ok(())
    },
    | other => panic!("unknown behaviour {other}"),
  }
}

/// `how` of the action that the replay is at.
type How = Arc<Mutex<String>>;

struct TestSource {
  how: How,
  stop_throws: bool,
}

struct SourceOut(How);

impl OutHandler for SourceOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let how = self.0.lock().expect("how").clone();
    act(&how, cx)
  }
}

impl GraphStage for TestSource {
  type Shape = Outlet<i32>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _ins: Vec<usize>,
    outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), outs);
    logic.set_label("tested");
    let start = self.how.clone();
    logic.set_pre_start(move |cx| {
      let how = start.lock().expect("how").clone();
      act(&how, cx)
    });
    logic.set_out_handler(0, Box::new(SourceOut(self.how.clone())));
    let stop_throws = self.stop_throws;
    logic.set_post_stop_fallible(move || {
      assert!(!stop_throws, "boom");
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}

struct TestSink;

struct Ignore;

impl InHandler for Ignore {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(InletId::new(0)).map(drop)
  }
}

impl GraphStage for TestSink {
  type Shape = Inlet<i32>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    _outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(ins, Vec::new());
    logic.set_in_handler(0, Box::new(Ignore));
    Ok((logic, NotUsed))
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Entry {
  level: String,
  moment: String,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  logs: Vec<Entry>,
  stopped: bool,
}

struct Run {
  system: ActorSystem,
  records: LogRecords,
  interpreter: GraphInterpreter,
  how: How,
}

impl Run {
  fn new(level: &str, stop_throws: bool) -> Self {
    let mut system = ActorSystem::new("StageErrorLogMbt", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let records = LogRecords::attach(&mut system);
    let off = LogLevel::Off;
    let attributes = match level {
      | "unset" => Attributes::none(),
      | "Error" => Attributes::log_levels(off, off, LogLevel::Error),
      | "Warning" => Attributes::log_levels(off, off, LogLevel::Warning),
      | "Info" => Attributes::log_levels(off, off, LogLevel::Info),
      | "Debug" => Attributes::log_levels(off, off, LogLevel::Debug),
      | "Off" => Attributes::log_levels(off, off, off),
      | other => panic!("unknown level {other}"),
    };
    let how = How::default();
    let mut dsl = GraphDsl::new();
    let source = dsl.add_with_attributes(TestSource { how: how.clone(), stop_throws }, attributes);
    let sink = dsl.add(TestSink);
    dsl.connect(source, sink).expect("wire");
    let graph = dsl.build_closed().expect("graph");
    let (interpreter, _) = graph.materialize(&MaterializationEnv::empty()).expect("stages");
    Self { system, records, interpreter: interpreter.with_supervisor(supervisor), how }
  }

  fn set_how(&self, how: String) {
    *self.how.lock().expect("how") = how;
  }

  fn start(&mut self, how: String) {
    self.set_how(how);
    self.interpreter.init();
    self.interpreter.execute(EVENT_LIMIT);
  }

  fn pull(&mut self, how: String) {
    self.set_how(how);
    self.interpreter.with_stage_context(SINK, |cx| cx.pull(InletId::new(0))).expect("a running sink").expect("pull");
    self.interpreter.execute(EVENT_LIMIT);
  }

  fn callback(&mut self, how: &str) {
    self.interpreter.invoke_stage_callback(SOURCE, |cx| act(how, cx));
    self.interpreter.execute(EVENT_LIMIT);
  }

  fn abort(&mut self) {
    self.interpreter.try_abort(StreamError::from_message("aborted"));
  }

  fn observe(&self) -> Observation {
    let moment = |message: &str| {
      let known = [
        ("Error during preStart in [tested]: boom", "preStart"),
        ("Error in stage [tested]: boom", "stage"),
        ("Error during postStop in [tested]: boom", "postStop"),
      ];
      known.iter().find(|(text, _)| *text == message).map_or(message, |(_, moment)| moment).to_string()
    };
    let logs = self.records.all();
    for log in &logs {
      let carries_cause = matches!(log.level, LogLevel::Error | LogLevel::Warning);
      assert_eq!(log.has_cause, carries_cause, "{log:?}");
    }
    Observation {
      logs: logs.iter().map(|log| Entry { level: format!("{:?}", log.level), moment: moment(&log.message) }).collect(),
      stopped: self.interpreter.stage(SOURCE).is_finalized(),
    }
  }
}

/// Starts without a run: the first action says which level the stage has.
#[derive(Default)]
struct Logs(Option<Run>);

impl Logs {
  fn run(&mut self) -> &mut Run {
    self.0.as_mut().expect("Init comes first")
  }
}

impl ReplayDriver for Logs {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.0 = Some(Run::new(&pick::<String>(step, "level"), pick(step, "stopThrows"))),
      | "Start" => self.run().start(pick(step, "how")),
      | "Pull" => self.run().pull(pick(step, "how")),
      | "Callback" => self.run().callback(&pick::<String>(step, "how")),
      | "Abort" => self.run().abort(),
      | other => panic!("unknown action {other}"),
    }
    // Delivers the logs to the records.
    self.run().system.run_until_idle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("Init comes first").observe())
  }
}

impl Driver for Logs {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Logs> for Observation {
  fn from_driver(driver: &Logs) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_error_log_replays_all_runs() {
  let runs = [
    ("portErrorTest", 4),
    ("completedStageTest", 3),
    ("warningTest", 3),
    ("infoTest", 3),
    ("debugTest", 3),
    ("offTest", 3),
    ("startErrorTest", 2),
    ("failStageTest", 3),
    ("callbackTest", 3),
    ("abortTest", 3),
    ("quietTest", 3),
  ];
  replay_mbt(SPEC, &runs, Logs::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_error_log_rejects_broken_traces() {
  let error = r#"{"level":"Error","moment":"stage"}"#;
  let mutants = [
    // What the interpreter did before the fix.
    Mutant {
      name: "BugPortErrorIsSilent",
      run: "completedStageTest",
      edits: &[(r#"if (at == "Off") List()"#, "if (true) List()")],
      violates: ("portErrorIsLogged", "pull"),
      diverges: &format!("completedStageTest step 2 Pull.logs: expected [], got [{error}]"),
    },
    Mutant {
      name: "BugStopErrorIsSilent",
      run: "offTest",
      edits: &[("if (throwing) [", "if (false) [")],
      violates: ("stopErrorIsLogged", "pull"),
      diverges: r#"offTest step 2 Pull.logs: expected [], got [{"level":"Error","moment":"postStop"}]"#,
    },
    Mutant {
      name: "BugCallbackErrorIsLogged",
      run: "callbackTest",
      edits: &[(r#"if (how == "throws") stop(0, 0, List())"#, r#"if (how == "throws") stop(0, 0, portLogs(level))"#)],
      violates: ("portErrorIsLogged", "callback"),
      diverges: &format!("callbackTest step 2 Callback.logs: expected [{error}], got []"),
    },
    Mutant {
      name: "BugStageLevelIsIgnored",
      run: "warningTest",
      edits: &[(r#"level: if (at == "unset") "Error" else at"#, r#"level: "Error""#)],
      violates: ("levelIsTheStages", "pull"),
      diverges: r#"warningTest step 2 Pull.logs: expected [{"level":"Error","moment":"stage"},{"level":"Error","moment":"postStop"}], got [{"level":"Warning","moment":"stage"},{"level":"Error","moment":"postStop"}]"#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Logs::default);
}

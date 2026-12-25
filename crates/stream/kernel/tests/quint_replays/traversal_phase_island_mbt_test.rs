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

//! Real-path `quint-connect` replay of `specs/interface/traversal_phase_island_contract.qnt`: the same
//! linear stream built as a `Traversal` and by `GraphDsl`, run in `ActorGraphInterpreter` actors.

use std::{
  collections::BTreeSet,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, dispatch::DEFAULT_DISPATCHER_ID};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage, Mat},
  materializer::{InterpreterSnapshot, LogicSnapshot, MaterializerState, StreamMaterializer, StreamSnapshot},
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::{MatValue, TraversalBuilder},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/traversal_phase_island_contract.qnt";
const IN0: InletId = InletId::new(0);
const OUT0: OutletId = OutletId::new(0);
const LABEL: &str = "contract-stage-";

const RUNS: &[(&str, usize)] = &[
  ("fusedStreamTest", 5),
  ("asyncFlowTest", 5),
  ("dispatcherFlowTest", 6),
  ("nestedIslandTest", 7),
  ("mappedValueTest", 5),
  ("independentStreamsTest", 7),
  ("failingFactoryTest", 5),
  ("shutdownDuringVisitTest", 5),
  ("shutdownStopsTheStreamTest", 6),
  ("emptyDefaultIslandRunsTest", 5),
  ("emptyDefaultIslandMissingDispatcherTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "AttributedFlowIsFusedMutant",
    run: "dispatcherFlowTest",
    edits: &[(
      "slots' = putSlot(slots, stageCount, if (attributed) fresh else 0),",
      "slots' = putSlot(slots, stageCount, 0),",
    )],
    violates: ("inv_attribute_makes_an_island", "materialize"),
    diverges: "dispatcherFlowTest step 4 Materialize.actors: expected 1, got 2",
  },
  Mutant {
    name: "SealTakesNestedIslandsMutant",
    run: "nestedIslandTest",
    edits: &[("if (v == 0) f else v", "if (v >= 0) f else v")],
    violates: ("inv_attribute_makes_an_island", "materialize"),
    diverges: "nestedIslandTest step 5 Materialize.actors: expected 2, got 3",
  },
  Mutant {
    name: "KeepRightKeepsBothMutant",
    run: "dispatcherFlowTest",
    edits: &[(
      "attachSink(\"Right\", { source: 0, sink: 2 })",
      "attachSink(\"Right\", { source: plan.source, sink: 2 })",
    )],
    violates: ("inv_value_has_the_kept_sides", "materialize"),
    diverges:
      "dispatcherFlowTest step 4 Materialize.value: expected {\"sink\":2,\"source\":1}, got {\"sink\":2,\"source\":0}",
  },
  Mutant {
    name: "FailedVisitRunsIslandsMutant",
    run: "failingFactoryTest",
    edits: &[("hosts' = if (runs) nextHosts else [],", "hosts' = if (not(closes)) nextHosts else [],")],
    violates: ("inv_failure_runs_nothing", "materialize"),
    diverges: "failingFactoryTest step 4 Materialize.hosts: expected [0,1,0,0], got []",
  },
  Mutant {
    name: "ShutdownDuringVisitIsMissedMutant",
    run: "shutdownDuringVisitTest",
    edits: &[("val runs = not(shut) and fault == \"None\"", "val runs = not(shut) and fault != \"Fails\"")],
    violates: ("inv_shutdown_ends_all", "materialize"),
    diverges: "shutdownDuringVisitTest step 3 Materialize.hosts: expected [0,0,0], got []",
  },
  Mutant {
    name: "ElementSkipsTheSinkMutant",
    run: "asyncFlowTest",
    edits: &[("path' = routeOf(stageCount),", "path' = routeOf(stageCount - 1),")],
    violates: ("inv_element_passes_every_stage", "emit"),
    diverges: "asyncFlowTest step 4 Emit.path: expected [0,1], got [0,1,2]",
  },
  Mutant {
    name: "SkipEmptyDefaultIslandMutant",
    run: "emptyDefaultIslandMissingDispatcherTest",
    edits: &[(
      "val runs = not(shut) and fault == \"None\" and not(badDefaultDispatcher)",
      "val runs = not(shut) and fault == \"None\" and (not(badDefaultDispatcher) or defaultIslandEmpty(slots, stageCount))",
    )],
    violates: ("inv_missing_default_dispatcher_fails", "materialize"),
    diverges: "emptyDefaultIslandMissingDispatcherTest step 4 Materialize.actors: expected 2, got 0",
  },
];

/// What the source and the sink gave to the value of the graph.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Value {
  source: i64,
  sink: i64,
}

impl Value {
  fn of_stage(kind: Kind) -> Self {
    match kind {
      | Kind::Source => Self { source: 1, sink: 0 },
      | Kind::Sink => Self { source: 0, sink: 2 },
      | _ => Self::default(),
    }
  }

  fn both(self, right: Self) -> Self {
    Self { source: self.source + right.source, sink: self.sink + right.sink }
  }

  fn mapped(self) -> Self {
    Self { source: self.source + 10, ..self }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Observation {
  outcome: String,
  made: i64,
  hosts: Vec<i64>,
  actors: i64,
  value: Value,
  received: i64,
  path: Vec<i64>,
  shut: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
  Source,
  Flow,
  Failing,
  Closing,
  Sink,
}

#[derive(Clone, Copy)]
enum Keep {
  Left,
  Right,
  Both,
}

/// One step of the blueprint, as the spec names them.
#[derive(Clone)]
enum Part {
  Stage(Kind, Attributes, Keep),
  Seal,
  SealDispatcher,
  MapValue,
}

/// What the stages report.
#[derive(Default)]
struct Report {
  made: i64,
  received: i64,
  path: Vec<i64>,
  emit: Option<AsyncCallback<()>>,
}

#[derive(Clone)]
struct ContractStage {
  number: i64,
  kind: Kind,
  report: Arc<Mutex<Report>>,
  materializer: StreamMaterializer,
}

impl ContractStage {
  fn logic(&self, ins: Vec<usize>, outs: Vec<usize>) -> Result<(StageLogic, Value), StreamError> {
    let mut report = self.report.lock().unwrap();
    report.made += 1;
    match self.kind {
      | Kind::Failing => return Err(StreamError::from_message("the factory fails")),
      | Kind::Closing => self.materializer.shutdown(),
      | _ => {},
    }
    let mut logic = StageLogic::new(ins, outs);
    logic.set_label(format!("{LABEL}{}", self.number));
    if self.kind == Kind::Source {
      report.emit = Some(logic.async_callback(|cx, ()| cx.push(OUT0, vec![0_i64]).map_err(StreamError::from_protocol)));
    } else {
      logic.set_in_handler(0, Box::new(self.clone()));
    }
    if self.kind == Kind::Sink {
      logic.set_pre_start(|cx| cx.pull(IN0).map_err(StreamError::from_protocol));
    } else {
      logic.set_out_handler(0, Box::new(self.clone()));
    }
    Ok((logic, Value::of_stage(self.kind)))
  }
}

impl InHandler for ContractStage {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut path = cx.grab::<Vec<i64>>(IN0)?;
    path.push(self.number);
    if self.kind != Kind::Sink {
      return cx.push(OUT0, path).map_err(StreamError::from_protocol);
    }
    {
      let mut report = self.report.lock().unwrap();
      report.received += 1;
      report.path = path;
    }
    cx.pull(IN0).map_err(StreamError::from_protocol)
  }
}

impl OutHandler for ContractStage {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.kind == Kind::Source {
      return Ok(());
    }
    cx.pull(IN0).map_err(StreamError::from_protocol)
  }
}

impl GraphStage for ContractStage {
  type Mat = Value;
  type Shape = (usize, Outlet<Vec<i64>>);

  fn inlet_count(&self) -> usize {
    usize::from(self.kind != Kind::Source)
  }

  fn outlet_count(&self) -> usize {
    usize::from(self.kind != Kind::Sink)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    (stage, Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, Value), StreamError> {
    self.logic(ins, outs)
  }
}

/// The two ways to write the blueprint down.
#[derive(Clone, Copy)]
enum Blueprint {
  Traversal,
  Graph,
}

struct World {
  system: ActorSystem,
  materializer: StreamMaterializer,
  report: Arc<Mutex<Report>>,
  parts: Vec<Part>,
  outcome: &'static str,
  value: Value,
  streams: Vec<StreamSnapshot>,
  /// The paths of the stream actors that ran before the last materialization.
  before: BTreeSet<String>,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("TraversalPhaseIslandMbt", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    system.run_until_idle();
    Self {
      system,
      materializer: StreamMaterializer::defaults().with_supervisor(&supervisor),
      report: Arc::default(),
      parts: vec![Part::Stage(Kind::Source, Attributes::none(), Keep::Left)],
      outcome: "None",
      value: Value::default(),
      streams: Vec::new(),
      before: BTreeSet::new(),
    }
  }

  fn stage(&self, number: usize, kind: Kind) -> ContractStage {
    ContractStage {
      number: i64::try_from(number).expect("stage number"),
      kind,
      report: Arc::clone(&self.report),
      materializer: self.materializer.clone(),
    }
  }

  fn run_traversal(&self) -> Result<Value, StreamError> {
    let mut builder = TraversalBuilder::linear();
    let mut number = 0;
    for part in &self.parts {
      match part {
        | Part::Seal => builder.set_attributes(Attributes::async_boundary()),
        | Part::SealDispatcher => builder.set_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID)),
        | Part::MapValue => builder.transform_mat(|value| Ok(MatValue::new(value_of(value).mapped()))),
        | Part::Stage(kind, attributes, keep) => {
          let stage = self.stage(number, *kind);
          let mut one = TraversalBuilder::linear();
          one.push_atomic(number, stage.inlet_count(), stage.outlet_count(), move |ins, outs, _| {
            stage.logic(ins, outs).map(|(logic, value)| (logic, MatValue::new(value)))
          });
          one.set_attributes(attributes.clone());
          builder.import_steps(one);
          match keep {
            | _ if number == 0 => {},
            | Keep::Left => builder.add_keep_left(),
            | Keep::Right => builder.add_keep_right(),
            | Keep::Both => builder.add_keep_both(),
          }
          number += 1;
        },
      }
    }
    builder.complete()?;
    self.materializer.materialize_traversal(&builder.build_traversal()?).map(value_of)
  }

  fn run_graph(&self) -> Result<Value, StreamError> {
    let mut dsl = GraphDsl::new();
    let mut last: Option<(Outlet<Vec<i64>>, Mat<Value>)> = None;
    let mut number = 0;
    for part in &self.parts {
      last = Some(match (part, last.take()) {
        | (Part::Seal, Some((outlet, value))) => {
          let sealed = dsl.build_partial(outlet, value).expect("the stream so far").async_boundary();
          dsl = GraphDsl::new();
          dsl.add_partial(&sealed)
        },
        | (Part::SealDispatcher, Some((outlet, value))) => {
          let sealed = dsl
            .build_partial(outlet, value)
            .expect("the stream so far")
            .add_attributes(Attributes::dispatcher(DEFAULT_DISPATCHER_ID));
          dsl = GraphDsl::new();
          dsl.add_partial(&sealed)
        },
        | (Part::MapValue, Some((outlet, value))) => (outlet, dsl.map(value, Value::mapped).expect("a value")),
        | (Part::Stage(kind, attributes, keep), before) => {
          let ((stage, outlet), value) = dsl.add_mat_with_attributes(self.stage(number, *kind), attributes.clone());
          number += 1;
          let value = match before {
            | None => value,
            | Some((from, left)) => {
              dsl.connect(from, Inlet::new(stage, 0)).expect("wiring");
              let keep = *keep;
              dsl
                .combine(left, value, move |left: Value, right: Value| match keep {
                  | Keep::Left => left,
                  | Keep::Right => right,
                  | Keep::Both => left.both(right),
                })
                .expect("both values")
            },
          };
          (outlet, value)
        },
        | (_, None) => panic!("the source comes first"),
      });
    }
    let (_, value) = last.expect("a source");
    self.materializer.materialize_graph(&dsl.build(value).expect("a closed graph"))
  }

  fn materialize(&mut self, blueprint: Blueprint) {
    self.before = self.streams.iter().map(|stream| stream.path().to_owned()).collect();
    self.report.lock().unwrap().made = 0;
    let result = match blueprint {
      | Blueprint::Traversal => self.run_traversal(),
      | Blueprint::Graph => self.run_graph(),
    };
    self.outcome = if result.is_ok() { "Running" } else { "Failed" };
    self.value = result.unwrap_or_default();
  }

  /// Lets every actor rest and asks the running streams. A stopped supervisor has none, and does not answer.
  fn rest(&mut self) {
    self.system.run_until_idle();
    if self.materializer.is_shutdown() {
      let supervisor = self.materializer.supervisor().expect("supervisor");
      assert!(supervisor.actor_ref().is_terminated(), "a shut-down materializer left its streams running");
      self.streams.clear();
      return;
    }
    let mut answer = MaterializerState::stream_snapshots(&self.materializer).expect("a supervisor");
    self.system.run_until_idle();
    self.streams = match Pin::new(&mut answer).poll(&mut Context::from_waker(Waker::noop())) {
      | Poll::Ready(streams) => streams.expect("all streams answer"),
      | Poll::Pending => panic!("every stream actor is at rest and has answered"),
    };
  }

  fn apply(&mut self, blueprint: Blueprint, action: &str) {
    let flow = |kind, attributes| Part::Stage(kind, attributes, Keep::Left);
    let sink = |keep| Part::Stage(Kind::Sink, Attributes::none(), keep);
    match action {
      | "AppendFlow" => self.parts.push(flow(Kind::Flow, Attributes::none())),
      | "AppendAsyncFlow" => self.parts.push(flow(Kind::Flow, Attributes::async_boundary())),
      | "AppendDispatcherFlow" => self.parts.push(flow(Kind::Flow, Attributes::dispatcher(DEFAULT_DISPATCHER_ID))),
      | "AppendFailingFlow" => self.parts.push(flow(Kind::Failing, Attributes::none())),
      | "AppendClosingFlow" => self.parts.push(flow(Kind::Closing, Attributes::none())),
      | "SealAsync" => self.parts.push(Part::Seal),
      | "SealDispatcher" => self.parts.push(Part::SealDispatcher),
      | "MapValue" => self.parts.push(Part::MapValue),
      | "AttachSinkKeepLeft" => self.parts.push(sink(Keep::Left)),
      | "AttachSinkKeepRight" => self.parts.push(sink(Keep::Right)),
      | "AttachSinkKeepBoth" => self.parts.push(sink(Keep::Both)),
      | "AttachDispatcherSinkKeepLeft" => {
        self.parts.push(Part::Stage(Kind::Sink, Attributes::dispatcher(DEFAULT_DISPATCHER_ID), Keep::Left));
      },
      | "UseMissingDefaultDispatcher" => {
        self.materializer = self.materializer.with_attributes(Attributes::dispatcher("missing-default-dispatcher"));
      },
      | "Materialize" => self.materialize(blueprint),
      | "Emit" => {
        let emit = self.report.lock().unwrap().emit.clone();
        emit.expect("a source").invoke(());
      },
      | "Shutdown" => self.materializer.shutdown(),
      | other => panic!("unexpected action {other}"),
    }
    self.rest();
  }

  fn observe(&self) -> Observation {
    let groups: Vec<BTreeSet<i64>> =
      self.streams.iter().filter(|stream| !self.before.contains(stream.path())).map(hosted_stages).collect();
    let hosts = canonical_hosts(groups);
    let report = self.report.lock().unwrap();
    Observation {
      outcome: self.outcome.into(),
      made: report.made,
      hosts,
      actors: i64::try_from(self.streams.len()).expect("actor count"),
      value: self.value,
      received: report.received,
      path: report.path.clone(),
      shut: self.materializer.is_shutdown(),
    }
  }
}

fn value_of(value: MatValue) -> Value {
  match value.downcast::<(MatValue, MatValue)>() {
    | Ok((left, right)) => value_of(left).both(value_of(right)),
    | Err(value) => value.downcast::<Value>().expect("a value of a stage"),
  }
}

/// The numbers of the stages of the contract that `stream` runs, without its async boundaries.
fn hosted_stages(stream: &StreamSnapshot) -> BTreeSet<i64> {
  let running = stream.active_interpreters().iter().flat_map(|interpreter| match interpreter {
    | InterpreterSnapshot::Running { logics, .. } => logics.iter().map(LogicSnapshot::label),
    | InterpreterSnapshot::Uninitialized { .. } => panic!("the stream runs"),
  });
  running.filter_map(|label| label.strip_prefix(LABEL)?.parse().ok()).collect()
}

/// Maps each stage `0..stage_count-1` to the smallest stage index sharing its island actor.
fn canonical_hosts(groups: Vec<BTreeSet<i64>>) -> Vec<i64> {
  let stage_count: usize = groups.iter().map(BTreeSet::len).sum();
  let mut hosts = vec![-1_i64; stage_count];
  for group in groups {
    let leader = *group.first().expect("an island actor runs at least one stage");
    for stage in group {
      let index = usize::try_from(stage).expect("non-negative stage index");
      assert_eq!(hosts[index], -1, "stage {stage} hosted by more than one actor");
      hosts[index] = leader;
    }
  }
  assert!(hosts.iter().all(|&leader| leader >= 0), "every stage has a host");
  hosts
}

struct IslandDriver {
  blueprint: Blueprint,
  world: Option<World>,
}

impl IslandDriver {
  fn new(blueprint: Blueprint) -> Self {
    Self { blueprint, world: None }
  }
}

impl ReplayDriver for IslandDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(World::new()),
      | action => self.world.as_mut().expect("initialized").apply(self.blueprint, action),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().expect("initialized").observe())
  }
}

impl State<IslandDriver> for Observation {
  fn from_driver(driver: &IslandDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for IslandDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn traversal_phase_island_replays_all_runs() {
  replay_mbt(SPEC, RUNS, || IslandDriver::new(Blueprint::Traversal));
  replay_mbt(SPEC, RUNS, || IslandDriver::new(Blueprint::Graph));
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn traversal_phase_island_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || IslandDriver::new(Blueprint::Traversal));
  assert_rejects_mutants(SPEC, MUTANTS, || IslandDriver::new(Blueprint::Graph));
}

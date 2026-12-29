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

//! Replays `specs/interface/materializer_shutdown_race_contract.qnt` on a real `StreamMaterializer`, with
//! its actors on the thread of the test and on the threads of a dispatcher.
//!
//! Between two steps no actor runs, so the shutdown of a run always comes before the start of the island
//! that is still created. The place of the island in the spec shows as the subscription and the value.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  boundary::{NoopSubscription, Publisher, Subscriber},
  dsl::{Flow, Sink, Source},
  error::{AbruptTerminationError, MaterializerError, StreamError},
  flow_control::monitor::{FlowMonitorState, MonitorFlow, WatchTerminationFlow},
  graph_ops::{GraphFlow, GraphFragment, GraphStage},
  materializer::StreamMaterializer,
  operators::{
    basic_sources_sinks::{HeadOptionSink, SinkValue, TakeLastSink},
    SinkStage,
  },
  shape::Inlet,
  stage::{CreateContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::Keep,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  drive::drive_until,
  gated_executor::GatedExecutor,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  resting_system::RestingSystem,
  started_supervisor::await_supervisor,
};

const SPEC: &str = "specs/interface/materializer_shutdown_race_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("headOptionFailsAbruptlyTest", 5),
  ("takeLastFailsAbruptlyTest", 5),
  ("watchTerminationFailsAbruptlyTest", 5),
  ("monitorFailsAbruptlyTest", 4),
  ("shutdownOfRunningIslandFailsAbruptlyTest", 5),
  ("shutdownBehindTheEndChangesNothingTest", 6),
  ("closedMaterializerRefusesTheStreamTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  // What the publisher of a source did before #3612: it refused the island and failed it with `ShutDown`.
  Mutant {
    name: "BugClosedMaterializerFailsTheIsland",
    run: "headOptionFailsAbruptlyTest",
    edits: &[
      ("island: Running, subscribed: true }", "island: Running, subscribed: not(s.shutDown) }"),
      (
        "if (s.shutDown) { ...s, island: Stopped, value: Failed(AbruptTermination) } else s",
        "if (s.shutDown) { ...s, island: Stopped, value: Failed(MaterializerShutDown) } else s",
      ),
    ],
    violates: ("shutdownFailsAbruptly", "islandRuns"),
    diverges: "headOptionFailsAbruptlyTest step 3 IslandRuns.subscribed: expected false, got true",
  },
  Mutant {
    name: "BugIslandBehindTheShutdownDoesNotSubscribe",
    run: "watchTerminationFailsAbruptlyTest",
    edits: &[("island: Running, subscribed: true }", "island: Running, subscribed: not(s.shutDown) }")],
    violates: ("everyStartedIslandSubscribed", "islandRuns"),
    diverges: "watchTerminationFailsAbruptlyTest step 3 IslandRuns.subscribed: expected false, got true",
  },
  Mutant {
    name: "BugShutdownSparesTheIslandThatStartsLate",
    run: "monitorFailsAbruptlyTest",
    edits: &[(
      "state' = poisoned(started(state)),",
      "state' = if (state.island == Created) started(state) else poisoned(state),",
    )],
    violates: ("noIslandOutlivesTheShutdown", "islandRuns"),
    diverges: "monitorFailsAbruptlyTest step 3 IslandRuns.value: \
               expected {\"tag\":\"Open\"}, got {\"tag\":\"Failed\",\"value\":{\"tag\":\"AbruptTermination\"}}",
  },
  Mutant {
    name: "BugClosedMaterializerTakesTheStream",
    run: "closedMaterializerRefusesTheStreamTest",
    edits: &[(
      "if (s.shutDown) { ...s, value: Refused(MaterializerShutDown) }",
      "if (s.shutDown) { ...s, island: Created, value: Open }",
    )],
    violates: ("closedMaterializerRefuses", "materialize"),
    diverges: "closedMaterializerRefusesTheStreamTest step 2 Materialize.value: \
               expected {\"tag\":\"Open\"}, got {\"tag\":\"Refused\",\"value\":{\"tag\":\"MaterializerShutDown\"}}",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  HeadOption,
  TakeLast,
  WatchTermination,
  Monitor,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Reason {
  AbruptTermination,
  MaterializerShutDown,
}

impl Reason {
  fn of(error: &StreamError) -> Self {
    if error.downcast_ref::<AbruptTerminationError>().is_some() {
      return Self::AbruptTermination;
    }
    assert_eq!(error.downcast_ref(), Some(&MaterializerError::ShutDown), "the spec has no such reason");
    Self::MaterializerShutDown
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Value {
  #[serde(rename = "NoValue")]
  Absent,
  Open,
  Completed,
  Failed(Reason),
  Refused(Reason),
}

impl Value {
  fn of<T>(end: Option<Result<T, StreamError>>) -> Self {
    match end {
      | None => Self::Open,
      | Some(Ok(_)) => Self::Completed,
      | Some(Err(error)) => Self::Failed(Reason::of(&error)),
    }
  }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  shut_down: bool,
  subscribed: bool,
  value: Value,
}

/// Keeps the subscriber that it accepts.
#[derive(Default)]
struct KeptSubscriber(Mutex<Option<Arc<dyn Subscriber<i32>>>>);

impl Publisher<i32> for KeptSubscriber {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    let earlier = self.0.lock().expect("subscriber").replace(subscriber.clone());
    assert!(earlier.is_none(), "an island subscribes once");
    subscriber.on_subscribe(Arc::new(NoopSubscription))
  }
}

/// A sink of integers as a stage of a graph.
struct IntSink<S>(S);

impl<S: SinkStage> GraphStage for IntSink<S> {
  type Shape = Inlet<i32>;
  type Mat = S::Mat;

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
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(in_connections[0], cx)
  }
}

type Look = Box<dyn Fn() -> Value>;

fn run_with<T, S>(source: Source<i32>, sink: S, materializer: &StreamMaterializer) -> Result<Look, StreamError>
where
  T: Clone + Send + 'static,
  S: SinkStage<Mat = SinkValue<T>>,
{
  let value = source.run_with(&Sink::from_graph(GraphFragment::from_stage(IntSink(sink))), materializer)?;
  Ok(Box::new(move || Value::of(value.value())))
}

fn run(operator: Operator, source: Source<i32>, materializer: &StreamMaterializer) -> Result<Look, StreamError> {
  match operator {
    | Operator::HeadOption => run_with(source, HeadOptionSink::<i32>::new(), materializer),
    | Operator::TakeLast => run_with(source, TakeLastSink::<i32>::new(2), materializer),
    | Operator::WatchTermination => {
      let watched = Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()));
      let value = source.via_mat(watched, Keep::right).to(Sink::ignore()).run(materializer)?;
      Ok(Box::new(move || Value::of(value.value())))
    },
    | Operator::Monitor => {
      let monitored = Flow::from_graph(GraphFlow::from_flow_stage(MonitorFlow::<i32>::new()));
      let value = source.via_mat(monitored, Keep::right).to(Sink::ignore()).run(materializer)?;
      Ok(Box::new(move || match value.state() {
        | FlowMonitorState::Initialized => Value::Open,
        | FlowMonitorState::Finished => Value::Completed,
        | FlowMonitorState::Failed(error) => Value::Failed(Reason::of(&error)),
        | FlowMonitorState::Received(element) => panic!("nobody sent {element}"),
      }))
    },
  }
}

/// A system whose stream actors run on the threads of a dispatcher that is held between two steps.
struct HeldThreads {
  system: ActorSystem,
  gate: GatedExecutor,
  materializer: StreamMaterializer,
}

impl HeldThreads {
  fn start() -> Self {
    let gate = GatedExecutor::new();
    let internal = ChannelBoundary::new().internal_dispatcher_executor_factory().expect("std has threads");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(gate.clone()), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("HeldThreads", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    await_supervisor(&mut system, &materializer);
    let held = Self { system, gate, materializer };
    held.run_actors();
    held
  }

  /// Lets the threads run until the actors have nothing left to do, and holds them again. A run that is
  /// held when all earlier ones have ended is new work.
  fn run_actors(&self) {
    self.gate.release();
    self.gate.hold();
    while self.gate.held_runs() > 0 {
      self.gate.release();
      self.gate.hold();
    }
  }
}

impl Drop for HeldThreads {
  fn drop(&mut self) {
    self.gate.release();
    self.materializer.shutdown();
    drop(self.system.terminate());
    drive_until(&mut self.system, ActorSystem::is_terminated);
  }
}

enum Host {
  ThisThread(RestingSystem),
  Threads(HeldThreads),
}

impl Host {
  const fn materializer(&self) -> &StreamMaterializer {
    match self {
      | Self::ThisThread(resting) => &resting.materializer,
      | Self::Threads(held) => &held.materializer,
    }
  }

  fn run_actors(&mut self) {
    match self {
      | Self::ThisThread(resting) => resting.rest(),
      | Self::Threads(held) => held.run_actors(),
    }
  }
}

struct Raced {
  host: Host,
  publisher: Arc<KeptSubscriber>,
  look: Look,
}

impl Raced {
  fn on(host: Host) -> Self {
    Self { host, publisher: Arc::default(), look: Box::new(|| Value::Absent) }
  }

  fn on_this_thread() -> Self {
    Self::on(Host::ThisThread(RestingSystem::on_this_thread()))
  }

  fn on_threads() -> Self {
    Self::on(Host::Threads(HeldThreads::start()))
  }

  fn subscriber(&self) -> Option<Arc<dyn Subscriber<i32>>> {
    self.publisher.0.lock().expect("subscriber").clone()
  }
}

impl ReplayDriver for Raced {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" | "Idle" => {},
      | "Materialize" => {
        let source = Source::from_publisher(self.publisher.clone());
        self.look = run(pick(step, "operator"), source, self.host.materializer()).unwrap_or_else(|error| {
          let refused = Value::Refused(Reason::of(&error));
          Box::new(move || refused)
        });
        if let (Host::Threads(held), Value::Open) = (&self.host, (self.look)()) {
          assert!(held.gate.held_runs() > 0, "the start of the island waits for its thread");
        }
      },
      | "IslandRuns" => self.host.run_actors(),
      | "PublisherCompletes" => {
        self.subscriber().expect("the island has subscribed").on_complete()?;
        self.host.run_actors();
      },
      | "ShutDown" => self.host.materializer().shutdown(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(Seen {
      shut_down: self.host.materializer().is_shutdown(),
      subscribed: self.subscriber().is_some(),
      value: (self.look)(),
    })
  }
}

impl Driver for Raced {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Raced> for Seen {
  fn from_driver(driver: &Raced) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn materializer_shutdown_race_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Raced::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn materializer_shutdown_race_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Raced::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn materializer_shutdown_race_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Raced::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn materializer_shutdown_race_rejects_the_mutants_on_threads() {
  assert_rejects_mutants(SPEC, MUTANTS, Raced::on_threads);
}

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

//! Real-path `quint-connect` MBT replay of `specs/interface/system_materializer_guardian_contract.qnt`
//! against both manually driven and multi-threaded pooled `ActorSystem`s (#2787).

use std::{
  env,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{ClosedGraph, GraphDsl, GraphStage},
  materializer::{StreamMaterializer, SystemMaterializer, SystemMaterializerId},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/system_materializer_guardian_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("eagerStartupAndDefaultMaterializeTest", 2),
  ("shutdownAdditionalAloneTest", 3),
  ("additionalShutdownIsolatesDefaultTest", 5),
  ("contextBoundStopsWithParentTest", 4),
  ("systemTerminationCascadesToAllMaterializersTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "LazyOnlyMutant",
    run: "eagerStartupAndDefaultMaterializeTest",
    edits: &[("eagerExtensionLoaded' = true,", "eagerExtensionLoaded' = false,")],
    violates: ("inv_eager_loaded", "init"),
    diverges: "eagerStartupAndDefaultMaterializeTest step 0 Init.eagerExtensionLoaded: expected false, got true",
  },
  Mutant {
    name: "SharedShutdownFlagMutant",
    run: "shutdownAdditionalAloneTest",
    edits: &[(
      "lastAction' = ShutdownAdditional,\n    systemAlive' = systemAlive,\n    eagerExtensionLoaded' = eagerExtensionLoaded,\n    defaultAlive' = defaultAlive,",
      "lastAction' = ShutdownAdditional,\n    systemAlive' = systemAlive,\n    eagerExtensionLoaded' = eagerExtensionLoaded,\n    defaultAlive' = false,",
    )],
    violates: ("inv_additional_shutdown_isolates_default", "shutdownAdditional"),
    diverges: "shutdownAdditionalAloneTest step 2 ShutdownAdditional.defaultAlive: expected false, got true",
  },
  Mutant {
    name: "KeepAliveOnParentStopMutant",
    run: "contextBoundStopsWithParentTest",
    edits: &[(
      "additionalAlive' = additionalAlive,\n    parentAlive' = false,\n    contextMatAlive' = false,",
      "additionalAlive' = additionalAlive,\n    parentAlive' = false,\n    contextMatAlive' = contextMatAlive,",
    )],
    violates: ("inv_stopped_parent_stops_context_mat", "stopParentActor"),
    diverges: "contextBoundStopsWithParentTest step 3 StopParentActor.contextMatAlive: expected true, got false",
  },
  Mutant {
    name: "OrphanedAdditionalOnTerminateMutant",
    run: "systemTerminationCascadesToAllMaterializersTest",
    edits: &[(
      "defaultAlive' = false,\n    additionalAlive' = 0,",
      "defaultAlive' = false,\n    additionalAlive' = additionalAlive,",
    )],
    violates: ("inv_terminated_system_stops_all", "terminateSystem"),
    diverges:
      "systemTerminationCascadesToAllMaterializersTest step 3 TerminateSystem.additionalAlive: expected 1, got 0",
  },
];

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|s| s.parse::<f64>().ok()).unwrap_or(1.0);
  duration.mul_f64(factor.max(1.0))
}

fn wait_until(cond: impl Fn() -> bool, msg: &str) {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  while !cond() && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(2)));
  }
  assert!(cond(), "timed out waiting for: {msg}");
}

struct KeepGoingStage {
  started: Arc<AtomicBool>,
}

impl GraphStage for KeepGoingStage {
  type Shape = ();
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, _stage: usize) -> Self::Shape {}

  fn create_logic_and_materialized_value(
    &self,
    _ins: Vec<usize>,
    _outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), Vec::new());
    let started = self.started.clone();
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      started.store(true, Ordering::Release);
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}

fn build_keep_going_graph() -> (ClosedGraph<NotUsed>, Arc<AtomicBool>) {
  let started = Arc::new(AtomicBool::new(false));
  let mut dsl = GraphDsl::new();
  dsl.add(KeepGoingStage { started: started.clone() });
  (dsl.build_closed().expect("closed graph"), started)
}

struct CreateContextMaterializer;

struct ParentActor {
  slot: Arc<Mutex<Option<StreamMaterializer>>>,
}

impl Actor for ParentActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<CreateContextMaterializer>().is_some() {
      let mat =
        StreamMaterializer::from_context_with_attributes(context, Attributes::none()).map_err(ActorError::custom)?;
      *self.slot.lock().expect("slot") = Some(mat);
    }
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GuardianState {
  system_alive: bool,
  eager_extension_loaded: bool,
  default_alive: bool,
  additional_alive: i64,
  parent_alive: bool,
  context_mat_alive: bool,
  graphs_materialized: i64,
  last_graph_accepted: bool,
}

struct GuardianHarness {
  pooled: bool,
  system: ActorSystem,
  sys_mat: Arc<SystemMaterializer>,
  eager_loaded: bool,
  additional: Vec<StreamMaterializer>,
  parent: ActorRef,
  context_slot: Arc<Mutex<Option<StreamMaterializer>>>,
  graphs_materialized: i64,
  last_graph_accepted: bool,
}

impl GuardianHarness {
  fn new(pooled: bool) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let mut system = if pooled {
      let disp = Dispatchers::with_defaults()
        .with_executor(
          DEFAULT_DISPATCHER_ID,
          boundary.default_dispatcher_executor_factory().unwrap(),
          Throughput::new(5),
        )
        .with_executor(
          INTERNAL_DISPATCHER_ID,
          boundary.internal_dispatcher_executor_factory().unwrap(),
          Throughput::new(5),
        );
      let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
      ActorSystem::with_setup("SystemMaterializerMbtPooled", boundary, setup)
    } else {
      ActorSystem::new("SystemMaterializerMbtManual", boundary)
    };
    let eager_loaded = system.has_extension(&SystemMaterializerId);
    let sys_mat = SystemMaterializer::get(&system);
    let context_slot: Arc<Mutex<Option<StreamMaterializer>>> = Arc::new(Mutex::new(None));
    let slot_for_parent = context_slot.clone();
    let parent = system.actor_of(Props::new(move || ParentActor { slot: slot_for_parent.clone() }));
    if !pooled {
      system.run_until_idle();
    }
    Self {
      pooled,
      system,
      sys_mat,
      eager_loaded,
      additional: Vec::new(),
      parent,
      context_slot,
      graphs_materialized: 0,
      last_graph_accepted: true,
    }
  }

  fn settle(&mut self, cond: impl Fn() -> bool, msg: &str) {
    if self.pooled {
      wait_until(cond, msg);
    } else {
      self.system.run_until_idle();
      assert!(cond(), "{msg}");
    }
  }

  fn create_additional(&mut self) {
    let mat = self.sys_mat.create_additional_system_materializer().expect("additional materializer");
    let sup_path = mat.supervisor().expect("wired supervisor").actor_ref().path().to_string();
    assert!(
      sup_path.contains("/system/Materializers/StreamSupervisor-"),
      "additional supervisor must live under /system/Materializers, got {sup_path}"
    );
    self.additional.push(mat);
    if !self.pooled {
      self.system.run_until_idle();
    }
  }

  fn create_context_mat(&mut self) {
    self.parent.tell(CreateContextMaterializer, self.parent.no_sender());
    let slot = self.context_slot.clone();
    self.settle(|| slot.lock().expect("slot").is_some(), "context materializer created");
  }

  fn materialize_on_default(&mut self) {
    let (graph, started) = build_keep_going_graph();
    self.sys_mat.materializer().materialize_graph(&graph).expect("materialize on default");
    self.settle(|| started.load(Ordering::Acquire), "default graph started");
    self.graphs_materialized += 1;
    self.last_graph_accepted = true;
  }

  fn materialize_on_additional(&mut self) {
    let (graph, started) = build_keep_going_graph();
    let mat = self.additional.iter().find(|m| !m.is_shutdown()).expect("live additional materializer");
    mat.materialize_graph(&graph).expect("materialize on additional");
    self.settle(|| started.load(Ordering::Acquire), "additional graph started");
    self.graphs_materialized += 1;
    self.last_graph_accepted = true;
  }

  fn materialize_on_context(&mut self) {
    let (graph, started) = build_keep_going_graph();
    let guard = self.context_slot.lock().expect("slot");
    let mat = guard.as_ref().expect("context materializer");
    mat.materialize_graph(&graph).expect("materialize on context");
    drop(guard);
    self.settle(|| started.load(Ordering::Acquire), "context graph started");
    self.graphs_materialized += 1;
    self.last_graph_accepted = true;
  }

  fn shutdown_additional(&mut self) {
    let idx = self.additional.iter().position(|m| !m.is_shutdown()).expect("live additional");
    self.additional[idx].shutdown();
    let sup_ref = self.additional[idx].supervisor().expect("supervisor").actor_ref().clone();
    self.settle(|| sup_ref.is_terminated(), "additional supervisor stopped");
  }

  fn stop_parent_actor(&mut self) {
    self.system.stop(&self.parent);
    let parent = self.parent.clone();
    let slot = self.context_slot.clone();
    self.settle(
      || parent.is_terminated() && slot.lock().expect("slot").as_ref().is_none_or(StreamMaterializer::is_shutdown),
      "parent and context materializer stopped",
    );
  }

  fn terminate_system(&mut self) {
    if self.pooled {
      self.system.terminate();
      wait_until(
        || {
          self.system.is_terminated()
            && self.sys_mat.materializer().is_shutdown()
            && self.additional.iter().all(StreamMaterializer::is_shutdown)
            && self.parent.is_terminated()
            && self.context_slot.lock().expect("slot").as_ref().is_none_or(StreamMaterializer::is_shutdown)
        },
        "pooled system and all materializers terminated",
      );
    } else {
      drop(self.system.terminate_and_run());
    }
  }

  fn materialize_after_terminate(&mut self) {
    let (graph, _started) = build_keep_going_graph();
    let result = self.sys_mat.materializer().materialize_graph(&graph);
    self.last_graph_accepted = result.is_ok();
  }

  fn observe(&self) -> GuardianState {
    let additional_alive = self.additional.iter().filter(|m| !m.is_shutdown()).count() as i64;
    let context_mat_alive = self.context_slot.lock().expect("slot").as_ref().is_some_and(|m| !m.is_shutdown());
    GuardianState {
      system_alive: !self.system.is_terminated(),
      eager_extension_loaded: self.eager_loaded,
      default_alive: !self.sys_mat.materializer().is_shutdown(),
      additional_alive,
      parent_alive: !self.parent.is_terminated(),
      context_mat_alive,
      graphs_materialized: self.graphs_materialized,
      last_graph_accepted: self.last_graph_accepted,
    }
  }
}

struct GuardianDriver {
  pooled: bool,
  harness: Option<GuardianHarness>,
}

impl GuardianDriver {
  fn manual() -> Self {
    Self { pooled: false, harness: None }
  }

  fn pooled() -> Self {
    Self { pooled: true, harness: None }
  }
}

impl ReplayDriver for GuardianDriver {
  type State = GuardianState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.harness = Some(GuardianHarness::new(self.pooled)),
      | "CreateAdditional" => self.harness.as_mut().expect("initialized").create_additional(),
      | "CreateContextMat" => self.harness.as_mut().expect("initialized").create_context_mat(),
      | "MaterializeOnDefault" => self.harness.as_mut().expect("initialized").materialize_on_default(),
      | "MaterializeOnAdditional" => self.harness.as_mut().expect("initialized").materialize_on_additional(),
      | "MaterializeOnContext" => self.harness.as_mut().expect("initialized").materialize_on_context(),
      | "ShutdownAdditional" => self.harness.as_mut().expect("initialized").shutdown_additional(),
      | "StopParentActor" => self.harness.as_mut().expect("initialized").stop_parent_actor(),
      | "TerminateSystem" => self.harness.as_mut().expect("initialized").terminate_system(),
      | "MaterializeAfterSystemTerminate" => self.harness.as_mut().expect("initialized").materialize_after_terminate(),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.harness.as_ref().expect("initialized").observe())
  }
}

impl State<GuardianDriver> for GuardianState {
  fn from_driver(driver: &GuardianDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for GuardianDriver {
  type State = GuardianState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn system_materializer_guardian_replays_all_runs() {
  replay_mbt(SPEC, RUNS, GuardianDriver::manual);
  replay_mbt(SPEC, RUNS, GuardianDriver::pooled);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn system_materializer_guardian_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, GuardianDriver::manual);
}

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

//! Replays `specs/interface/stream_sub_fusing_boundary_contract.qnt` on hosted
//! `ActorGraphInterpreter` actors (#2788). Every value comes from what the stages of a real stream
//! saw, or from what the actor reports after a turn.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute, NameAttribute, SyncProcessingLimitAttribute},
  graph_ops::{GraphDsl, GraphFragment},
  interpreter::GraphInterpreter,
  materializer::{StreamMaterializer, SubFusingActorMaterializer},
  stage::StageLogic,
  stage_actor::StreamSupervisor,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  boundary_stages::{command, Command, CommandedSink, CommandedSource, Shared},
  hosted_island::HostedIsland,
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant},
  started_supervisor::await_supervisor,
  step_executor::StepExecutor,
};

const SPEC: &str = "specs/interface/stream_sub_fusing_boundary_contract.qnt";
const ACTOR_LIMIT: u32 = 24;
const WORK: usize = 20;
const WIDE_LIMIT: u32 = 1000;
const SOURCE: &str = "stream-test.source-dispatcher";
const SINK: &str = "stream-test.sink-dispatcher";

/// The ids of the shells, in the order in which they started.
type Starts = Arc<Mutex<Vec<usize>>>;

const RUNS: &[(&str, usize)] = &[
  ("turnBudgetTest", 4),
  ("callInsideTurnTest", 2),
  ("nestedShellTest", 2),
  ("endedRootTest", 2),
  ("startOrderTest", 2),
  ("idleShellsTest", 2),
  ("boundaryBatchesTest", 7),
  ("cancelledBoundaryTest", 5),
  ("lowLimitTest", 2),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "MissingShellLimitCapMutant",
    run: "turnBudgetTest",
    edits: &[("val firstA = minInt(minInt(ACTOR_LIMIT, WORK), SHELL_LIMIT)", "val firstA = minInt(ACTOR_LIMIT, WORK)")],
    violates: ("shellCapped", "offerWork"),
    diverges: "turnBudgetTest step 1 OfferWork.firstBatch: expected 20, got 16",
  },
  Mutant {
    name: "SameActorCallbackTakesATurnMutant",
    run: "callInsideTurnTest",
    edits: &[("insideTurns' = 1,", "insideTurns' = 2,")],
    violates: ("insideNeedsNoTurn", "callInsideTurn"),
    diverges: "callInsideTurnTest step 1 CallInsideTurn.insideTurns: expected 2, got 1",
  },
  Mutant {
    name: "StoppedHostStartsNestedShellMutant",
    run: "endedRootTest",
    edits: &[("val startedInPostStop = 1", "val startedInPostStop = 2")],
    violates: ("endedRootStartsNoMore", "endRootAtStart"),
    diverges: "endedRootTest step 1 EndRootAtStart.endedRootStarted: expected 3, got 2",
  },
  Mutant {
    name: "OldestShellStartsFirstMutant",
    run: "startOrderTest",
    edits: &[("val newShells = [2].concat(afterFirst)", "val newShells = afterFirst.concat([2])")],
    violates: ("newestShellStartsFirst", "fuseTwo"),
    diverges: "startOrderTest step 1 FuseTwo.startOrder: expected [1,2], got [2,1]",
  },
  Mutant {
    name: "IdleShellCostsAnEventMutant",
    run: "idleShellsTest",
    edits: &[("val idleEvents = 0", "val idleEvents = 2")],
    violates: ("idleShellsCostNothing", "registerIdle"),
    diverges: "idleShellsTest step 1 RegisterIdle.idleQuota: expected 22, got 24",
  },
  Mutant {
    name: "FlushSendsOneElementMutant",
    run: "boundaryBatchesTest",
    edits: &[("val carried = three", "val carried = minInt(three, 1)")],
    violates: ("elementsConserved", "emitThree"),
    diverges: "boundaryBatchesTest step 2 Receive.delivered: expected 1, got 3",
  },
  Mutant {
    name: "CancelledBoundarySendsMutant",
    run: "cancelledBoundaryTest",
    edits: &[("val three = if (boundaryCancelled) 0 else 3", "val three = 3")],
    violates: ("cancelledCarriesNothing", "emitThree"),
    diverges: "cancelledBoundaryTest step 4 EmitThree.sent: expected 4, got 1",
  },
  Mutant {
    name: "EventLostWhileResumePendingMutant",
    run: "lowLimitTest",
    edits: &[("val arrived = 3", "val arrived = 1")],
    violates: ("lowLimitLosesNothing", "floodLowLimit"),
    diverges: "lowLimitTest step 1 FloodLowLimit.lowDelivered: expected 1, got 3",
  },
];

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct IslandState {
  first_batch: usize,
  ran_this_turn: usize,
  resume_pending: bool,
  pending_a: usize,
  pending_b: usize,
  inside_turns: usize,
  nested_started: usize,
  ended_root_started: usize,
  start_order: Vec<usize>,
  idle_quota: u32,
  sent: u32,
  delivered: usize,
  boundary_cancelled: bool,
  low_sent: u32,
  low_delivered: usize,
}

/// A stream of two islands, hosted by a `StreamMaterializer`, each on a dispatcher of its own.
struct HostedBoundary {
  system: ActorSystem,
  _materializer: StreamMaterializer,
  source: StepExecutor,
  sink: StepExecutor,
  shared: Shared,
}

impl HostedBoundary {
  fn start(sync_processing_limit: u32, eager: bool) -> Self {
    let (source, sink, shared) = (StepExecutor::default(), StepExecutor::default(), Shared::default());
    let system = StepExecutor::system("HostedBoundary", &[(SOURCE, &source), (SINK, &sink)]);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let limit = Attributes::from_attribute(SyncProcessingLimitAttribute::new(sync_processing_limit));
    let on_sink = limit.and(&Attributes::from_attribute(DispatcherAttribute::new(SINK)));
    let materializer = StreamMaterializer::from_attributes(on_sink).with_supervisor(&supervisor);
    let mut graph = GraphDsl::new();
    let island = GraphFragment::from_stage(CommandedSource(shared.clone()))
      .async_boundary()
      .add_attributes(Attributes::from_attribute(DispatcherAttribute::new(SOURCE)));
    let (outlet, value) = island.add_to(&mut graph).expect("source island");
    graph.discard(value).expect("discard the source value");
    let inlet = graph.add(CommandedSink { shared: shared.clone(), eager });
    graph.connect(outlet, inlet).expect("cross-island edge");
    materializer.materialize_graph(&graph.build_closed().expect("closed graph")).expect("materialize");
    let mut hosted = Self { system, _materializer: materializer, source, sink, shared };
    StepExecutor::await_runs(&mut hosted.system, &[&hosted.source, &hosted.sink]);
    hosted.settle();
    hosted
  }

  /// Runs both islands until neither has a message left.
  fn settle(&mut self) {
    self.system.run_until_idle();
    while self.source.step() || self.sink.step() {
      self.system.run_until_idle();
    }
  }

  /// Emits in one turn of the source. The sink's messages stay in its mailbox.
  fn emit(&mut self, count: usize) {
    command(&self.shared, Command::Emit(count));
    self.source.settle(&mut self.system);
  }

  fn sent(&self) -> u32 {
    self.shared.lock().unwrap().sent
  }

  fn cancelled(&self) -> bool {
    self.shared.lock().unwrap().cancelled
  }

  fn delivered(&self) -> usize {
    self.shared.lock().unwrap().delivered.len()
  }
}

impl Drop for HostedBoundary {
  fn drop(&mut self) {
    StepExecutor::end(&mut self.system, &[&self.source, &self.sink]);
  }
}

/// Hosts a root that fuses `fused` and then goes on or ends. Returns whether the island stopped by
/// itself. The materializer that the root got then shuts the stream down.
fn run_root(started: &Starts, fused: Vec<GraphInterpreter>, goes_on: bool) -> bool {
  let mut system = ActorSystem::new("NestedShells", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  await_supervisor(&mut system, &materializer);
  let host = Arc::new(Mutex::new(None));
  let root = shell(0, started, fused, goes_on, Some(Arc::clone(&host)));
  let island = materializer.materialize_interpreter(root, None).expect("materialize");
  system.run_until_idle();
  let stopped = island.is_terminated();
  let host = host.lock().unwrap().take().expect("the root started");
  assert_eq!(host.host_actor().is_some(), goes_on, "a stopped island hosts nothing");
  assert!(host.supervisor().is_some_and(|own| own.actor_ref().path() == supervisor.actor_ref().path()));
  assert!(!host.is_shutdown());
  host.shutdown();
  system.run_until_idle();
  assert!(host.is_shutdown() && materializer.is_shutdown() && island.is_terminated());
  stopped
}

/// A shell of one stage that records its `id` when it starts, fuses `fused`, and goes on or ends.
fn shell(
  id: usize,
  started: &Starts,
  fused: Vec<GraphInterpreter>,
  goes_on: bool,
  report: Option<Arc<Mutex<Option<SubFusingActorMaterializer>>>>,
) -> GraphInterpreter {
  let mut stage = StageLogic::new(vec![], vec![]);
  let started = Arc::clone(started);
  stage.set_pre_start(move |cx| {
    started.lock().unwrap().push(id);
    let host = cx.sub_fusing_materializer().expect("a hosted stage has a sub-fusing materializer");
    for interpreter in fused {
      let nested =
        host.with_name_prefix("nested").with_attributes(Attributes::from_attribute(NameAttribute::new("fused")));
      assert_eq!(nested.default_attributes().name_lifted().as_deref(), Some("fused"));
      let actor = nested.materialize_interpreter(interpreter, None)?;
      assert_eq!(Some(actor.path()), host.host_actor().as_ref().map(|own| own.path()), "the same actor hosts it");
    }
    if let Some(report) = report {
      *report.lock().unwrap() = Some(host.clone());
    }
    if goes_on {
      cx.set_keep_going(true);
    } else {
      cx.complete_stage();
    }
    Ok(())
  });
  GraphInterpreter::new(vec![stage], vec![])
}

/// Counts the starts of a root, the shell it fuses, and the shell which that one fuses and ends.
fn start_nested_shells(root_goes_on: bool) -> usize {
  let started = Starts::default();
  let nested = shell(1, &started, vec![shell(2, &started, vec![], false, None)], false, None);
  let stopped = run_root(&started, vec![nested], root_goes_on);
  assert_eq!(stopped, !root_goes_on, "the island stops exactly when its root ended at the start");
  let count = started.lock().unwrap().len();
  count
}

/// The order in which the shells 1 and 2, registered in this order by a running root, started.
fn start_two_shells() -> Vec<usize> {
  let started = Starts::default();
  let fused = vec![shell(1, &started, vec![], false, None), shell(2, &started, vec![], false, None)];
  assert!(!run_root(&started, fused, true), "the root keeps the island alive");
  let order = started.lock().unwrap()[1..].to_vec();
  order
}

struct Harness {
  shells: HostedIsland,
  wide: HostedBoundary,
  low: HostedBoundary,
  seen: IslandState,
}

impl Harness {
  fn new() -> Self {
    Self {
      shells: HostedIsland::start(ACTOR_LIMIT, 2, 1),
      wide: HostedBoundary::start(WIDE_LIMIT, true),
      low: HostedBoundary::start(1, true),
      seen: IslandState::default(),
    }
  }

  fn record_turn(&mut self) {
    let ran = self.shells.step_working_turn();
    assert_eq!(self.shells.turn().current_limit, ACTOR_LIMIT - ran.len() as u32, "each callback takes one event");
    self.seen.first_batch = ran.iter().take_while(|worker| **worker == 0).count();
    self.seen.ran_this_turn = ran.len();
  }

  fn apply(&mut self, action: &str) -> IslandState {
    match action {
      | "Init" => *self = Self::new(),
      | "OfferWork" => {
        self.shells.send(0, WORK, false);
        self.shells.send(1, WORK, false);
        self.record_turn();
      },
      | "HandleResume" => self.record_turn(),
      | "CallInsideTurn" => {
        self.shells.send(0, 1, true);
        self.record_turn();
        self.seen.inside_turns = 1;
        while self.shells.pending(0) > 0 {
          assert!(!self.shells.step_working_turn().is_empty(), "the inner callback runs");
          self.seen.inside_turns += 1;
        }
      },
      | "FuseNested" => self.seen.nested_started = start_nested_shells(true),
      | "EndRootAtStart" => self.seen.ended_root_started = start_nested_shells(false),
      | "RegisterIdle" => self.seen.idle_quota = HostedIsland::start(ACTOR_LIMIT, 3, 1).turn().current_limit,
      | "FuseTwo" => self.seen.start_order = start_two_shells(),
      | "EmitOne" => self.wide.emit(1),
      | "EmitThree" => self.wide.emit(3),
      | "Receive" => assert!(self.wide.sink.step(), "a batch waits in the sink's mailbox"),
      | "CancelBoundary" => {
        command(&self.wide.shared, Command::Cancel);
        self.wide.settle();
      },
      | "FloodLowLimit" => {
        (0..3).for_each(|_| self.low.emit(1));
        self.low.settle();
      },
      | other => panic!("unexpected action {other}"),
    }
    self.observe()
  }

  fn observe(&self) -> IslandState {
    IslandState {
      resume_pending: self.shells.turn().resume_pending,
      pending_a: self.shells.pending(0),
      pending_b: self.shells.pending(1),
      sent: self.wide.sent(),
      delivered: self.wide.delivered(),
      boundary_cancelled: self.wide.cancelled(),
      low_sent: self.low.sent(),
      low_delivered: self.low.delivered(),
      ..self.seen.clone()
    }
  }
}

#[derive(Default)]
struct IslandDriver {
  harness: Option<Harness>,
  observed: Option<IslandState>,
}

impl ReplayDriver for IslandDriver {
  type State = IslandState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let harness = self.harness.get_or_insert_with(Harness::new);
    self.observed = Some(harness.apply(step.action_taken()));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observed.clone().expect("state observed after every step"))
  }
}

impl State<IslandDriver> for IslandState {
  fn from_driver(driver: &IslandDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for IslandDriver {
  type State = IslandState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// The values of the spec's runs, so that the hosted path is also checked without the quint CLI.
#[test]
fn hosted_islands_end_each_run_as_the_contract_says() {
  let mut harness = Harness::new();
  let zero = IslandState::default();
  let offered = IslandState {
    first_batch: 16,
    ran_this_turn: 24,
    resume_pending: true,
    pending_a: 4,
    pending_b: 12,
    ..zero.clone()
  };
  assert_eq!(harness.apply("OfferWork"), offered);
  assert_eq!(harness.apply("HandleResume"), IslandState { first_batch: 4, ran_this_turn: 16, ..zero.clone() });
  let inside = IslandState { first_batch: 2, ran_this_turn: 2, inside_turns: 1, ..zero.clone() };
  assert_eq!(harness.apply("CallInsideTurn"), inside);
  harness.shells.send(0, WORK, false);
  harness.shells.stop();
  assert_eq!(harness.shells.pending(0), 0, "a stopped island drops its callbacks");

  assert_eq!(harness.apply("Init"), zero);
  assert_eq!(harness.apply("FuseNested").nested_started, 3);
  assert_eq!(harness.apply("EndRootAtStart").ended_root_started, 2, "postStop starts one shell and no more");
  assert_eq!(harness.apply("FuseTwo").start_order, [2, 1], "the newest shell starts first");
  assert_eq!(harness.apply("RegisterIdle").idle_quota, ACTOR_LIMIT, "a shell without an event costs nothing");
  let crossed = |harness: &mut Harness, action: &str| {
    let state = harness.apply(action);
    (state.sent, state.delivered)
  };
  assert_eq!(crossed(&mut harness, "EmitThree"), (3, 0));
  assert_eq!(crossed(&mut harness, "Receive"), (3, 3), "one message carries the batch");
  assert_eq!(crossed(&mut harness, "EmitOne"), (4, 3));
  assert_eq!(crossed(&mut harness, "EmitOne"), (5, 3));
  assert_eq!(crossed(&mut harness, "Receive"), (5, 4));
  assert_eq!(crossed(&mut harness, "Receive"), (5, 5));
  assert!(harness.apply("CancelBoundary").boundary_cancelled);
  assert_eq!(crossed(&mut harness, "EmitThree"), (5, 5), "a cancelled boundary sends nothing");
  let flooded = harness.apply("FloodLowLimit");
  assert_eq!((flooded.low_sent, flooded.low_delivered), (3, 3), "an event that meets a pending Resume arrives");
}

#[test]
fn failed_source_island_drops_what_the_sink_did_not_pull() {
  let mut boundary = HostedBoundary::start(WIDE_LIMIT, false);
  boundary.emit(3);
  command(&boundary.shared, Command::Pull);
  boundary.settle();
  assert_eq!(boundary.shared.lock().unwrap().delivered, [100]);
  command(&boundary.shared, Command::Fail);
  boundary.settle();
  assert!(boundary.shared.lock().unwrap().failed);
  assert_eq!(boundary.delivered(), 1);
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn stream_sub_fusing_boundary_replays_all_runs() {
  replay_mbt(SPEC, RUNS, IslandDriver::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn stream_sub_fusing_boundary_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, IslandDriver::default);
}

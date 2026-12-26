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

//! Replays Quint island wiring, short-circuit scheduling, termination, and detachment.

extern crate fraktor_actor;

mod quint_replays {
  #[allow(dead_code, reason = "the replay targets share the helpers and this one uses only a part of them")]
  mod boundary_stages;
  mod drive;
  #[allow(dead_code, reason = "the replay targets share the helpers and this one uses only a part of them")]
  mod hosted_island;
  mod step_executor;

  pub(super) use boundary_stages::{command, Command, CommandedSink, CommandedSource, Shared};
  pub(super) use hosted_island::HostedIsland;
}

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use core::cell::Cell;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::SendBox,
  error::AbruptTerminationError,
  fusing::{ActorGraphInterpreter, DetacherLogic, GraphInterpreterShell},
  graph_ops::{GraphDsl, GraphFragment, IslandGraph},
  materializer::StreamMaterializer,
  shape::{InletId, OutletId},
  stage::MaterializationEnv,
  traversal::{IslandTracking, Traversal},
};
use fraktor_stream_kernel_domain::traversal::WireLocality;
use quint_replays::{command, Command, CommandedSink, CommandedSource, HostedIsland, Shared};
use serde::Deserialize;
use support::{load, mismatch};

const LIMIT: u32 = 2;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  EnterIsland,
  ExitIsland,
  WireInSlot,
  WireOutSameIsland,
  WireOutCrossIsland,
  StartIslandActor,
  RegisterSubShell,
  FinishShellReg,
  CompleteShell,
  EnqueueAndProcessShortCircuit,
  HandleResume,
  ReceiveAndDrainBatch,
  DeliverFromBatch,
  FailBatchBoundary,
  ProbeFailedBatch,
  ActorPostStop,
  ShutdownMaterializer,
  AttemptMaterializeAfterShutdown,
  DetacherReceiveElem,
  DetacherUpstreamComplete,
  DetacherDownstreamPull,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  global_offset: u32,
  in_child_island: bool,
  parent_skipped: u32,
  parent_local_slots: u32,
  child_base_offset: u32,
  child_local_slots: u32,
  last_wire_fused: bool,
  wired_count: usize,
  island_actor_started: bool,
  active_shells: usize,
  new_shells: usize,
  actor_stopped: bool,
  abrupt_stop: bool,
  aborted_shells: usize,
  current_limit: u32,
  short_circuit_len: usize,
  resume_pending: bool,
  batch_buffered: usize,
  batch_demand: usize,
  batch_failed: bool,
  mat_shutdown: bool,
  mat_rejected: bool,
  detacher_holding: bool,
  detacher_upstream_done: bool,
  detacher_completed: bool,
}

/// Two islands with a real `IslandOutputBoundary` and `IslandInputBoundary` between them.
struct Boundary {
  islands: IslandGraph,
  shared: Shared,
  granted: usize,
}

impl Boundary {
  fn start() -> Self {
    let shared = Shared::default();
    let mut graph = GraphDsl::new();
    let source = GraphFragment::from_stage(CommandedSource(shared.clone())).async_boundary();
    let (source, value) = source.add_to(&mut graph).expect("source island");
    graph.discard(value).expect("discard the source value");
    let sink = CommandedSink { shared: shared.clone(), eager: false };
    let sink = graph.add_with_attributes(sink, Attributes::input_buffer(16, 16).expect("input buffer"));
    graph.connect(source, sink).expect("cross-island edge");
    let graph = graph.build_closed().expect("closed graph");
    let (mut islands, _) = graph.materialize_islands(&MaterializationEnv::empty()).expect("islands");
    islands.init();
    islands.execute(100, 100);
    Self { islands, shared, granted: 0 }
  }

  /// Runs `order` in its stage and returns what the sink received because of it.
  fn run(&mut self, order: Command) -> Vec<u32> {
    let before = self.delivered();
    command(&self.shared, order);
    self.islands.execute(100, 100);
    self.shared.lock().unwrap().delivered[before..].to_vec()
  }

  fn delivered(&self) -> usize {
    self.shared.lock().unwrap().delivered.len()
  }

  fn failed(&self) -> bool {
    self.shared.lock().unwrap().failed
  }

  /// The elements that the source sent and the sink can still receive.
  fn buffered(&self) -> usize {
    if self.failed() {
      return 0;
    }
    let sent = self.shared.lock().unwrap().sent as usize;
    sent - self.delivered()
  }
}

struct Harness {
  tracking: IslandTracking,
  parent_skipped_at_enter: u32,
  actor: Option<ActorGraphInterpreter>,
  hosted: Option<HostedIsland>,
  enqueued: usize,
  boundary: Option<Boundary>,
  materializer: StreamMaterializer,
  mat_rejected: bool,
  detacher: DetacherLogic<u32>,
}

impl Harness {
  fn new() -> Self {
    Self {
      tracking: IslandTracking::new(),
      parent_skipped_at_enter: 0,
      actor: None,
      hosted: None,
      enqueued: 0,
      boundary: None,
      materializer: StreamMaterializer::defaults(),
      mat_rejected: false,
      detacher: DetacherLogic::new(InletId::new(0), OutletId::new(0)),
    }
  }

  fn apply(&mut self, action: Action) -> State {
    match action {
      | Action::Init => *self = Self::new(),
      | Action::EnterIsland => {
        self.parent_skipped_at_enter = self.tracking.current_island().skipped_slots;
        self.tracking.enter_island(1);
      },
      | Action::ExitIsland => {
        self.tracking.exit_island().expect("exit child island");
      },
      | Action::WireInSlot => {
        let next_slot = self.tracking.local_slot_count(self.tracking.current_island().island_id);
        assert_eq!(self.tracking.wire_in().expect("wire inlet"), next_slot);
      },
      | Action::WireOutSameIsland => {
        self.tracking.wire_out(self.tracking.global_offset() - 1).expect("wire latest inlet");
      },
      | Action::WireOutCrossIsland => {
        self.tracking.wire_out(0).expect("wire root inlet from child island");
      },
      | Action::StartIslandActor => {
        self.actor = Some(ActorGraphInterpreter::new("default-disp", LIMIT, GraphInterpreterShell::new(1, "initial")));
        self.hosted = Some(HostedIsland::start(LIMIT, 1, 1));
        self.boundary = Some(Boundary::start());
      },
      | Action::RegisterSubShell => self.actor().register_shell(GraphInterpreterShell::new(2, "subfused")),
      | Action::FinishShellReg => assert!(self.actor().finish_shell_registration()),
      | Action::CompleteShell => assert!(self.actor().complete_oldest_shell()),
      | Action::EnqueueAndProcessShortCircuit => {
        // The steps before `Resume` belong to one actor turn, which nothing outside sees half done.
        // A new actor takes the turn again with one event more, and shows how that turn ends.
        self.enqueued += 1;
        let mut hosted = HostedIsland::start(LIMIT, 1, 1);
        hosted.send(&[0], self.enqueued, 0);
        assert!(!hosted.take_turn().is_empty());
        self.hosted = Some(hosted);
      },
      | Action::HandleResume => {
        let ran = self.hosted.as_mut().expect("hosted island").take_turn();
        assert!(!ran.is_empty(), "Resume continues the queued work");
      },
      | Action::ReceiveAndDrainBatch => {
        assert!(self.boundary().run(Command::Emit(1)).is_empty(), "the sink has not pulled");
        self.boundary().granted += 1;
      },
      | Action::DeliverFromBatch => assert_eq!(self.boundary().run(Command::Pull), [100]),
      | Action::FailBatchBoundary => assert!(self.boundary().run(Command::Fail).is_empty()),
      | Action::ProbeFailedBatch => assert!(self.boundary().run(Command::Pull).is_empty()),
      | Action::ActorPostStop => {
        for shell in self.actor().post_stop() {
          assert!(shell.is_post_stop_invoked());
          assert!(shell.aborted_with().and_then(|error| error.downcast_ref::<AbruptTerminationError>()).is_some());
        }
        self.hosted.as_mut().expect("hosted island").stop();
      },
      | Action::ShutdownMaterializer => self.materializer.shutdown(),
      | Action::AttemptMaterializeAfterShutdown => {
        let error =
          self.materializer.materialize_traversal(&Traversal::empty()).expect_err("a materializer that shut down");
        assert!(error.to_string().contains("shut down"), "{error}");
        self.mat_rejected = true;
      },
      | Action::DetacherReceiveElem => self.detacher.receive_elem(42),
      | Action::DetacherUpstreamComplete => self.detacher.on_upstream_complete_standalone(),
      | Action::DetacherDownstreamPull => assert_eq!(self.detacher.on_downstream_pull_standalone(), Some(42)),
    }
    self.observe()
  }

  fn actor(&mut self) -> &mut ActorGraphInterpreter {
    self.actor.as_mut().expect("island actor has started")
  }

  fn boundary(&mut self) -> &mut Boundary {
    self.boundary.as_mut().expect("the boundary has started")
  }

  fn observe(&self) -> State {
    let actor = self.actor.as_ref();
    let (hosted, boundary) = (self.hosted.as_ref(), self.boundary.as_ref());
    let cursor = self.tracking.current_island();
    let in_child_island = self.tracking.nesting_depth() > 0;
    State {
      global_offset: self.tracking.global_offset(),
      in_child_island,
      parent_skipped: if in_child_island { self.parent_skipped_at_enter } else { cursor.skipped_slots },
      parent_local_slots: self.tracking.local_slot_count(0),
      child_base_offset: cursor.global_base,
      child_local_slots: if in_child_island { self.tracking.local_slot_count(1) } else { 0 },
      last_wire_fused: self.tracking.last_wire_locality() != Some(WireLocality::CrossIslandBoundary),
      wired_count: self.tracking.wired_count(),
      island_actor_started: actor.is_some(),
      active_shells: actor.map_or(0, ActorGraphInterpreter::active_shell_count),
      new_shells: actor.map_or(0, ActorGraphInterpreter::new_shell_count),
      actor_stopped: actor.is_some_and(ActorGraphInterpreter::is_stopped),
      abrupt_stop: actor.is_some_and(ActorGraphInterpreter::is_abrupt_stop),
      aborted_shells: actor.map_or(0, ActorGraphInterpreter::aborted_shell_count),
      current_limit: hosted.map_or(LIMIT, |hosted| hosted.turn().current_limit),
      short_circuit_len: hosted.map_or(0, |hosted| hosted.pending(0)),
      resume_pending: hosted.is_some_and(|hosted| hosted.turn().resume_pending),
      batch_buffered: boundary.map_or(0, Boundary::buffered),
      batch_demand: boundary.map_or(0, |boundary| boundary.granted - boundary.delivered()),
      batch_failed: boundary.is_some_and(Boundary::failed),
      mat_shutdown: self.materializer.is_shutdown(),
      mat_rejected: self.mat_rejected,
      detacher_holding: self.detacher.is_holding(),
      detacher_upstream_done: self.detacher.is_upstream_finished(),
      detacher_completed: self.detacher.is_completed(),
    }
  }
}

#[test]
fn async_island_boundary_runs_replay() {
  for (run, rows) in load(include_str!("async_island_boundary_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn async_island_boundary_rejects_broken_modes() {
  let traces = load(include_str!("async_island_boundary_forget_skipped_slots_traces.json"));
  let rows = &traces["islandNestingAndWiringLocalityTest"];
  let mut harness = Harness::new();
  let diff = mismatch(rows, |action| harness.apply(action)).expect("forgotten skipped slots must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.parent_skipped), (7, Action::ExitIsland, 1));
  assert_eq!(diff.expected, State { parent_skipped: 0, ..diff.actual });
}

#[test]
fn cancelled_sink_cancels_the_source_island() {
  let mut boundary = Boundary::start();
  assert!(boundary.run(Command::Emit(2)).is_empty());
  assert!(boundary.run(Command::Cancel).is_empty(), "the buffered elements are dropped");
  assert!(boundary.shared.lock().unwrap().cancelled && boundary.islands.is_completed());
}

#[test]
fn send_box_transfers_a_non_sync_element() {
  fn assert_send_sync<T: Send + Sync>(_: &T) {}
  let cell_box = SendBox::new(Cell::new(99u32));
  assert_send_sync(&cell_box);
  assert_eq!(cell_box.take().unwrap().get(), 99u32);
}

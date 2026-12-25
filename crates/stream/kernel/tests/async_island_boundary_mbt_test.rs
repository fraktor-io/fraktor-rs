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

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use core::cell::Cell;

use fraktor_stream_kernel::kernel::{
  boundary::SendBox,
  error::AbruptTerminationError,
  fusing::{ActorGraphInterpreter, DetacherLogic, GraphInterpreterShell},
  materializer::StreamMaterializer,
  shape::{InletId, OutletId},
  traversal::{IslandTracking, Traversal},
};
use fraktor_stream_kernel_domain::traversal::WireLocality;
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

struct Harness {
  tracking: IslandTracking,
  parent_skipped_at_enter: u32,
  actor: Option<ActorGraphInterpreter>,
  short_circuit_model_limit: u32,
  short_circuit_model_len: usize,
  short_circuit_model_resume: bool,
  batch_buffered: std::collections::VecDeque<u64>,
  batch_demand: usize,
  batch_failed: bool,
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
      short_circuit_model_limit: LIMIT,
      short_circuit_model_len: 0,
      short_circuit_model_resume: false,
      batch_buffered: std::collections::VecDeque::new(),
      batch_demand: 0,
      batch_failed: false,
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
      },
      | Action::RegisterSubShell => self.actor().register_shell(GraphInterpreterShell::new(2, "subfused")),
      | Action::FinishShellReg => assert!(self.actor().finish_shell_registration()),
      | Action::CompleteShell => assert!(self.actor().complete_oldest_shell()),
      | Action::EnqueueAndProcessShortCircuit => {
        if !self.actor().is_stopped() {
          self.short_circuit_model_len += 1;
          if self.short_circuit_model_limit > 0 {
            self.short_circuit_model_len -= 1;
            self.short_circuit_model_limit -= 1;
          }
          if self.short_circuit_model_limit == 0 && self.short_circuit_model_len > 0 {
            self.short_circuit_model_resume = true;
          }
        }
      },
      | Action::HandleResume => {
        if !self.actor().is_stopped() {
          self.short_circuit_model_resume = false;
          self.short_circuit_model_limit = LIMIT;
          while self.short_circuit_model_limit > 0 && self.short_circuit_model_len > 0 {
            self.short_circuit_model_len -= 1;
            self.short_circuit_model_limit -= 1;
          }
          if self.short_circuit_model_limit == 0 && self.short_circuit_model_len > 0 {
            self.short_circuit_model_resume = true;
          }
        }
      },
      | Action::ReceiveAndDrainBatch => {
        if !self.actor().is_stopped() && !self.batch_failed {
          let element = 100 + self.batch_buffered.len() as u64;
          self.batch_buffered.push_back(element);
          self.batch_demand = self.batch_demand.saturating_add(1);
        }
      },
      | Action::DeliverFromBatch => {
        assert!(!self.actor().is_stopped() && !self.batch_failed && self.batch_demand > 0);
        let elem = self.batch_buffered.pop_front();
        self.batch_demand -= 1;
        assert_eq!(elem, Some(100));
      },
      | Action::FailBatchBoundary => {
        self.batch_failed = true;
        self.batch_buffered.clear();
      },
      | Action::ProbeFailedBatch => {
        assert!(self.batch_failed || self.batch_buffered.is_empty());
      },
      | Action::ActorPostStop => {
        for shell in self.actor().post_stop() {
          assert!(shell.is_post_stop_invoked());
          assert!(shell.aborted_with().and_then(|error| error.downcast_ref::<AbruptTerminationError>()).is_some());
        }
        self.short_circuit_model_len = 0;
        self.short_circuit_model_resume = false;
      },
      | Action::ShutdownMaterializer => self.materializer.shutdown(),
      | Action::AttemptMaterializeAfterShutdown => {
        self.mat_rejected = self.materializer.materialize_traversal(&Traversal::empty()).is_err();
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

  fn observe(&self) -> State {
    let actor = self.actor.as_ref();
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
      current_limit: if actor.is_some() { self.short_circuit_model_limit } else { LIMIT },
      short_circuit_len: if actor.is_some() { self.short_circuit_model_len } else { 0 },
      resume_pending: actor.is_some() && self.short_circuit_model_resume,
      batch_buffered: if actor.is_some() { self.batch_buffered.len() } else { 0 },
      batch_demand: if actor.is_some() { self.batch_demand } else { 0 },
      batch_failed: actor.is_some() && self.batch_failed,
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
fn send_box_transfers_a_non_sync_element() {
  fn assert_send_sync<T: Send + Sync>(_: &T) {}
  let cell_box = SendBox::new(Cell::new(99u32));
  assert_send_sync(&cell_box);
  assert_eq!(cell_box.take().unwrap().get(), 99u32);
}

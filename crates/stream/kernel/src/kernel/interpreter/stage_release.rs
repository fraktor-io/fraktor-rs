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

//! How a [`GraphInterpreter`] lets go of its stages, their inputs and their connections (`afterStageHasRun`,
//! `releaseStage` and `finish`, `GraphInterpreter.scala:381-410,752-823,859-868`).
//!
//! Pekko only clears references there. Here destructors of the user run. Each value is dropped in a
//! [`StreamError::release`] of its own, so that one that panics keeps no other.

use fraktor_stream_domain::interpreter::StagePanicMoment;

use super::graph_interpreter::GraphInterpreter;
use crate::kernel::error::StreamError;

impl GraphInterpreter {
  pub(super) fn after_stage_has_run(&mut self, stage_id: usize) {
    if self.stop_completed_stage(stage_id) {
      self.pending_finalizations = self.pending_finalizations.saturating_sub(1);
    }
    while self.pending_finalizations > 0 {
      self.pending_finalizations = 0;
      for idx in 0..self.initialized_stages {
        self.stop_completed_stage(idx);
      }
    }
    if self.is_completed() {
      self.release_supervisor_abort();
      self.output_boundaries.clear();
      self.sub_fusing_materializer = None;
    }
  }

  /// Stops a running stage without an open port: runs its `postStop`, releases it, and logs the first failure of
  /// that. Returns whether it did.
  fn stop_completed_stage(&mut self, stage_id: usize) -> bool {
    let stage = &mut self.stages[stage_id];
    if !stage.is_started() || stage.is_finalized() || !stage.shutdown_counter().is_completed() {
      return false;
    }
    // Pekko resets the name in `releaseStage` (`:821`). No `postStop` can read it, so it goes before.
    if self.active_stage == Some(stage_id) {
      self.active_stage = None;
    }
    self.running_stages = self.running_stages.saturating_sub(1);
    let mut outcome = stage.finalize();
    self.release_stage_connections(stage_id, &mut outcome);
    StreamError::release_each(&mut outcome, self.async_inputs.discard_stage(stage_id));
    self.log_release(Some(stage_id), outcome);
    true
  }

  /// Detaches a stage from its connections. An element that nobody can grab any more is dropped with them.
  fn release_stage_connections(&mut self, stage_id: usize, outcome: &mut Result<(), StreamError>) {
    let stage = &self.stages[stage_id];
    for &conn_id in stage.in_connections().iter().chain(stage.out_connections()) {
      let connection = &mut self.connections[conn_id];
      StreamError::release(outcome, || connection.release_stage_owner(stage_id));
    }
  }

  /// Drops the queued inputs, outside the lock of the queue, and clears the connections. Every stage has stopped.
  pub(super) fn release_inputs_and_connections(&mut self) {
    self.async_inputs.clear_host();
    for input in self.async_inputs.take_all() {
      let stage = input.stage();
      let mut dropped = Ok(());
      StreamError::release(&mut dropped, || drop(input));
      self.log_release(stage, dropped);
    }
    for conn_id in 0..self.connections.len() {
      let connection = &mut self.connections[conn_id];
      let cleared = connection.clear_all();
      let receiver = connection.snapshot_in_stage();
      self.log_release(receiver, cleared);
    }
  }

  /// Releases an interpreter that is dropped without [`finish`](Self::finish). No `postStop` runs.
  pub(super) fn release_unfinished(&mut self) {
    for stage_id in 0..self.stages.len() {
      let mut released = Ok(());
      self.stages[stage_id].release_resources(&mut released);
      self.log_release(Some(stage_id), released);
    }
    self.release_inputs_and_connections();
  }

  /// Logs the failure of the end of `stage`, a destructor that panicked included.
  pub(super) fn log_release(&self, stage: Option<usize>, released: Result<(), StreamError>) {
    if let Err(error) = released {
      if let Some(stage_id) = stage {
        self.log_failure(StagePanicMoment::PostStop, stage_id, &error);
      }
      StreamError::run_cleanup(move || error);
    }
  }
}

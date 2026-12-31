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

//! Snapshot of a `GraphInterpreter` (`GraphInterpreter.scala:944-984`).

use alloc::{string::String, vec::Vec};

use fraktor_stream_domain::port::PortPhase;

use super::{Connection, ConnectionSnapshotState};
use crate::kernel::stage::StageLogic;

/// Read-only diagnostic snapshot of stages and connections in a
/// [`GraphInterpreter`](super::GraphInterpreter).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningInterpreterSnapshot {
  /// Stage labels (`"<completed>"` once a stage has been finalized/released).
  pub stage_labels: Vec<String>,
  /// Per-connection endpoint labels `(in_label, out_label)` and state.
  pub connections: Vec<(String, String, ConnectionSnapshotState)>,
  /// Count of stages still running.
  pub running_stages: usize,
  /// Whether unprocessed events remain in the interpreter.
  pub is_suspended: bool,
}

impl RunningInterpreterSnapshot {
  /// Describes the stages and connections of an interpreter that has events waiting if `is_suspended`.
  pub(super) fn of(stages: &[StageLogic], connections: &[Connection], is_suspended: bool) -> Self {
    let stage_labels: Vec<String> = stages
      .iter()
      .map(|stage| if stage.is_finalized() { String::from("<completed>") } else { String::from(stage.label()) })
      .collect();
    let label_for = |opt_id: Option<usize>| -> String {
      opt_id.and_then(|id| stage_labels.get(id)).cloned().unwrap_or_else(|| String::from("<completed>"))
    };
    let connections = connections
      .iter()
      .map(|conn| {
        let ps = conn.port_state();
        let state = if ps.in_closed || ps.out_closed {
          ConnectionSnapshotState::Closed
        } else if matches!(ps.phase, PortPhase::InReady | PortPhase::Pushing) {
          ConnectionSnapshotState::ShouldPull
        } else {
          ConnectionSnapshotState::ShouldPush
        };
        (label_for(conn.snapshot_in_stage()), label_for(conn.snapshot_out_stage()), state)
      })
      .collect();
    let running_stages = stages.iter().filter(|s| !s.is_finalized()).count();
    Self { stage_labels, connections, running_stages, is_suspended }
  }
}

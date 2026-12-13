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

use super::ConnectionSnapshotState;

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

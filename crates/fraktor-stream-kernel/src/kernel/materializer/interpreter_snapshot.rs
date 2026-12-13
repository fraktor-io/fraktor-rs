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

//! Interpreter snapshot (`MaterializerState.scala:110-152`).

use alloc::vec::Vec;

use super::LogicSnapshot;
use crate::kernel::interpreter::ConnectionSnapshotState;

/// Snapshot of a single interpreter shell (`Uninitialized` or `Running`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterpreterSnapshot {
  /// Shell has been registered but not yet initialized.
  Uninitialized {
    /// Logics queued for initialization.
    logics: Vec<LogicSnapshot>,
  },
  /// Shell is currently running with live logics and connections.
  Running {
    /// All stage logics (including stopped ones).
    logics: Vec<LogicSnapshot>,
    /// Snapshot of each internal connection state.
    connections: Vec<ConnectionSnapshotState>,
    /// Logics that have already stopped.
    stopped_logics: Vec<LogicSnapshot>,
  },
}

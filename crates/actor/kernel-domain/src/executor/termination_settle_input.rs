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

//! Input snapshot for deciding how system termination settles (#1224, #2179).

/// Snapshot of system lifecycle flags consulted by [`TerminationSettleDecision`](super::TerminationSettleDecision).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct TerminationSettleInput {
  /// Number of actor runs currently executing across all threads.
  pub active_runs: usize,
  /// Whether termination callbacks are currently being driven.
  pub driving_callbacks: bool,
  /// Whether a terminator is already driving `advance_end` or fatal shutdown.
  pub is_terminating: bool,
  /// Whether fatal shutdown has been requested.
  pub fatal_shutdown_requested: bool,
  /// Whether end stages have completed and the system is ready to finish.
  pub finish_ready: bool,
  /// Whether immediate termination has been requested.
  pub end_requested: bool,
  /// Whether termination has been reserved until the manual queue empties.
  pub reserved: bool,
  /// Whether the manual queue is currently empty.
  pub manual_empty: bool,
}

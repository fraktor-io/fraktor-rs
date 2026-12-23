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

//! Terminal error outcomes reported by the Tokio persistence driver and task supervisor.

use std::{error::Error, fmt};

/// Reason an asynchronous Tokio persistence operation stopped before producing a store result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TokioDriverError {
  /// The configured deadline expired before the operation completed.
  TimedOut,
  /// Cooperative driver shutdown was triggered before or while awaiting completion.
  Shutdown,
  /// The supervised operation was explicitly cancelled before completion.
  Cancelled,
  /// The spawned persistence task panicked while resolving or awaiting the plugin future.
  Panicked,
  /// The Tokio runtime stopped before the operation completed. The result of a write is unknown.
  RuntimeStopped,
}

impl fmt::Display for TokioDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::TimedOut => f.write_str("Tokio persistence driver timed out"),
      | Self::Shutdown => f.write_str("Tokio persistence driver interrupted by shutdown"),
      | Self::Cancelled => f.write_str("Tokio persistence task was cancelled"),
      | Self::Panicked => f.write_str("Tokio persistence task panicked"),
      | Self::RuntimeStopped => f.write_str("Tokio runtime stopped, the result of the persistence task is unknown"),
    }
  }
}

impl Error for TokioDriverError {}

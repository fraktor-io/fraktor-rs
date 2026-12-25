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

//! Error outcomes reported when synchronous future driving is interrupted.

use std::{error::Error, fmt};

/// Reason a [`super::SyncDriver`] stopped waiting for a pending persistence operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DriverError {
  /// The configured deadline expired before the operation completed.
  TimedOut,
  /// Cooperative shutdown was triggered before or while waiting for completion.
  Shutdown,
  /// The supervised plugin panicked while polling the operation.
  Panicked,
}

impl fmt::Display for DriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::TimedOut => f.write_str("synchronous persistence driver timed out"),
      | Self::Shutdown => f.write_str("synchronous persistence driver interrupted by shutdown"),
      | Self::Panicked => f.write_str("synchronous persistence plugin panicked"),
    }
  }
}

impl Error for DriverError {}

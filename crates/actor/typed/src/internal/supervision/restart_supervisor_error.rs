// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure of a restart supervisor itself.

use core::{error::Error, fmt};

/// Why a restart supervisor fails without a failure of the behavior that it supervises.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestartSupervisorError {
  /// The supervisor got its own `ScheduledRestart` while no restart was in progress
  /// (`Supervision.scala:237-238`).
  UnexpectedScheduledRestart,
}

impl fmt::Display for RestartSupervisorError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::UnexpectedScheduledRestart => f.write_str("Unexpected ScheduledRestart when restart not in progress"),
    }
  }
}

impl Error for RestartSupervisorError {}

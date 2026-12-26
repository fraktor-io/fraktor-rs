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

//! The failures of the replay filter of a journal (`ReplayFilter.scala:42,100,119,147`).

use alloc::string::String;
use core::{error::Error, fmt};

/// Why the replay filter cannot be created or ends a replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayFilterError {
  /// A filter was asked for although the settings turn it off (`ReplayFilter.scala:42`).
  ModeDisabled,
  /// The filter found an event of an overlapping writer in the mode that fails the replay
  /// (`ReplayFilter.scala:100,119,147`).
  InvalidEvent {
    /// What is wrong with the event.
    issue: String,
  },
}

impl fmt::Display for ReplayFilterError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ModeDisabled => f.write_str("mode must not be Disabled"),
      | Self::InvalidEvent { issue } => f.write_str(issue),
    }
  }
}

impl Error for ReplayFilterError {}

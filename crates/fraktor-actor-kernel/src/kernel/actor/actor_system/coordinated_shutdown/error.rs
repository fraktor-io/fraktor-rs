// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The error the task registry of a coordinated shutdown reports.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

/// A request the coordinated shutdown rejects.
///
/// Mirrors the `IllegalArgumentException` that `require` throws in
/// `addTask` and `addCancellableTask`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:564-571`,
/// `:605-612`) and that `timeout` throws (`:795-800`), and the
/// `NoSuchElementException` that `run` raises when it reaches a phase that is
/// only named as a dependency (`:722`).
use core::error;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoordinatedShutdownError {
  /// A task was added to a phase that is neither defined nor named as a
  /// dependency.
  UnknownTaskPhase {
    /// The phase the task named.
    phase: String,
    /// The phases that are defined or named as a dependency.
    known_phases: Vec<String>,
  },
  /// A task was added with an empty name.
  EmptyTaskName,
  /// The timeout of a phase that is not defined was asked for.
  UnknownPhase {
    /// The phase that was asked for.
    phase: String,
  },
  /// The run reached a phase that is only named as a dependency, which has
  /// no settings.
  UndefinedPhase {
    /// The phase the run reached.
    phase: String,
  },
}

impl fmt::Display for CoordinatedShutdownError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::UnknownTaskPhase { phase, known_phases } => write!(
        formatter,
        "requirement failed: Unknown phase [{phase}], known phases [{}]. All phases (along with their optional \
         dependencies) must be defined in configuration",
        known_phases.join(", ")
      ),
      | Self::EmptyTaskName => formatter.write_str(
        "requirement failed: Set a task name when adding tasks to the Coordinated Shutdown. Try to use unique, \
         self-explanatory names.",
      ),
      | Self::UnknownPhase { phase } => {
        write!(formatter, "Unknown phase [{phase}]. All phases must be defined in configuration")
      },
      | Self::UndefinedPhase { phase } => write!(formatter, "key not found: {phase}"),
    }
  }
}

impl error::Error for CoordinatedShutdownError {}

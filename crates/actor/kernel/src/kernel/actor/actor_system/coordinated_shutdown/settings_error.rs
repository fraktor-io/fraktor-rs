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

//! The error the validation of the coordinated shutdown settings reports.

use alloc::string::String;
use core::fmt;

use crate::kernel::actor::error::ConfigurationException;

/// The reason a [`CoordinatedShutdownConfig`](super::CoordinatedShutdownConfig)
/// was rejected.
///
/// The original rejects the two cases with two exceptions, and so does the
/// port.
use core::error;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoordinatedShutdownSettingsError {
  /// The combination of values is not supported.
  ///
  /// Mirrors the `ConfigurationException` `ActorSystem.Settings` throws
  /// for `run-by-actor-system-terminate=on` with
  /// `terminate-actor-system=off`
  /// (`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:473-480`).
  Configuration(ConfigurationException),
  /// A phase depends transitively on itself.
  ///
  /// Mirrors the `IllegalArgumentException` `topologicalSort` throws
  /// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:345-349`).
  PhaseCycle {
    /// The phase found on the cycle.
    phase: String,
  },
}

impl fmt::Display for CoordinatedShutdownSettingsError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Configuration(error) => fmt::Display::fmt(error, formatter),
      | Self::PhaseCycle { phase } => write!(
        formatter,
        "Cycle detected in graph of phases. It must be a DAG. phase [{phase}] depends transitively on itself."
      ),
    }
  }
}

impl error::Error for CoordinatedShutdownSettingsError {
  fn source(&self) -> Option<&(dyn error::Error + 'static)> {
    match self {
      | Self::Configuration(error) => Some(error),
      | Self::PhaseCycle { .. } => None,
    }
  }
}

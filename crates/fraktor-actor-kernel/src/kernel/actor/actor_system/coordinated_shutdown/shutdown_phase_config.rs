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

//! The input of one phase of a coordinated shutdown.

use alloc::{collections::BTreeSet, string::String};
use core::time::Duration;

/// The input of one entry of `pekko.coordinated-shutdown.phases`.
///
/// Mirrors a phase block of `reference.conf`
/// (`actor/src/main/resources/reference.conf:1367-1450`). A value left as
/// `None` takes the default `phasesFromConfig` falls back to
/// (`CoordinatedShutdown.scala:310-331`): the `default_phase_timeout` of the
/// configuration, `recover = true`, and `enabled = true`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShutdownPhaseConfig {
  /// The phases that must complete before this one starts (`depends-on`).
  pub depends_on: BTreeSet<String>,
  /// How long the tasks of this phase may run (`timeout`).
  pub timeout: Option<Duration>,
  /// Whether a failure or timeout of a task continues the shutdown
  /// (`recover`).
  pub recover: Option<bool>,
  /// Whether the tasks of this phase run (`enabled`).
  pub enabled: Option<bool>,
}

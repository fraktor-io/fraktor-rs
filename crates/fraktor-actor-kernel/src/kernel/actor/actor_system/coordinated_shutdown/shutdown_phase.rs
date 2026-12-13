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

//! A validated phase of a coordinated shutdown.

use alloc::{collections::BTreeSet, string::String};
use core::time::Duration;

/// A phase of a coordinated shutdown with its defaults applied.
///
/// Mirrors `CoordinatedShutdown.Phase`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:301-305`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShutdownPhase {
  depends_on: BTreeSet<String>,
  timeout: Duration,
  recover: bool,
  enabled: bool,
}

impl ShutdownPhase {
  pub(crate) const fn new(depends_on: BTreeSet<String>, timeout: Duration, recover: bool, enabled: bool) -> Self {
    Self { depends_on, timeout, recover, enabled }
  }

  /// Returns the phases that must complete before this one starts.
  pub const fn depends_on(&self) -> &BTreeSet<String> {
    &self.depends_on
  }

  /// Returns how long the tasks of this phase may run.
  pub const fn timeout(&self) -> Duration {
    self.timeout
  }

  /// Returns whether a failure or timeout of a task continues the shutdown.
  pub const fn recover(&self) -> bool {
    self.recover
  }

  /// Returns whether the tasks of this phase run.
  pub const fn enabled(&self) -> bool {
    self.enabled
  }
}

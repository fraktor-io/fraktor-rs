// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The setup that runs a system on a boundary its caller made.

use alloc::string::String;
use core::fmt;

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::setup::{ActorSystemSetup, Setup};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::runtime_setup::{PreparedBoundary, RuntimeSource};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};

#[cfg(test)]
#[path = "boundary_runtime_setup_test.rs"]
mod tests;

/// Runs one actor system on a [`ShardBoundary`] that the caller made, such as
/// one for a platform of its own.
///
/// A boundary belongs to one system, so this setup starts one system. Its clones
/// inside a cloned [`ActorSystemSetup`] share the boundary.
pub struct BoundaryRuntimeSetup {
  boundary: LockCell<Option<Arc<dyn ShardBoundary>>>,
}

impl BoundaryRuntimeSetup {
  /// Returns a setup that runs one system on `boundary`.
  #[must_use]
  pub fn new(boundary: Arc<dyn ShardBoundary>) -> Self {
    Self { boundary: LockCell::new(SpinLockFactory.new_lock(), "BoundaryRuntimeSetup::boundary", Some(boundary)) }
  }
}

impl RuntimeSource for BoundaryRuntimeSetup {
  /// Gives the boundary away. The second call returns the error.
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    self.boundary.with(Option::take).map(|boundary| PreparedBoundary::new(boundary, setup)).ok_or_else(|| {
      ConfigurationError::new(String::from(
        "unable to create the actor system: the boundary of its BoundaryRuntimeSetup already belongs to another system",
      ))
    })
  }
}

impl Setup for BoundaryRuntimeSetup {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}

impl fmt::Debug for BoundaryRuntimeSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("BoundaryRuntimeSetup").finish_non_exhaustive()
  }
}

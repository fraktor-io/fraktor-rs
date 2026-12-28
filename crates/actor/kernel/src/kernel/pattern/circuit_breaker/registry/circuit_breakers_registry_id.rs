// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The ID of the circuit breaker registry extension.

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::{ExtensionError, ExtensionId};
use crate::kernel::pattern::circuit_breaker::registry::CircuitBreakersRegistry;

/// The extension ID of the per-system [`CircuitBreakersRegistry`].
#[derive(Clone, Copy, Debug, Default)]
pub struct CircuitBreakersRegistryId;

impl ExtensionId for CircuitBreakersRegistryId {
  type Ext = CircuitBreakersRegistry;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    Ok(CircuitBreakersRegistry::new(system))
  }
}

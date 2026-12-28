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

//! The identified circuit breakers of one actor system.

use alloc::collections::btree_map::Entry;
use alloc::collections::BTreeMap;
use alloc::string::{String, ToString};

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::{Extension, ExtensionError};
use crate::kernel::actor::scheduler::{Scheduler, TaskExecutor};
use crate::kernel::pattern::circuit_breaker::{config::CircuitBreakersConfig, CircuitBreaker};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};

/// The extension that owns one circuit breaker per ID for its actor system.
///
/// Mirrors Pekko's `CircuitBreakersRegistry.scala:65-100`. The normal entry
/// point is [`CircuitBreaker::lookup`](CircuitBreaker::lookup).
pub struct CircuitBreakersRegistry {
  breakers: LockCell<BTreeMap<String, CircuitBreaker>>,
  config: CircuitBreakersConfig,
  scheduler: Arc<dyn Scheduler>,
  executor: Arc<dyn TaskExecutor>,
}

impl Extension for CircuitBreakersRegistry {}

impl CircuitBreakersRegistry {
  pub(crate) fn new(system: &ActorSystem) -> Self {
    Self {
      breakers: LockCell::new(SpinLockFactory.new_lock(), "CircuitBreakersRegistry::breakers", BTreeMap::new()),
      config: system.setup().get::<CircuitBreakersConfig>().cloned().unwrap_or_default(),
      scheduler: system.scheduler(),
      executor: system.execution_context(),
    }
  }

  pub(crate) fn breaker(&self, id: &str, system: &ActorSystem) -> Result<CircuitBreaker, ExtensionError> {
    if let Some(breaker) = self.breakers.with(|breakers| breakers.get(id).cloned()) {
      return Ok(breaker);
    }

    let clock = system.scheduler_clock().ok_or_else(|| {
      ExtensionError::new("MissingMonotonicClock", "identified circuit breakers require a monotonic clock")
    })?;
    let (settings, allowlist) =
      self.config.resolve(id).map_err(|error| ExtensionError::new("CircuitBreakerSettingsError", error.to_string()))?;
    let candidate =
      CircuitBreaker::configured(self.scheduler.clone(), self.executor.clone(), settings, clock, allowlist);
    let (breaker, unused) = self.breakers.with(|breakers| match breakers.entry(id.into()) {
      | Entry::Occupied(entry) => (entry.get().clone(), Some(candidate)),
      | Entry::Vacant(entry) => (entry.insert(candidate).clone(), None),
    });
    drop(unused);
    Ok(breaker)
  }
}

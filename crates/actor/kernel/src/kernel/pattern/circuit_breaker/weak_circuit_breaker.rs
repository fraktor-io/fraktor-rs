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

//! A handle that names one circuit breaker without keeping it alive.

use crate::kernel::pattern::circuit_breaker::{CircuitBreaker, CircuitBreakerShared};
use crate::kernel::sync::Weak;

/// A handle that names one circuit breaker without keeping it alive.
///
/// Pekko has no counterpart: a Pekko `CircuitBreaker` is left to the garbage
/// collector, so a listener may hold the breaker it is registered on. A
/// [`CircuitBreaker`] keeps its listeners for as long as it lives, so a
/// listener that holds a clone of the breaker keeps it alive in a cycle that
/// is never freed. The listener holds this handle instead and upgrades it
/// when it calls back into the breaker.
///
/// [`upgrade`](Self::upgrade) answers a breaker while some [`CircuitBreaker`]
/// clone of it still exists, or while a call made through it still runs.
#[derive(Clone)]
pub struct WeakCircuitBreaker {
  shared: Weak<CircuitBreakerShared>,
}

impl WeakCircuitBreaker {
  pub(crate) const fn new(shared: Weak<CircuitBreakerShared>) -> Self {
    Self { shared }
  }

  /// Returns the breaker while some [`CircuitBreaker`] clone of it still exists.
  #[must_use]
  pub fn upgrade(&self) -> Option<CircuitBreaker> {
    self.shared.upgrade().map(CircuitBreaker::from_shared)
  }
}

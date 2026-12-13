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

//! The state transitions of a circuit breaker.

use super::CircuitBreakerPhase;

/// The state machine of `org.apache.pekko.pattern.CircuitBreaker`, without
/// its timers and listeners.
///
/// A call runs through the state it was admitted in: its outcome is applied
/// with [`call_succeeded`](Self::call_succeeded) or
/// [`call_failed`](Self::call_failed) of that state, as Pekko's
/// `State.callThrough` calls `callSucceeds`/`callFails` of its own state
/// (`CircuitBreaker.scala:804-857`). A transition enters its target only while
/// the breaker is still in its source, as Pekko's `transition` does with the
/// compare-and-set of `swapState` (`CircuitBreaker.scala:651-655`). Each
/// method that can move the breaker returns the state it entered, so that the
/// caller runs that state's entry effects and listeners.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct CircuitBreakerMachine {
  max_failures: u32,
  phase: CircuitBreakerPhase,
  failure_count: u32,
  probe_available: bool,
}

impl CircuitBreakerMachine {
  /// Creates a closed breaker that trips after `max_failures` failures.
  #[must_use]
  pub const fn new(max_failures: u32) -> Self {
    Self { max_failures, phase: CircuitBreakerPhase::Closed, failure_count: 0, probe_available: true }
  }

  /// Returns the number of failures that trips the breaker.
  #[must_use]
  pub const fn max_failures(&self) -> u32 {
    self.max_failures
  }

  /// Returns the current state.
  #[must_use]
  pub const fn phase(&self) -> CircuitBreakerPhase {
    self.phase
  }

  /// Returns the failure count of the closed state (Pekko's
  /// `currentFailureCount`, `CircuitBreaker.scala:643`). Tripping keeps it;
  /// entering the closed state sets it to 0.
  #[must_use]
  pub const fn failure_count(&self) -> u32 {
    self.failure_count
  }

  /// Returns whether the half-open state still lets its probe call through.
  #[must_use]
  pub const fn probe_available(&self) -> bool {
    self.probe_available
  }

  /// Returns whether the failure `count` trips a breaker that allows
  /// `max_failures` (`incrementAndGet() == maxFailures`,
  /// `CircuitBreaker.scala:935`).
  #[must_use]
  pub const fn trips_at(count: u32, max_failures: u32) -> bool {
    count == max_failures
  }

  /// Decides whether a call made now runs. The closed state admits every
  /// call, the half-open state admits one probe and takes it
  /// (`compareAndSet(true, false)`, `CircuitBreaker.scala:966-974`), and the
  /// open state admits none. An admitted call runs through the current
  /// [`phase`](Self::phase).
  pub fn admit(&mut self) -> bool {
    match self.phase {
      | CircuitBreakerPhase::Closed => true,
      | CircuitBreakerPhase::HalfOpen => {
        if self.probe_available {
          self.probe_available = false;
          true
        } else {
          false
        }
      },
      | CircuitBreakerPhase::Open => false,
    }
  }

  /// Applies a success of a call admitted in `origin` and returns the state
  /// it entered, if any.
  pub fn call_succeeded(&mut self, origin: CircuitBreakerPhase) -> Option<CircuitBreakerPhase> {
    match origin {
      | CircuitBreakerPhase::Closed => {
        self.failure_count = 0;
        None
      },
      | CircuitBreakerPhase::HalfOpen => self.transition(CircuitBreakerPhase::HalfOpen, CircuitBreakerPhase::Closed),
      | CircuitBreakerPhase::Open => None,
    }
  }

  /// Applies a failure of a call admitted in `origin` and returns the state
  /// it entered, if any.
  pub fn call_failed(&mut self, origin: CircuitBreakerPhase) -> Option<CircuitBreakerPhase> {
    match origin {
      | CircuitBreakerPhase::Closed => {
        self.failure_count = self.failure_count.saturating_add(1);
        if Self::trips_at(self.failure_count, self.max_failures) {
          self.transition(CircuitBreakerPhase::Closed, CircuitBreakerPhase::Open)
        } else {
          None
        }
      },
      | CircuitBreakerPhase::HalfOpen => self.transition(CircuitBreakerPhase::HalfOpen, CircuitBreakerPhase::Open),
      | CircuitBreakerPhase::Open => None,
    }
  }

  /// Applies the reset timer of the open state (`attemptReset`,
  /// `CircuitBreaker.scala:725`) and returns the state it entered, if any.
  pub fn reset_timeout_elapsed(&mut self) -> Option<CircuitBreakerPhase> {
    self.transition(CircuitBreakerPhase::Open, CircuitBreakerPhase::HalfOpen)
  }

  fn transition(&mut self, from: CircuitBreakerPhase, target: CircuitBreakerPhase) -> Option<CircuitBreakerPhase> {
    if self.phase == from {
      self.enter(target);
      Some(target)
    } else {
      None
    }
  }

  fn enter(&mut self, target: CircuitBreakerPhase) {
    self.phase = target;
    match target {
      | CircuitBreakerPhase::Closed => self.failure_count = 0,
      | CircuitBreakerPhase::HalfOpen => self.probe_available = true,
      | CircuitBreakerPhase::Open => {},
    }
  }
}

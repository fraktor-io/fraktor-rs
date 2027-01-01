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

//! What kept a circuit breaker from finishing a step.

use core::error::Error;
use core::fmt;
use core::time::Duration;

use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::supervision::ActorError;

/// Why a circuit breaker could not hand over all the work of a step.
///
/// The step itself stands: a breaker that could not notify its listeners is in
/// its new state. Pekko throws the exception of the executor or of the scheduler
/// out of `State.enter` and the notification loops
/// (`CircuitBreaker.scala:674-723`, `:786-795`, `:897-900`), and so out of
/// `fail()`, `succeed()` or the call that an open breaker refuses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CircuitBreakerRefusal {
  /// The executor did not take a listener, and the listeners behind it were not
  /// handed over. The value is the failure of the executor. One that has no
  /// thread for the listener may still run it.
  Listener(ActorError),
  /// The scheduler did not take the reset timer, so the breaker stays open and
  /// no listener was notified.
  ResetTimer(ScheduleError),
  /// The reset timeout after this one is beyond the range of Pekko's
  /// `FiniteDuration`. The reset timer runs, and no listener was notified.
  ResetTimeout(Duration),
}

impl CircuitBreakerRefusal {
  /// Returns the failure of the executor or of the scheduler by itself, as
  /// Pekko throws it.
  #[must_use]
  pub fn into_cause(self) -> ActorError {
    match self {
      | Self::Listener(cause) => cause,
      | Self::ResetTimer(cause) => cause.into(),
      | Self::ResetTimeout(_) => self.into(),
    }
  }
}

impl fmt::Display for CircuitBreakerRefusal {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Listener(cause) => fmt::Display::fmt(cause, formatter),
      | Self::ResetTimer(cause) => fmt::Display::fmt(cause, formatter),
      | Self::ResetTimeout(current) => write!(
        formatter,
        "circuit breaker could not back off its reset timeout of {current:?}: the next one is too large a duration"
      ),
    }
  }
}

impl Error for CircuitBreakerRefusal {}

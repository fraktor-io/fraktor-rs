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

//! Pure event-chasing budget (`GraphInterpreter.scala:241,502,870-882`).

/// Bounded counter for event chasing per dequeued event (`min(ChaseLimit, eventsRemaining)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChaseBudget {
  /// Effective cap (`ChaseLimit`, 16 normally or 0 in fuzzing mode).
  pub limit: u32,
  /// Remaining chase steps allowed in the current dispatch (`remaining <= limit`).
  pub remaining: u32,
}

impl ChaseBudget {
  /// Initializes chase budget as `min(chase_limit, events_remaining)`
  /// (`GraphInterpreter.scala:502`).
  #[must_use]
  pub const fn new(chase_limit: u32, events_remaining: u32) -> Self {
    let remaining = if chase_limit <= events_remaining { chase_limit } else { events_remaining };
    Self { limit: chase_limit, remaining }
  }

  /// Attempts to consume one chase step (`GraphInterpreter.scala:871-880`).
  #[must_use]
  pub const fn try_consume(self) -> Option<Self> {
    if self.remaining > 0 {
      Some(Self { limit: self.limit, remaining: self.remaining - 1 })
    } else {
      None
    }
  }

  /// Aborts chasing by zeroing `remaining` (`GraphInterpreter.scala:475,573`).
  #[must_use]
  pub const fn abort(self) -> Self {
    Self { limit: self.limit, remaining: 0 }
  }
}

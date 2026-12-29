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

//! Who finishes an actor system that its owner drops (#3601).

use super::{SystemDropInput, SystemRunner};

/// Who finishes an actor system that its owner drops while it runs.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SystemDropDecision {
  /// The caller waits until the threads of the dispatchers have finished it, as
  /// `close` of Pekko does (`ActorSystem.scala:1137-1141`).
  WaitForPool,
  /// The caller returns at once, and what runs the system finishes it.
  HandOver,
  /// Nothing else goes on running the system, so it ends on the caller.
  DriveHere {
    /// Whether the caller waits for what others still do, up to the limit of
    /// `close`. Otherwise it does only what needs no wait.
    waits: bool,
  },
}

impl SystemDropDecision {
  /// Decides who finishes the system.
  ///
  /// A caller waits only where it may, and never for work that goes on only after
  /// it returns. It hands the system over only to something that goes on running
  /// it.
  #[must_use]
  pub const fn decide(input: SystemDropInput) -> Self {
    let waits = input.caller_may_block && !input.inside_own_work;
    match input.runner {
      | SystemRunner::Caller => Self::DriveHere { waits },
      | SystemRunner::Pool if waits => Self::WaitForPool,
      | SystemRunner::Pool | SystemRunner::Host => Self::HandOver,
    }
  }
}

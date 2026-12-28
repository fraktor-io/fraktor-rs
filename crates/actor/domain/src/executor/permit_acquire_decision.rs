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

//! Pure decision for acquiring a system's execution permit (#1630).

/// Outcome of deciding how a caller acquires a system's execution permit.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PermitAcquireDecision {
  /// The caller's context already holds this system's permit further out on
  /// its call stack and reuses it.
  Reuse,
  /// The permit is currently free and is taken immediately.
  Take,
  /// The system has waiters and W1 allows this caller to wait for hand-over.
  Wait,
  /// The permit is busy and W1 forbids waiting, but this is a pooled ticket
  /// that can be parked until the permit is released (#1630).
  Defer,
  /// The permit cannot be acquired or deferred and the call is refused.
  Refuse,
}

impl PermitAcquireDecision {
  /// Decides how to acquire a system's execution permit from the caller and
  /// permit state.
  ///
  /// - `same_context_holds`: whether the caller's execution context already holds this system's
  ///   permit.
  /// - `permit_free`: whether the permit is currently unheld.
  /// - `system_waits`: whether the system has a waiting permit (`DispatcherPrerequisites`).
  /// - `caller_can_wait`: whether W1 permits the caller to wait (named context holding no waiting
  ///   permit).
  /// - `may_defer`: whether the caller is a pooled ticket that may park instead of panicking when
  ///   W1 forbids waiting.
  #[must_use]
  pub const fn decide(
    same_context_holds: bool,
    permit_free: bool,
    system_waits: bool,
    caller_can_wait: bool,
    may_defer: bool,
  ) -> Self {
    if same_context_holds {
      Self::Reuse
    } else if permit_free {
      Self::Take
    } else if system_waits {
      if caller_can_wait {
        Self::Wait
      } else if may_defer {
        Self::Defer
      } else {
        Self::Refuse
      }
    } else {
      Self::Refuse
    }
  }
}

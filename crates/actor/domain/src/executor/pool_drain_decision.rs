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

//! Pure decision for a caller that waits for the end of a system whose work
//! other contexts run as well (#2242, #2480).

use super::PoolDrainInput;

/// Action chosen by a caller that waits for the end of the system, after it
/// has looked at what is left.
///
/// Mirrors `decidePoolDrain` in `crates/actor/kernel/specs/impl/pool_drain_idle_impl.qnt`
/// and `decide` in `crates/actor/kernel/specs/impl/system_end_waits_impl.qnt`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolDrainDecision {
  /// Work waits that the caller runs by itself; drive the system.
  DrainQueued,
  /// Only other contexts can move the end on; sleep without holding the
  /// system permit until one of them has done so, and look again.
  WaitForWorkers,
  /// Something has ended since the last drive, or a call that unwound left
  /// something behind; drive the system again before declaring it idle.
  Redrive,
  /// No context moves the end on any more, or the caller itself holds it up;
  /// return.
  Idle,
}

impl PoolDrainDecision {
  /// Decides what a caller that waits for the end of the system does next.
  ///
  /// What an unwound call has left is taken up also by a caller inside its own
  /// work, because the next call into the system does that by itself. Such a
  /// caller never waits: the work it is inside goes on only after it returns.
  /// While another context holds the end, the caller does not drive it either,
  /// so it never looks for work over and over (#2486).
  #[must_use]
  pub const fn decide(input: PoolDrainInput) -> Self {
    if input.work_waits {
      Self::DrainQueued
    } else if input.end_left {
      Self::Redrive
    } else if input.inside_own_work {
      Self::Idle
    } else if input.live_work > 0 || input.in_flight_workers > 0 || input.deferred_completions > 0 || input.end_held {
      Self::WaitForWorkers
    } else if input.end_due || input.completed_since_drive {
      Self::Redrive
    } else {
      Self::Idle
    }
  }
}

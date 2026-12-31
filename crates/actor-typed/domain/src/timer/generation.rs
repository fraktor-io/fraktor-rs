// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pure generation counter for real-system typed timers.

/// Monotonic generation counter for an actor's timers.
///
/// Mirrors `crates/actor-typed/kernel/specs/interface/actor_timers_real_system_contract.qnt`
/// (`nextGeneration` starting at `1`, incremented by `1` on each `start`).
/// Generation `0` denotes an inactive timer slot, so every allocated generation
/// is strictly positive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerGeneration {
  next: u64,
}

impl TimerGeneration {
  /// Creates a counter whose first allocated generation is `1`.
  #[must_use]
  pub fn initial() -> Self {
    Self { next: 1 }
  }

  /// Allocates the next generation and returns `(allocated, updated)`.
  ///
  /// Returns `None` if the counter is invalid (`0`) or would overflow `u64::MAX`.
  #[must_use]
  pub fn allocate(self) -> Option<(u64, Self)> {
    let allocated = self.next;
    if allocated == 0 {
      return None;
    }
    match allocated.checked_add(1) {
      | Some(next) => Some((allocated, Self { next })),
      | None => None,
    }
  }
}

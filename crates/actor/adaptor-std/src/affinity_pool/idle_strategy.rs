// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Worker backoff/idle strategy for [`AffinityPoolExecutor`](super::AffinityPoolExecutor).

use std::{
  hint,
  sync::atomic::{AtomicBool, Ordering},
  thread,
  time::Duration,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum IdlePhase {
  Initial,
  Spinning,
  Yielding,
  Parking,
}

/// Three-stage backoff strategy (`Spinning` -> `Yielding` -> `Parking`) scaled
/// by `idle-cpu-level` (`1..=10`), mirroring `AffinityPool.IdleStrategy`
/// (`AffinityPool.scala:58-100`).
pub(super) struct IdleStrategy {
  max_spins: u64,
  max_yields: u64,
  min_park_period_ns: u64,
  max_park_period_ns: u64,
  phase: IdlePhase,
  turns: u64,
  park_period_ns: u64,
}

impl IdleStrategy {
  /// Builds an idle strategy for `idle_cpu_level` (`1..=10`).
  pub(super) const fn new(idle_cpu_level: u8) -> Self {
    let level = idle_cpu_level as u64;
    let max_spins = 1100 * level - 1000;
    let max_yields = 5 * level;
    let max_park_us = 250 - ((80 * (level - 1)) / 3);
    Self {
      max_spins,
      max_yields,
      min_park_period_ns: 1,
      max_park_period_ns: max_park_us * 1_000,
      phase: IdlePhase::Initial,
      turns: 0,
      park_period_ns: 0,
    }
  }

  /// Advances one backoff step and updates `idling` when transitioning out of
  /// `Initial`.
  pub(super) fn idle(&mut self, idling: &AtomicBool) {
    match self.phase {
      | IdlePhase::Initial => {
        idling.store(true, Ordering::Release);
        self.transition_to(IdlePhase::Spinning);
      },
      | IdlePhase::Spinning => {
        hint::spin_loop();
        self.turns += 1;
        if self.turns > self.max_spins {
          self.transition_to(IdlePhase::Yielding);
        }
      },
      | IdlePhase::Yielding => {
        self.turns += 1;
        if self.turns > self.max_yields {
          self.park_period_ns = self.min_park_period_ns;
          self.transition_to(IdlePhase::Parking);
        } else {
          thread::yield_now();
        }
      },
      | IdlePhase::Parking => {
        thread::park_timeout(Duration::from_nanos(self.park_period_ns));
        self.park_period_ns = (self.park_period_ns << 1).min(self.max_park_period_ns);
      },
    }
  }

  /// Resets the strategy to `Initial` after executing a task.
  pub(super) fn reset(&mut self, idling: &AtomicBool) {
    idling.store(false, Ordering::Release);
    self.transition_to(IdlePhase::Initial);
  }

  const fn transition_to(&mut self, next: IdlePhase) {
    self.phase = next;
    self.turns = 0;
  }
}

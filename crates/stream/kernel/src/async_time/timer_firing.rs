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

//! A timer firing taken from the registry and not yet delivered (`Scheduled(key, id)`).

use super::{ScheduledTimer, TimerKey};

/// A timer that came due and is on its way to its stage, like the `Scheduled` message
/// Pekko's scheduler sends to a `TimerGraphStageLogic`.
///
/// Deliver it with [`StageTimerRegistry::deliver`](super::StageTimerRegistry::deliver);
/// it runs `onTimer` only if its generation is still the active one then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimerFiring {
  timer: ScheduledTimer,
}

impl TimerFiring {
  pub(crate) const fn new(timer: ScheduledTimer) -> Self {
    Self { timer }
  }

  pub(crate) const fn timer(self) -> ScheduledTimer {
    self.timer
  }

  /// Returns the stage the firing is for.
  #[must_use]
  pub const fn stage_id(self) -> usize {
    self.timer.stage_id
  }

  /// Returns the key of the timer.
  #[must_use]
  pub const fn key(self) -> TimerKey {
    self.timer.key
  }

  /// Returns the generation the timer was scheduled under.
  #[must_use]
  pub const fn generation(self) -> u64 {
    self.timer.generation
  }
}

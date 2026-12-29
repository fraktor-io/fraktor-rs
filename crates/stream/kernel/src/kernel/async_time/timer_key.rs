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

//! Key of a stage timer (`TimerGraphStageLogic`'s `timerKey: Any`).

/// Names one timer of a stage; scheduling a key again replaces its active timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerKey(u32);

impl TimerKey {
  /// The key the built-in timed operators use (`Timers.GraphStageLogicTimer`).
  pub const STAGE: Self = Self(0);

  /// Creates a key from `id`.
  #[must_use]
  pub const fn new(id: u32) -> Self {
    Self(id)
  }

  /// Returns the id of the key.
  #[must_use]
  pub const fn id(self) -> u32 {
    self.0
  }
}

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

/// A finished pruning (`PruningState.scala:35-39`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PruningPerformed {
  obsolete_time: i64,
}

impl PruningPerformed {
  /// A finished pruning whose marker can go at `obsolete_time`, in milliseconds since the Unix epoch.
  #[must_use]
  pub const fn new(obsolete_time: i64) -> Self {
    Self { obsolete_time }
  }

  /// When the marker can go.
  #[must_use]
  pub const fn obsolete_time(self) -> i64 {
    self.obsolete_time
  }

  /// Whether the marker can go now (`PruningState.scala:36`).
  #[must_use]
  pub const fn is_obsolete(self, now: i64) -> bool {
    self.obsolete_time <= now
  }

  /// Keeps the later time, and answers whether `self` changed (`PruningState.scala:50`).
  pub(super) const fn merge(&mut self, that: Self) -> bool {
    let later = self.obsolete_time < that.obsolete_time;
    if later {
      self.obsolete_time = that.obsolete_time;
    }
    later
  }
}

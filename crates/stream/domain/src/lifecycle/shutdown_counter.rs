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

//! Stage shutdown counter with `keepGoing` flag (`GraphInterpreter.scala:60-61,825-858`).

/// Tracks remaining open ports and `keepGoing` for a single `GraphStageLogic`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShutdownCounter {
  /// Number of open connections owned by the stage.
  pub active_ports: u32,
  /// Whether `setKeepGoing(true)` is currently active.
  pub keep_going: bool,
}

impl ShutdownCounter {
  /// Creates a counter with `active_ports` open connections and `keep_going = false`.
  #[must_use]
  pub const fn new(active_ports: u32) -> Self {
    Self { active_ports, keep_going: false }
  }

  /// Returns `true` iff all ports are closed and `keep_going` is false
  /// (`GraphInterpreter.scala:826`).
  #[must_use]
  pub const fn is_completed(self) -> bool {
    self.active_ports == 0 && !self.keep_going
  }

  /// Records one closed connection and returns `(next, should_schedule_finalization)`
  /// (`GraphInterpreter.scala:835-843`).
  #[must_use]
  pub const fn complete_connection(self) -> (Self, bool) {
    if self.active_ports > 0 {
      let next_ports = self.active_ports - 1;
      let next = Self { active_ports: next_ports, keep_going: self.keep_going };
      let trigger = next_ports == 0 && !self.keep_going;
      (next, trigger)
    } else {
      (self, false)
    }
  }

  /// Updates `keep_going` and returns `(next, should_schedule_finalization)`
  /// (`GraphInterpreter.scala:845-857`).
  ///
  /// Only triggers finalization when `keep_going` transitions from `true` to `false` with zero
  /// active ports.
  #[must_use]
  pub const fn set_keep_going(self, enabled: bool) -> (Self, bool) {
    if enabled {
      (Self { keep_going: true, ..self }, false)
    } else if self.keep_going {
      let next = Self { keep_going: false, ..self };
      let trigger = self.active_ports == 0;
      (next, trigger)
    } else {
      (self, false)
    }
  }
}

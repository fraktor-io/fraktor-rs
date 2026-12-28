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

//! Level at which a restart is logged (`logLevel`, `RestartFlow.scala:221-225`).

use crate::actor_interop::LogLevelKind;

/// The level of the first restarts, and the critical one that follows after `critical_after` of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestartLogLevels {
  level: LogLevelKind,
  critical: LogLevelKind,
  critical_after: i32,
}

impl RestartLogLevels {
  /// Creates the levels of `RestartSettings.LogSettings`.
  #[must_use]
  pub const fn new(level: LogLevelKind, critical: LogLevelKind, critical_after: i32) -> Self {
    Self { level, critical, critical_after }
  }

  /// Returns the configured level after `restart_count` restarts, or `least` if that one is more
  /// verbose. `Off` stays `Off`.
  #[must_use]
  pub const fn level_for(self, restart_count: i32, least: LogLevelKind) -> LogLevelKind {
    let level = if restart_count >= self.critical_after { self.critical } else { self.level };
    if matches!(level, LogLevelKind::Off) || Self::verbosity(level) >= Self::verbosity(least) {
      level
    } else {
      least
    }
  }

  /// `Logging.LogLevel.asInt`: a more severe level has a smaller number.
  const fn verbosity(level: LogLevelKind) -> u8 {
    match level {
      | LogLevelKind::Off => 0,
      | LogLevelKind::Error => 1,
      | LogLevelKind::Warning => 2,
      | LogLevelKind::Info => 3,
      | LogLevelKind::Debug => 4,
    }
  }
}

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

//! Pure log level policy for `Log` and `LogWithMarker` (`Ops.scala:1683-1718,1749-1750`).

use super::{LogEventKind, LogLevelKind};

/// Pure per-event log level policy mirroring `Attributes.LogLevels`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogLevelsPolicy {
  /// Level used for pushed elements.
  pub on_element: LogLevelKind,
  /// Level used for upstream completion and downstream cancellation.
  pub on_finish: LogLevelKind,
  /// Level used for upstream failures.
  pub on_failure: LogLevelKind,
}

impl LogLevelsPolicy {
  /// Creates a policy with explicit levels for element, finish, and failure events.
  #[must_use]
  pub const fn new(on_element: LogLevelKind, on_finish: LogLevelKind, on_failure: LogLevelKind) -> Self {
    Self { on_element, on_finish, on_failure }
  }

  /// Returns Pekko's `DefaultLogLevels`: `Debug` on element and finish, `Error` on failure.
  #[must_use]
  pub const fn defaults() -> Self {
    Self { on_element: LogLevelKind::Debug, on_finish: LogLevelKind::Debug, on_failure: LogLevelKind::Error }
  }

  /// Returns `true` when `level` is not [`LogLevelKind::Off`] (`Ops.scala:1718`).
  #[must_use]
  pub const fn is_enabled(level: LogLevelKind) -> bool {
    !matches!(level, LogLevelKind::Off)
  }

  /// Returns the configured level for `kind`.
  #[must_use]
  pub const fn level_for(self, kind: LogEventKind) -> LogLevelKind {
    match kind {
      | LogEventKind::Element => self.on_element,
      | LogEventKind::UpstreamFailed => self.on_failure,
      | LogEventKind::UpstreamFinished | LogEventKind::DownstreamFinished => self.on_finish,
    }
  }

  /// Returns `true` when `extract` (and `marker`) must be evaluated on `onPush`.
  #[must_use]
  pub const fn should_evaluate_extract(self) -> bool {
    Self::is_enabled(self.on_element)
  }

  /// Returns `true` when upstream failure logging attaches the cause object (`Error` level),
  /// rather than inlining the cause name and message into the log text (`Ops.scala:1683-1697`).
  #[must_use]
  pub const fn attaches_cause_object(level: LogLevelKind) -> bool {
    matches!(level, LogLevelKind::Error)
  }
}

impl Default for LogLevelsPolicy {
  fn default() -> Self {
    Self::defaults()
  }
}

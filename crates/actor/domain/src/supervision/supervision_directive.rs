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

//! Pure supervision directive classification and budget/logging rules.

#[cfg(test)]
#[path = "supervision_directive_test.rs"]
mod tests;

/// The directive a supervisor chooses for a failed child.
///
/// Mirrors `org.apache.pekko.actor.SupervisorStrategy.Directive`:
/// `Resume`, `Restart`, `Stop`, and `Escalate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SupervisionDirective {
  /// Resume the failed child without recreating it or consuming retry budget.
  Resume,
  /// Restart the failed child subject to retry permission.
  Restart,
  /// Stop the failed child.
  Stop,
  /// Escalate the failure to the deciding parent's own supervisor without
  /// publishing a local supervision failure log.
  Escalate,
}

impl SupervisionDirective {
  /// Returns whether applying this directive requests restart permission and
  /// therefore consumes the child's retry budget.
  #[must_use]
  pub const fn consumes_restart_budget(self) -> bool {
    match self {
      | Self::Restart => true,
      | Self::Resume | Self::Stop | Self::Escalate => false,
    }
  }

  /// Resolves this directive after checking restart permission.
  ///
  /// Only [`Self::Restart`] depends on `restart_permitted`: a permitted restart
  /// remains [`Self::Restart`], while a refused restart becomes [`Self::Stop`].
  /// [`Self::Resume`], [`Self::Stop`], and [`Self::Escalate`] are unchanged.
  #[must_use]
  pub const fn resolve_with_permission(self, restart_permitted: bool) -> Self {
    match self {
      | Self::Restart => {
        if restart_permitted {
          Self::Restart
        } else {
          Self::Stop
        }
      },
      | Self::Resume => Self::Resume,
      | Self::Stop => Self::Stop,
      | Self::Escalate => Self::Escalate,
    }
  }

  /// Returns whether `SupervisorStrategy.logFailure` publishes a local event
  /// for this directive.
  ///
  /// Mirrors Pekko `actor/FaultHandling.scala:404-422`: `Escalate` publishes
  /// nothing locally, whereas `Resume`, `Restart`, and `Stop` publish locally.
  #[must_use]
  pub const fn publishes_local_log(self) -> bool {
    match self {
      | Self::Resume | Self::Restart | Self::Stop => true,
      | Self::Escalate => false,
    }
  }

  /// Returns whether `SupervisorStrategy.logFailure` publishes a warning event.
  #[must_use]
  pub const fn is_warning_log(self) -> bool {
    match self {
      | Self::Resume => true,
      | Self::Restart | Self::Stop | Self::Escalate => false,
    }
  }

  /// Returns whether `SupervisorStrategy.logFailure` publishes an error event.
  #[must_use]
  pub const fn is_error_log(self) -> bool {
    match self {
      | Self::Restart | Self::Stop => true,
      | Self::Resume | Self::Escalate => false,
    }
  }
}

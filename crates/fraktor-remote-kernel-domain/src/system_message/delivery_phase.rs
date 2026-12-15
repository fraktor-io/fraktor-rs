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

//! Lifecycle phase of one `SystemMessageDelivery` stage
//! (`SystemMessageDelivery.scala:131-145,201-213`).

/// Lifecycle phase of the outbound system-message delivery stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeliveryPhase {
  /// Upstream is active and new system messages may be offered.
  Open,
  /// Upstream finished while unacknowledged messages remain; waiting for final cumulative reply.
  Draining,
  /// Stage has stopped and will not reopen even on a new peer incarnation.
  Stopped,
}

impl DeliveryPhase {
  /// Returns `true` while the stage is still running (`Open` or `Draining`).
  #[must_use]
  pub const fn is_running(self) -> bool {
    matches!(self, Self::Open | Self::Draining)
  }

  /// Returns `true` when the stage accepts newly offered system messages (`Open`).
  #[must_use]
  pub const fn accepts_offers(self) -> bool {
    matches!(self, Self::Open)
  }

  /// Returns `true` when the stage has reached its terminal `Stopped` phase.
  #[must_use]
  pub const fn is_stopped(self) -> bool {
    matches!(self, Self::Stopped)
  }

  /// Transitions on upstream completion: stops immediately if nothing is pending, otherwise drains.
  #[must_use]
  pub const fn on_upstream_finished(self, has_pending: bool) -> Option<Self> {
    match self {
      | Self::Open => Some(if has_pending { Self::Draining } else { Self::Stopped }),
      | Self::Draining | Self::Stopped => None,
    }
  }

  /// Transitions after applying a cumulative reply while draining.
  ///
  /// Only a reply that actually advances `acked` to `highest` completes a `Draining` stage.
  #[must_use]
  pub const fn on_reply_drained(self, advanced: bool, all_acked: bool) -> Self {
    if matches!(self, Self::Draining) && advanced && all_acked {
      Self::Stopped
    } else {
      self
    }
  }
}

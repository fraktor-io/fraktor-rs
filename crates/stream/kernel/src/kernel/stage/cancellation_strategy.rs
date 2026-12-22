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

//! Stage cancellation strategy (`Attributes.CancellationStrategy`, `Attributes.scala:459-567`).

use core::time::Duration;

use fraktor_stream_kernel_domain::lifecycle::CancellationStrategyKind;

/// How a stage reacts to downstream cancellation (`Attributes.scala:459-567`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CancellationStrategy {
  /// Complete the stage (`CancellationStrategy.CompleteStage`).
  CompleteStage,
  /// Fail the stage (`CancellationStrategy.FailStage`).
  FailStage,
  /// Complete on normal causes, fail otherwise (`CancellationStrategy.PropagateFailure`, default).
  #[default]
  PropagateFailure,
  /// Delay upstream cancellation by `delay`, then apply `and_then`
  /// (`CancellationStrategy.AfterDelay`).
  AfterDelay {
    /// Delay before the deferred cancellation reaches upstream.
    delay: Duration,
    /// Strategy applied once the delay elapses.
    and_then: CancellationStrategyKind,
  },
}

impl CancellationStrategy {
  /// Creates `AfterDelay(delay, and_then)`; a nested delay in `and_then` resolves to its own
  /// `and_then` (`Attributes.scala:552`).
  #[must_use]
  pub const fn after_delay(delay: Duration, and_then: Self) -> Self {
    Self::AfterDelay { delay, and_then: and_then.resolution_kind() }
  }

  /// Returns the strategy kind resolved when downstream cancels (`GraphStage.scala:936-951`).
  #[must_use]
  pub const fn resolution_kind(self) -> CancellationStrategyKind {
    match self {
      | Self::CompleteStage => CancellationStrategyKind::CompleteStage,
      | Self::FailStage => CancellationStrategyKind::FailStage,
      | Self::PropagateFailure => CancellationStrategyKind::PropagateFailure,
      | Self::AfterDelay { and_then, .. } => and_then,
    }
  }

  /// Returns the cancellation delay of `AfterDelay`, or `None` for immediate strategies.
  #[must_use]
  pub const fn delay(self) -> Option<Duration> {
    match self {
      | Self::AfterDelay { delay, .. } => Some(delay),
      | _ => None,
    }
  }
}

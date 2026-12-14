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

//! Reply classification and supervision decisions of `Flow.ask`
//! (`Flow.scala:1517-1535`, `Ops.scala:1399-1486`, `AskSupport.scala:621-629`).

/// The outcome of an `ask` reply before and at the head of the ordered queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskReplyOutcome {
  /// The actor replied (or sent `Status.Success`) with a value of the expected type.
  Reply,
  /// The actor replied with `Status.Failure` or the ask failed.
  Failure,
  /// The ask timed out before a reply arrived.
  Timeout,
  /// The actor replied with a value whose type does not match the expected reply type.
  WrongType,
}

impl AskReplyOutcome {
  /// Classifies a settled ask reply: timeout and `Status.Failure` fail the future; otherwise
  /// matching the expected type yields [`Self::Reply`] and a mismatch yields [`Self::WrongType`].
  #[must_use]
  pub const fn classify(is_status_failure: bool, is_timeout: bool, type_matches: bool) -> Self {
    if is_timeout {
      Self::Timeout
    } else if is_status_failure {
      Self::Failure
    } else if type_matches {
      Self::Reply
    } else {
      Self::WrongType
    }
  }

  /// Returns `true` when this outcome is not a valid reply of the expected type.
  #[must_use]
  pub const fn is_failure(self) -> bool {
    !matches!(self, Self::Reply)
  }

  /// Returns `true` when a `Stop` supervision directive fails the stage as soon as this reply
  /// settles, without waiting for earlier slots (`Ops.scala:1399-1407`).
  ///
  /// [`Self::WrongType`] does not fail fast: Pekko checks the reply type in the `map` stage after
  /// `mapAsync`, so it fails only when it reaches the head of the line and downstream pulls
  /// (`Flow.scala:1522-1528`).
  #[must_use]
  pub const fn fails_fast(self, stop_on_failure: bool) -> bool {
    stop_on_failure && matches!(self, Self::Failure | Self::Timeout)
  }

  /// Returns `true` when this outcome is skipped at the head of the line under `Resume`/`Restart`.
  ///
  /// Under `Stop` (`stop_on_failure == true`), no failure is ever skipped.
  #[must_use]
  pub const fn skips_on_head(self, stop_on_failure: bool) -> bool {
    !stop_on_failure && self.is_failure()
  }
}

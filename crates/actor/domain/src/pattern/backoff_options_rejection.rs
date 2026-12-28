// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The precondition that the options of a backoff supervisor break.

use core::time::Duration;

/// Why the options of a backoff supervisor are refused.
///
/// Mirrors the `require` checks of `BackoffOnStopOptionsImpl.props` and
/// `BackoffOnFailureOptionsImpl.props` (`BackoffOptions.scala:381-388`,
/// `:428-435`), in the order in which Pekko makes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackoffOptionsRejection {
  /// The minimum backoff is zero.
  ZeroMinBackoff,
  /// The maximum backoff is below the minimum backoff.
  MaxBackoffBelowMin,
  /// The random factor is outside `0.0` to `1.0`, or not a number.
  RandomFactorOutOfRange,
  /// This automatic reset lies outside the minimum to the maximum backoff.
  ResetBackoffOutOfRange(Duration),
}

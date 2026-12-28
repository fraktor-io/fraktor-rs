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

//! Rejections of a throttle rate (`Throttle.scala:46-59`).

/// Why a throttle rate was rejected, in the order the original checks it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThrottleRateError {
  /// `cost` was zero or negative (`"cost must be > 0"`).
  CostMustBePositive,
  /// `per` was zero or negative (`"per time must be > 0"`).
  PerMustBePositive,
  /// `per` in nanoseconds was smaller than `cost`
  /// (`"Rates larger than 1 unit / nanosecond are not supported"`).
  RateTooHigh,
  /// The effective maximum burst was negative in enforcing mode
  /// (`"maximumBurst must be > 0 in Enforcing mode"`).
  NegativeBurstInEnforcingMode,
}

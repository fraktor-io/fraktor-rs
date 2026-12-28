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

//! The three states of a circuit breaker.

/// The state a circuit breaker is in, and the state a call was admitted in.
///
/// Mirrors the `Closed`, `Open` and `HalfOpen` objects of
/// `org.apache.pekko.pattern.CircuitBreaker` (`CircuitBreaker.scala:911-1066`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CircuitBreakerPhase {
  /// Calls run through; failures are counted.
  Closed,
  /// Calls fail fast until the reset timeout elapses.
  Open,
  /// One probe call runs through; its outcome closes or reopens the breaker.
  HalfOpen,
}

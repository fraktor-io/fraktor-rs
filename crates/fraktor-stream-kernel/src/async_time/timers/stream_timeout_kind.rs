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

//! Which timeout operator failed the stream (`StreamTimeoutException` subclasses).

/// The timeout operator behind a [`StreamTimeoutError`](super::StreamTimeoutError).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTimeoutKind {
  /// No element passed before the initial timeout (`InitialTimeoutException`).
  Initial,
  /// The stream did not complete in time (`CompletionTimeoutException`).
  Completion,
  /// No element passed within the idle timeout (`StreamIdleTimeoutException`).
  Idle,
  /// Downstream signalled no demand in time (`BackpressureTimeoutException`).
  Backpressure,
}

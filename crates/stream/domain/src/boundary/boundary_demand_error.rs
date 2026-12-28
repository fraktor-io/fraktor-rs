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

//! Errors for island output boundary demand requests (`ActorGraphInterpreter.scala:584-588`).

/// Errors returned when a downstream demand request violates Reactive Streams rule 3.9.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundaryDemandError {
  /// Requested element count was less than 1 (`ActorGraphInterpreter.scala:585`).
  NonPositiveRequest,
}

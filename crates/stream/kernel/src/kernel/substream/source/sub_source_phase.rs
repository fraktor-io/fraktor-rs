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

//! Materialization phase of a [`SubSource`](super::SubSource) (`StreamOfStreams.scala:905-958`).

/// What a [`SubSource`](super::SubSource) holds in its `status` slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubSourcePhase {
  /// Not materialized and not terminated.
  Uninitialized,
  /// Materialized once; later terminal signals go to the running stage.
  Materialized,
  /// Completed by the parent before materialization.
  Completed,
  /// Failed by the parent before materialization.
  Failed,
  /// Timed out before materialization; a late materialization fails with the timeout.
  TimedOut,
}

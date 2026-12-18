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

//! Materialization phase of a [`SubSink`](super::SubSink) (`StreamOfStreams.scala:777-842`).

/// What a [`SubSink`](super::SubSink) holds in its `status` slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubSinkPhase {
  /// Not materialized and no command scheduled.
  Uninitialized,
  /// A pull was scheduled before materialization.
  RequestOneScheduled,
  /// A cancellation was scheduled before materialization; it overrides a scheduled pull.
  CancelScheduled,
  /// Materialized once; later commands go to the running stage.
  Materialized,
}

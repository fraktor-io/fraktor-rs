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

//! Stream lifecycle event kinds logged by `Log` and `LogWithMarker` (`Ops.scala:1665-1716`).

/// Kind of stream event observed by a logging stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogEventKind {
  /// An element arrived on `onPush`.
  Element,
  /// Upstream completed normally on `onUpstreamFinish`.
  UpstreamFinished,
  /// Upstream failed on `onUpstreamFailure`.
  UpstreamFailed,
  /// Downstream cancelled on `onDownstreamFinish`.
  DownstreamFinished,
}

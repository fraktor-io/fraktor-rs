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

//! The resize branch chosen by `DefaultOptimalSizeExploringResizer`.

/// Which resize strategy `DefaultOptimalSizeExploringResizer::resize` selects.
///
/// Mirrors the branch priority in `DefaultOptimalSizeExploringResizer.resize`
/// (`routing/OptimalSizeExploringResizer.scala:269-280`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OptimalResizerAction {
  /// Shrink the pool after a sustained underutilization streak.
  Downsize,
  /// Leave the pool size unchanged (no history yet, or underutilized below threshold).
  NoChange,
  /// Explore a nearby pool size to gather throughput metrics.
  Explore,
  /// Move half-way toward the fastest recorded adjacent pool size.
  Optimize,
}

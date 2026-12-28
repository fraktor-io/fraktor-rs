// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ways to stack a pair of bidirectional flows (`BidiFlow.scala:71-113`).

/// How `atopMat` builds its result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BidiAtopStrategy {
  /// Return the left flow itself (`BidiFlow.scala:87-88`).
  ReturnLeft,
  /// Return the right flow itself (`BidiFlow.scala:75-76`).
  ReturnRight,
  /// Reuse the left flow and materialize to `NotUsed` (`BidiFlow.scala:89-90`).
  MapLeftToNotUsed,
  /// Reuse the right flow and materialize to `NotUsed` (`BidiFlow.scala:77-78`).
  MapRightToNotUsed,
  /// Reuse the left flow and combine its value with `NotUsed` (`BidiFlow.scala:91-95`).
  MapLeftWithCombine,
  /// Reuse the right flow and combine `NotUsed` with its value (`BidiFlow.scala:79-84`).
  MapRightWithCombine,
  /// Wire both flows together (`BidiFlow.scala:96-113`).
  ComposeBoth,
}

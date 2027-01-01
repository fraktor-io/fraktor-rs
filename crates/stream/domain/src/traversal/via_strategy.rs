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

//! Ways to append a flow or a sink (`Source.scala:70-88`, `Flow.scala:85-115`, `Flow.scala:157-164`).

/// How `viaMat` and `toMat` build their result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViaStrategy {
  /// Return the left side itself (`Source.scala:73-75`, `Flow.scala:100`).
  ReturnLeft,
  /// Return the right side itself (`Flow.scala:89`, `Flow.scala:159`).
  ReturnRight,
  /// Reuse the left side and combine its value with `NotUsed` (`Source.scala:76-80`, `Flow.scala:101-109`).
  MapLeft,
  /// Reuse the right side and combine `NotUsed` with its value (`Flow.scala:90-97`, `Flow.scala:159`).
  MapRight,
  /// Wire both sides together (`Source.scala:81-88`, `Flow.scala:110-114`, `Flow.scala:162`).
  Compose,
}

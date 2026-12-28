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

//! The head of the ordered `mapAsync` buffer (`Ops.scala:1453-1484`).

/// What the oldest element of the ordered buffer holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadSlot {
  /// The buffer is empty.
  Empty,
  /// The oldest element's future has not completed (`NotYetThere`).
  Pending,
  /// The oldest element's future completed with an element.
  Succeeded,
  /// The oldest element's future failed.
  Failed,
}

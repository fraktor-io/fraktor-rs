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

//! What `ZipLatestWith` does with a row behind a signal (`ZipLatestWithApply.scala.template:75-124`).

/// Whether a row of the latest elements leaves now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LatestRow {
  /// No row leaves, because an element or the demand is missing.
  Waits,
  /// The row leaves and the stage goes on.
  Leaves,
  /// The row leaves and the stage completes behind it.
  LeavesLast,
}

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

/// How one version vector relates to another (`VersionVector.scala:54-59`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum VersionOrdering {
  /// The first vector contains the history of the second one and more.
  After,
  /// The second vector contains the history of the first one and more.
  Before,
  /// Both have the same history.
  Same,
  /// Each of both has a write that the other one lacks.
  Concurrent,
}

impl VersionOrdering {
  /// From whether the first vector lacks a write of the second one, and the other way round.
  pub(super) const fn from_differences(below: bool, above: bool) -> Self {
    match (below, above) {
      | (false, false) => Self::Same,
      | (true, false) => Self::Before,
      | (false, true) => Self::After,
      | (true, true) => Self::Concurrent,
    }
  }
}

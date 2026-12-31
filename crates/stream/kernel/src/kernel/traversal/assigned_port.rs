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

//! A port that gets its connection (`assignPort`, `createPublisher`,
//! `PhasedFusingActorMaterializer.scala:777-820`).

/// A port of a stage that is wired, and when it gets its connection.
pub(crate) enum AssignedPort {
  /// Inlet `index` of the atomic module `atomic`, which gets its connection when the module is visited.
  Inlet { atomic: usize, index: usize },
  /// Outlet `index` of the atomic module `atomic`, which gets its connection when `visit` is visited: the
  /// later one of the two modules that the wire joins (`PhasedFusingActorMaterializer.scala:300-322,332-405`).
  Outlet { atomic: usize, index: usize, visit: usize },
}

impl AssignedPort {
  /// The number of the atomic module whose visit gives the port its connection.
  pub(crate) const fn visit(&self) -> usize {
    match self {
      | Self::Inlet { atomic, .. } => *atomic,
      | Self::Outlet { visit, .. } => *visit,
    }
  }
}

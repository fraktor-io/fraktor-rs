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

//! Pure same-island vs cross-island wire locality classification
//! (`PhasedFusingActorMaterializer.scala:332-405`).

/// Classification of a port connection during phased materialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireLocality {
  /// Source and destination belong to the same island and fuse directly.
  SameIslandFused,
  /// Source and destination belong to different islands and require an async boundary.
  CrossIslandBoundary,
}

impl WireLocality {
  /// Classifies a wire between `src_island` and `dst_island`.
  #[must_use]
  pub const fn classify(src_island: u32, dst_island: u32) -> Self {
    if src_island == dst_island {
      Self::SameIslandFused
    } else {
      Self::CrossIslandBoundary
    }
  }
}

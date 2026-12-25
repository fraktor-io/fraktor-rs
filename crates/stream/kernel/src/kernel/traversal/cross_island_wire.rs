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

//! Wire between two islands, which an async boundary carries
//! (`PhasedFusingActorMaterializer.scala:313-318,362-366`).

/// The connection on both sides of a wire between two islands.
pub(crate) struct CrossIslandWire {
  pub(crate) from_island: usize,
  pub(crate) out_connection: usize,
  pub(crate) to_island: usize,
  pub(crate) in_connection: usize,
  /// The atomic module that owns the inlet; its input buffer sizes the boundary.
  pub(crate) to_atomic: usize,
}

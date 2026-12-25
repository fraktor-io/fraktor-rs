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

//! Wire that no single island contains, which an async boundary carries
//! (`PhasedFusingActorMaterializer.scala:313-318,362-366`).

use super::wire_end::WireEnd;

/// Both sides of a wire between two islands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BoundaryWire {
  pub(crate) from: WireEnd,
  pub(crate) to: WireEnd,
  /// The atomic module that owns the inlet; its input buffer sizes the boundary.
  pub(crate) to_atomic: usize,
}

impl BoundaryWire {
  /// Whether an actor runs both sides.
  pub(crate) const fn joins_actors(&self) -> bool {
    matches!((self.from, self.to), (WireEnd::Stage { .. }, WireEnd::Stage { .. }))
  }
}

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

//! Build status of a GraphDSL builder (`Graph.scala:1683-1745`).

use super::GraphWiringError;

/// Lifecycle of a GraphDSL builder: building, built, or rejected by a wiring error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphBuildStatus {
  /// Ports are still being wired.
  Building,
  /// The graph was finalized with every unexposed port wired.
  Built,
  /// A wiring error rejected the builder.
  Rejected,
}

impl GraphBuildStatus {
  /// Returns an error unless the builder still accepts wiring.
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::BuilderRejected`] when the builder is [`Self::Built`] or
  /// [`Self::Rejected`].
  pub const fn ensure_building(self) -> Result<(), GraphWiringError> {
    match self {
      | Self::Building => Ok(()),
      | Self::Built | Self::Rejected => Err(GraphWiringError::BuilderRejected),
    }
  }

  /// Records the outcome of a wiring step: an error rejects the builder.
  #[must_use]
  pub const fn after_step(self, ok: bool) -> Self {
    match self {
      | Self::Building => {
        if ok {
          Self::Building
        } else {
          Self::Rejected
        }
      },
      | Self::Built => Self::Built,
      | Self::Rejected => Self::Rejected,
    }
  }

  /// Finalizes the builder: it is built iff it is still building and every port is settled.
  #[must_use]
  pub const fn finalize(self, all_settled: bool) -> Self {
    match self {
      | Self::Building => {
        if all_settled {
          Self::Built
        } else {
          Self::Rejected
        }
      },
      | Self::Built => Self::Built,
      | Self::Rejected => Self::Rejected,
    }
  }
}

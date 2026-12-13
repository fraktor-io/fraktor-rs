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

//! A resizer built from a deployment section.

use super::DefaultResizer;
use crate::kernel::routing::DefaultOptimalSizeExploringResizer;

/// A resizer interpreted from a [`DeploymentSection`](super::DeploymentSection).
///
/// Mirrors the two built-in resizers that `Resizer.fromConfig`
/// (`routing/Resizer.scala:80-90`) produces: [`DefaultResizer`] when `resizer`
/// is enabled, and [`DefaultOptimalSizeExploringResizer`] when
/// `optimal-size-exploring-resizer` is enabled.
#[derive(Clone, PartialEq, Debug)]
pub enum DeployedResizer {
  /// The threshold-based `DefaultResizer`.
  Default(DefaultResizer),
  /// The metrics-based `DefaultOptimalSizeExploringResizer`.
  OptimalSizeExploring(DefaultOptimalSizeExploringResizer),
}

impl DeployedResizer {
  /// The lower bound of the pool size.
  #[must_use]
  pub fn lower_bound(&self) -> u32 {
    match self {
      | Self::Default(resizer) => resizer.lower_bound(),
      | Self::OptimalSizeExploring(resizer) => resizer.lower_bound(),
    }
  }

  /// The upper bound of the pool size.
  #[must_use]
  pub fn upper_bound(&self) -> u32 {
    match self {
      | Self::Default(resizer) => resizer.upper_bound(),
      | Self::OptimalSizeExploring(resizer) => resizer.upper_bound(),
    }
  }

  /// Returns the inner [`DefaultResizer`] when this is one.
  #[must_use]
  pub fn as_default(&self) -> Option<&DefaultResizer> {
    match self {
      | Self::Default(resizer) => Some(resizer),
      | Self::OptimalSizeExploring(_) => None,
    }
  }

  /// Returns the inner [`DefaultOptimalSizeExploringResizer`] when this is one.
  #[must_use]
  pub fn as_optimal_size_exploring(&self) -> Option<&DefaultOptimalSizeExploringResizer> {
    match self {
      | Self::Default(_) => None,
      | Self::OptimalSizeExploring(resizer) => Some(resizer),
    }
  }
}

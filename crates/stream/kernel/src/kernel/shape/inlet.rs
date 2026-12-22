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

//! Typed inlet handle of a GraphDSL stage (`Shape.scala:83-120`).

use core::{fmt, marker::PhantomData};

use super::InletId;

/// Copyable handle naming inlet `port` of stage `stage` inside a [`GraphDsl`](crate::kernel::graph_ops::GraphDsl).
pub struct Inlet<T> {
  stage: usize,
  port: usize,
  _marker: PhantomData<fn() -> T>,
}

impl<T> Inlet<T> {
  /// Creates the handle of inlet `port` of stage `stage`.
  #[must_use]
  pub const fn new(stage: usize, port: usize) -> Self {
    Self { stage, port, _marker: PhantomData }
  }

  /// Returns the stage index inside the builder.
  #[must_use]
  pub const fn stage(self) -> usize {
    self.stage
  }

  /// Returns the stage-local port index.
  #[must_use]
  pub const fn port(self) -> usize {
    self.port
  }

  /// Returns the stage-local [`InletId`].
  #[must_use]
  pub const fn id(self) -> InletId {
    InletId::new(self.port)
  }
}

impl<T> Clone for Inlet<T> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<T> Copy for Inlet<T> {}

impl<T> PartialEq for Inlet<T> {
  fn eq(&self, other: &Self) -> bool {
    self.stage == other.stage && self.port == other.port
  }
}

impl<T> Eq for Inlet<T> {}

impl<T> fmt::Debug for Inlet<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Inlet").field("stage", &self.stage).field("port", &self.port).finish()
  }
}

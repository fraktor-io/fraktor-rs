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

//! Reference-counted handle for embedding the same stage blueprint multiple times.

use core::ops::Deref;

use crate::kernel::sync::Arc;

/// Cloneable shared handle around a stage blueprint `G`, without requiring `G: Clone`.
pub struct StageRef<G: ?Sized>(Arc<G>);

impl<G> StageRef<G> {
  /// Wraps `stage` in a shared reference.
  #[must_use]
  pub fn new(stage: G) -> Self {
    Self(Arc::new(stage))
  }
}

impl<G: ?Sized> StageRef<G> {
  /// Wraps an existing [`Arc`] around a stage blueprint.
  #[must_use]
  pub const fn from_arc(arc: Arc<G>) -> Self {
    Self(arc)
  }

  /// Returns a clone of the underlying [`Arc`].
  #[must_use]
  pub fn as_arc(&self) -> Arc<G> {
    self.0.clone()
  }
}

impl<G: ?Sized> Clone for StageRef<G> {
  fn clone(&self) -> Self {
    Self(self.0.clone())
  }
}

impl<G: ?Sized> Deref for StageRef<G> {
  type Target = G;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl<G> From<G> for StageRef<G> {
  fn from(stage: G) -> Self {
    Self::new(stage)
  }
}

impl<G: ?Sized> From<Arc<G>> for StageRef<G> {
  fn from(arc: Arc<G>) -> Self {
    Self(arc)
  }
}

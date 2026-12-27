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

//! Type-erased materialized value stored on `matValueStack`.

use alloc::boxed::Box;
use core::any::Any;

use super::NotUsed;

/// Dynamically-typed materialized value produced by stage materialization.
#[derive(Debug)]
pub struct MatValue {
  inner: Box<dyn Any + Send>,
}

impl MatValue {
  /// Wraps a concrete materialized value.
  #[must_use]
  pub fn new<T: Send + 'static>(value: T) -> Self {
    Self { inner: Box::new(value) }
  }

  /// Wraps [`NotUsed`].
  #[must_use]
  pub fn not_used() -> Self {
    Self::new(NotUsed)
  }

  /// Downcasts this materialized value into `T`.
  ///
  /// # Errors
  /// Returns the original value if its type differs from `T`.
  pub fn downcast<T: Send + 'static>(self) -> Result<T, Self> {
    match self.inner.downcast::<T>() {
      | Ok(boxed) => Ok(*boxed),
      | Err(inner) => Err(Self { inner }),
    }
  }

  /// Borrows the underlying value as `&T` if the type matches.
  #[must_use]
  pub fn downcast_ref<T: Send + 'static>(&self) -> Option<&T> {
    self.inner.downcast_ref::<T>()
  }

  /// Borrows the underlying value as `&mut T` if the type matches.
  pub(crate) fn downcast_mut<T: Send + 'static>(&mut self) -> Option<&mut T> {
    self.inner.downcast_mut::<T>()
  }
}

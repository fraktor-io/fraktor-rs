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

//! Stream `Flow` blueprint supporting `from_materializer`, attributes, and async boundaries
//! (`Flow.scala:529`).

use alloc::{boxed::Box, string::String};

use crate::kernel::{attributes::Attributes, error::StreamError, materializer::StreamMaterializer};

type MaterializedFlow<In, Out, Mat> = (Box<dyn FnMut(In) -> Out + Send>, Mat);
type FlowFactoryFn<In, Out, Mat> =
  Box<dyn FnOnce(&StreamMaterializer, &Attributes) -> Result<MaterializedFlow<In, Out, Mat>, StreamError>>;

/// A stream transformation blueprint mapping `In -> Out` and materializing `Mat`.
pub struct Flow<In, Out, Mat> {
  attributes: Attributes,
  factory: FlowFactoryFn<In, Out, Mat>,
}

impl<In: Send + 'static, Out: Send + 'static, Mat: 'static> Flow<In, Out, Mat> {
  /// Creates a `Flow` from a pure element mapping function and materialized value.
  #[must_use]
  pub fn from_function(f: impl FnMut(In) -> Out + Send + 'static, mat: Mat) -> Self {
    Self { attributes: Attributes::none(), factory: Box::new(move |_m, _a| Ok((Box::new(f), mat))) }
  }

  /// Defers flow creation until materialization, exposing the materializer and inherited
  /// [`Attributes`] (`Flow.fromMaterializer`, `Flow.scala:529`).
  ///
  /// Inner attributes explicit on the returned `Flow` take precedence over outer inherited attributes.
  #[must_use]
  pub fn from_materializer(
    factory: impl FnOnce(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + 'static,
  ) -> Self {
    Self {
      attributes: Attributes::none(),
      factory: Box::new(move |mat, outer_attrs| {
        let inner = factory(mat, outer_attrs)?;
        let merged = outer_attrs.and(&inner.attributes);
        (inner.factory)(mat, &merged)
      }),
    }
  }

  /// Returns this flow's own [`Attributes`].
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this flow's attributes (`Flow.withAttributes`).
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = attributes;
    self
  }

  /// Combines `attributes` onto this flow (`Flow.addAttributes`).
  #[must_use]
  pub fn add_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) (`Flow.named`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Marks this flow with an [`AsyncBoundaryAttribute`](crate::kernel::attributes::AsyncBoundaryAttribute)
  /// (`Flow.async`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Materializes this flow with `outer_attrs`, returning `(transform, mat)` or an error.
  pub fn materialize_with_attrs(
    self,
    materializer: &StreamMaterializer,
    outer_attrs: &Attributes,
  ) -> Result<MaterializedFlow<In, Out, Mat>, StreamError> {
    if materializer.is_shutdown() {
      return Err(StreamError::from_message("IllegalStateException: Materializer has been shut down"));
    }
    let effective = materializer.default_attributes().and(outer_attrs).and(&self.attributes);
    (self.factory)(materializer, &effective)
  }
}

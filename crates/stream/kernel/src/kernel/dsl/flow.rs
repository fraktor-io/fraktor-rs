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

//! Reusable stream `Flow` blueprint supporting `from_materializer`, attributes, and async
//! boundaries (`Flow.scala:529`).

use alloc::{boxed::Box, string::String};
use core::fmt;

use fraktor_actor_kernel::kernel::actor::logging::{marker::LogMarkerAdapter, LogMarker, LogPublisher};

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  materializer::StreamMaterializer,
  operators::{LogStage, LogWithMarkerStage},
  sync::Arc,
  traversal::NotUsed,
};

type MaterializedFlow<In, Out, Mat> = (Box<dyn FnMut(In) -> Out + Send>, Mat);
type BoxedFlowFactoryFn<In, Out, Mat> =
  Box<dyn Fn(&StreamMaterializer, &Attributes) -> Result<MaterializedFlow<In, Out, Mat>, StreamError>>;
type FlowFactoryFn<In, Out, Mat> =
  Arc<dyn Fn(&StreamMaterializer, &Attributes) -> Result<MaterializedFlow<In, Out, Mat>, StreamError>>;

/// A reusable stream transformation blueprint mapping `In -> Out` and materializing `Mat`.
pub struct Flow<In, Out, Mat> {
  attributes: Attributes,
  factory: FlowFactoryFn<In, Out, Mat>,
}

impl<In, Out, Mat> Clone for Flow<In, Out, Mat> {
  fn clone(&self) -> Self {
    Self { attributes: self.attributes.clone(), factory: self.factory.clone() }
  }
}

impl<In: Send + 'static, Out: Send + 'static, Mat: 'static> Flow<In, Out, Mat> {
  /// Creates a reusable `Flow` from an element mapping function and materialized value.
  ///
  /// The supplied `mat` is cloned on each materialization. Pass a shared handle (such as `Arc`)
  /// when runs should share an object, or use [`Flow::from_materializer_fn`] to create a fresh
  /// non-`Clone` value per materialization.
  #[must_use]
  pub fn from_function(f: impl Fn(In) -> Out + Send + Sync + 'static, mat: Mat) -> Self
  where
    Mat: Clone,
  {
    let f: Arc<dyn Fn(In) -> Out + Send + Sync> = Arc::from(Box::new(f) as Box<dyn Fn(In) -> Out + Send + Sync>);
    let factory: BoxedFlowFactoryFn<In, Out, Mat> = Box::new(move |_m, _a| {
      let f = f.clone();
      Ok((Box::new(move |input| f(input)), mat.clone()))
    });
    Self { attributes: Attributes::none(), factory: Arc::from(factory) }
  }

  /// Creates a reusable `Flow` from a factory producing a fresh `(transform, mat)` per
  /// materialization, without requiring `Mat: Clone`.
  #[must_use]
  pub fn from_materializer_fn(
    factory: impl Fn(&StreamMaterializer, &Attributes) -> Result<(Box<dyn FnMut(In) -> Out + Send>, Mat), StreamError>
      + 'static,
  ) -> Self {
    let factory: BoxedFlowFactoryFn<In, Out, Mat> = Box::new(factory);
    Self { attributes: Attributes::none(), factory: Arc::from(factory) }
  }

  /// Defers flow creation until materialization, exposing the materializer and inherited
  /// [`Attributes`] (`Flow.fromMaterializer`, `Flow.scala:529`).
  ///
  /// Inner attributes explicit on the returned `Flow` take precedence over outer inherited attributes.
  #[must_use]
  pub fn from_materializer(
    factory: impl Fn(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + 'static,
  ) -> Self {
    let factory: BoxedFlowFactoryFn<In, Out, Mat> = Box::new(move |mat, outer_attrs| {
      let inner = factory(mat, outer_attrs)?;
      let merged = outer_attrs.and(&inner.attributes);
      (inner.factory)(mat, &merged)
    });
    Self { attributes: Attributes::none(), factory: Arc::from(factory) }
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
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if the materializer has been shut down or the flow factory fails.
  pub fn materialize_with_attrs(
    &self,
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

impl<T: Send + 'static> Flow<T, T, NotUsed> {
  /// Creates a reusable `log` stage logging each element via [`fmt::Display`] (`Flow.log`).
  #[must_use]
  pub fn log(name: impl Into<String>) -> LogStage<T>
  where
    T: fmt::Display,
  {
    LogStage::new(name)
  }

  /// Creates a reusable `log` stage with a custom value extractor (`Flow.log(name, extract)`).
  #[must_use]
  pub fn log_with_extract<U: fmt::Display>(
    name: impl Into<String>,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
  ) -> LogStage<T> {
    LogStage::with_extract(name, extract)
  }

  /// Creates a reusable `log` stage with a custom [`LogPublisher`] (`Flow.log(name)(log)`).
  #[must_use]
  pub fn log_with_adapter(name: impl Into<String>, adapter: LogPublisher) -> LogStage<T>
  where
    T: fmt::Display,
  {
    LogStage::new(name).with_adapter(adapter)
  }

  /// Creates a reusable `log` stage with both a custom extractor and a custom [`LogPublisher`].
  #[must_use]
  pub fn log_with_extract_and_adapter<U: fmt::Display>(
    name: impl Into<String>,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
    adapter: LogPublisher,
  ) -> LogStage<T> {
    LogStage::with_extract(name, extract).with_adapter(adapter)
  }

  /// Creates a reusable `logWithMarker` stage logging each element via [`fmt::Display`]
  /// (`Flow.logWithMarker`).
  #[must_use]
  pub fn log_with_marker(
    name: impl Into<String>,
    marker: impl Fn(&T) -> LogMarker + Send + Sync + 'static,
  ) -> LogWithMarkerStage<T>
  where
    T: fmt::Display,
  {
    LogWithMarkerStage::new(name, marker)
  }

  /// Creates a reusable `logWithMarker` stage with a custom value extractor
  /// (`Flow.logWithMarker(name, marker, extract)`).
  #[must_use]
  pub fn log_with_marker_and_extract<U: fmt::Display>(
    name: impl Into<String>,
    marker: impl Fn(&T) -> LogMarker + Send + Sync + 'static,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
  ) -> LogWithMarkerStage<T> {
    LogWithMarkerStage::with_extract(name, marker, extract)
  }

  /// Creates a reusable `logWithMarker` stage with a custom [`LogMarkerAdapter`]
  /// (`Flow.logWithMarker(name, marker)(log)`).
  #[must_use]
  pub fn log_with_marker_and_adapter(
    name: impl Into<String>,
    marker: impl Fn(&T) -> LogMarker + Send + Sync + 'static,
    adapter: LogMarkerAdapter,
  ) -> LogWithMarkerStage<T>
  where
    T: fmt::Display,
  {
    LogWithMarkerStage::new(name, marker).with_adapter(adapter)
  }

  /// Creates a reusable `logWithMarker` stage with a custom extractor and [`LogMarkerAdapter`].
  #[must_use]
  pub fn log_with_marker_and_extract_and_adapter<U: fmt::Display>(
    name: impl Into<String>,
    marker: impl Fn(&T) -> LogMarker + Send + Sync + 'static,
    extract: impl Fn(&T) -> U + Send + Sync + 'static,
    adapter: LogMarkerAdapter,
  ) -> LogWithMarkerStage<T> {
    LogWithMarkerStage::with_extract(name, marker, extract).with_adapter(adapter)
  }
}

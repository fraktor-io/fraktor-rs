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

//! Reusable stream `Source` blueprint (`Source.single`, `Source.failed`, `Source.fromPublisher`,
//! `SourceSpec.scala:56-64`).

use alloc::{boxed::Box, string::String, vec::Vec};

use super::{RunnableGraph, Sink};
use crate::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Publisher, RetainedPublisher},
  error::{AbruptTerminationError, StreamError},
  materializer::StreamMaterializer,
  sync::Arc,
};

type BoxedBuildPublisherFn<Out> = Box<dyn Fn(&StreamMaterializer, &Attributes) -> Arc<dyn Publisher<Out>>>;
type BuildPublisherFn<Out> = Arc<dyn Fn(&StreamMaterializer, &Attributes) -> Arc<dyn Publisher<Out>>>;

fn shutdown_rejected_publisher<Out: Send + 'static>() -> Arc<dyn Publisher<Out>> {
  let boundary = ActorOutputBoundary::new();
  boundary.fail_upstream(StreamError::from_message("IllegalStateException: Materializer has been shut down"));
  boundary
}

fn retain_output_boundary<Out: Send + 'static>(
  boundary: &Arc<ActorOutputBoundary<Out>>,
  mat: &StreamMaterializer,
  attrs: &Attributes,
) {
  let name = attrs.name_lifted().unwrap_or_else(|| String::from("source"));
  let weak_boundary = Arc::downgrade(boundary);
  let on_shutdown: Box<dyn FnOnce() + Send> = Box::new(move || {
    if let Some(b) = weak_boundary.upgrade() {
      b.abort(StreamError::from_error(AbruptTerminationError::new("StreamMaterializer shut down abruptly")));
    }
  });
  if let Ok((registry, token)) = mat.retain_boundary(name, boundary.clone(), Some(on_shutdown)) {
    boundary.set_retention(registry, token);
  }
}

/// A reusable stream producer blueprint emitting elements of type `Out`.
pub struct Source<Out> {
  attributes: Attributes,
  build: BuildPublisherFn<Out>,
}

impl<Out> Clone for Source<Out> {
  fn clone(&self) -> Self {
    Self { attributes: self.attributes.clone(), build: self.build.clone() }
  }
}

impl<Out: Send + 'static> Source<Out> {
  /// Emits exactly one `element` upon demand and then completes (`Source.single`,
  /// `SourceSpec.scala:56-64`).
  #[must_use]
  pub fn single(element: Out) -> Self
  where
    Out: Clone,
  {
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let boundary = ActorOutputBoundary::new();
      boundary.offer_upstream(element.clone());
      boundary.complete_upstream();
      retain_output_boundary(&boundary, mat, attrs);
      let publisher: Arc<dyn Publisher<Out>> = boundary;
      publisher
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Emits each element of `elements` in order upon demand and then completes.
  #[must_use]
  pub fn from_vec(elements: Vec<Out>) -> Self
  where
    Out: Clone,
  {
    let elements = Arc::new(elements);
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let boundary = ActorOutputBoundary::new();
      for element in elements.iter().cloned() {
        boundary.offer_upstream(element);
      }
      boundary.complete_upstream();
      retain_output_boundary(&boundary, mat, attrs);
      let publisher: Arc<dyn Publisher<Out>> = boundary;
      publisher
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Emits `elements` and then fails with `error`.
  #[must_use]
  pub fn from_vec_then_fail(elements: Vec<Out>, error: StreamError) -> Self
  where
    Out: Clone,
  {
    let elements = Arc::new(elements);
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let boundary = ActorOutputBoundary::new();
      for element in elements.iter().cloned() {
        boundary.offer_upstream(element);
      }
      boundary.fail_after_pending_elements(error.clone());
      retain_output_boundary(&boundary, mat, attrs);
      let publisher: Arc<dyn Publisher<Out>> = boundary;
      publisher
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Fails immediately with `error` (`Source.failed`).
  #[must_use]
  pub fn failed(error: StreamError) -> Self {
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let boundary = ActorOutputBoundary::new();
      boundary.fail_upstream(error.clone());
      retain_output_boundary(&boundary, mat, attrs);
      let publisher: Arc<dyn Publisher<Out>> = boundary;
      publisher
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Adapts an existing [`Publisher`] into a `Source` (`Source.fromPublisher`).
  #[must_use]
  pub fn from_publisher(publisher: Arc<dyn Publisher<Out>>) -> Self {
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, _attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      let wrapped: Box<dyn Publisher<Out>> =
        Box::new(RetainedPublisher::new(publisher.clone(), mat.registry_weak(), mat.shutdown_flag_arc()));
      Arc::from(wrapped)
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Defers source construction until materialization, exposing the materializer and
  /// inherited [`Attributes`] (`Source.fromMaterializer`, `Source.scala:400`).
  #[must_use]
  pub fn from_materializer(
    factory: impl Fn(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + 'static,
  ) -> Self {
    let build: BoxedBuildPublisherFn<Out> = Box::new(move |mat, outer_attrs| {
      if mat.is_shutdown() {
        return shutdown_rejected_publisher();
      }
      match factory(mat, outer_attrs) {
        | Ok(inner) => {
          let merged = outer_attrs.and(&inner.attributes);
          (inner.build)(mat, &merged)
        },
        | Err(err) => {
          let boundary = ActorOutputBoundary::new();
          boundary.fail_upstream(err);
          retain_output_boundary(&boundary, mat, outer_attrs);
          let publisher: Arc<dyn Publisher<Out>> = boundary;
          publisher
        },
      }
    });
    Self { attributes: Attributes::none(), build: Arc::from(build) }
  }

  /// Returns this source's own [`Attributes`].
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this source's attributes (`Source.withAttributes`).
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = attributes;
    self
  }

  /// Combines `attributes` onto this source (`Source.addAttributes`).
  #[must_use]
  pub fn add_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) (`Source.named`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Marks this source with an
  /// [`AsyncBoundaryAttribute`](crate::kernel::attributes::AsyncBoundaryAttribute)
  /// (`Source.async`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Connects this `Source` to `sink`, returning a reusable [`RunnableGraph`].
  #[must_use]
  pub fn to_mat<Mat: 'static>(self, sink: Sink<Out, Mat>) -> RunnableGraph<Mat> {
    let source_attrs = self.attributes;
    let build = self.build;
    RunnableGraph::with_attr_runner(Attributes::none(), move |materializer, graph_attrs| {
      let effective = graph_attrs.and(&source_attrs);
      let publisher = build(materializer, &effective);
      sink.materialize_with_attrs(publisher, materializer, graph_attrs)
    })
  }

  /// Connects this `Source` to `sink` and immediately materializes it (`Source.runWith`).
  #[must_use]
  pub fn run_with<Mat: 'static>(&self, sink: &Sink<Out, Mat>, materializer: &StreamMaterializer) -> Mat {
    let effective = materializer.default_attributes().and(&self.attributes);
    let publisher = (self.build)(materializer, &effective);
    sink.materialize_with_attrs(publisher, materializer, materializer.default_attributes())
  }
}

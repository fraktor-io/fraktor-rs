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

//! Stream `Sink` blueprint (`Sink.asPublisher`, `Sink.fromSubscriber`).

use alloc::{boxed::Box, string::String};

use crate::kernel::{
  attributes::Attributes,
  boundary::{CancellingSubscriber, Publisher, Subscriber, VirtualPublisher},
  error::StreamError,
  materializer::StreamMaterializer,
  sync::Arc,
};

use alloc::boxed;
type AttachFn<In, Mat> = Box<dyn FnOnce(Arc<dyn Publisher<In>>, &StreamMaterializer, &Attributes) -> Mat>;

/// A stream consumer blueprint consuming elements of type `In` and materializing `Mat`.
pub struct Sink<In, Mat> {
  attributes: Attributes,
  attach: AttachFn<In, Mat>,
}

impl<In: Send + 'static> Sink<In, Arc<VirtualPublisher<In>>> {
  /// Materializes a [`VirtualPublisher`] (`Sink.asPublisher(fanout = false)`,
  /// `Sinks.scala:88-109`).
  ///
  /// # Panics
  /// Panics if `fanout` is `true` (use `FanoutPublisherBridge` for multi-subscriber fanout).
  #[must_use]
  pub fn as_publisher(fanout: bool) -> Self {
    assert!(!fanout, "use FanoutPublisherBridge for multi-subscriber fanout");
    Self {
      attributes: Attributes::none(),
      attach: Box::new(|upstream, _mat, _attrs| {
        let vp = Arc::new(VirtualPublisher::new());
        vp.register_publisher(upstream);
        vp
      }),
    }
  }
}

impl<In: Send + 'static> Sink<In, ()> {
  /// Attaches an existing [`Subscriber`] directly to the upstream [`Publisher`]
  /// (`Sink.fromSubscriber`).
  #[must_use]
  pub fn from_subscriber(subscriber: Arc<dyn Subscriber<In>>) -> Self {
    Self {
      attributes: Attributes::none(),
      attach: Box::new(|upstream, _mat, _attrs| {
        upstream.subscribe(subscriber);
      }),
    }
  }
}

impl<In: 'static, Mat: 'static> Sink<In, Mat> {
  /// Creates a custom `Sink` from a materialization closure (used by `TestSink`).
  #[must_use]
  pub fn from_materializer(attach: impl FnOnce(Arc<dyn Publisher<In>>, &StreamMaterializer) -> Mat + 'static) -> Self {
    Self { attributes: Attributes::none(), attach: Box::new(move |up, mat, _attrs| attach(up, mat)) }
  }

  /// Defers sink construction until materialization, exposing the materializer and inherited
  /// [`Attributes`] (`Sink.fromMaterializer`, `Sink.scala:167`).
  ///
  /// When `factory` fails, the upstream [`Publisher`] is immediately subscribed and cancelled
  /// so any retained boundary releases its resources without leaking.
  #[must_use]
  pub fn from_materializer_with_attrs(
    factory: impl FnOnce(&StreamMaterializer, &Attributes) -> Result<Self, StreamError> + 'static,
  ) -> Sink<In, Result<Mat, StreamError>>
  where
    In: Send + 'static,
  {
    Sink {
      attributes: Attributes::none(),
      attach: Box::new(move |upstream, mat, outer_attrs| match factory(mat, outer_attrs) {
        | Ok(inner) => {
          let merged = outer_attrs.and(&inner.attributes);
          Ok((inner.attach)(upstream, mat, &merged))
        },
        | Err(err) => {
          let cancel: boxed::Box<dyn Subscriber<In>> = boxed::Box::new(CancellingSubscriber::new());
          upstream.subscribe(Arc::from(cancel));
          Err(err)
        },
      }),
    }
  }

  /// Returns this sink's own [`Attributes`].
  #[must_use]
  pub const fn attributes(&self) -> &Attributes {
    &self.attributes
  }

  /// Replaces this sink's attributes (`Sink.withAttributes`).
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = attributes;
    self
  }

  /// Combines `attributes` onto this sink (`Sink.addAttributes`).
  #[must_use]
  pub fn add_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Adds a [`NameAttribute`](crate::kernel::attributes::NameAttribute) (`Sink.named`).
  #[must_use]
  pub fn named(self, name: impl Into<String>) -> Self {
    self.add_attributes(Attributes::name(name))
  }

  /// Marks this sink with an
  /// [`AsyncBoundaryAttribute`](crate::kernel::attributes::AsyncBoundaryAttribute) (`Sink.async`).
  #[must_use]
  pub fn async_boundary(self) -> Self {
    self.add_attributes(Attributes::async_boundary())
  }

  /// Attaches `upstream` to this sink with `outer_attrs` and returns the materialized value `Mat`.
  pub(crate) fn materialize_with_attrs(
    self,
    upstream: Arc<dyn Publisher<In>>,
    materializer: &StreamMaterializer,
    outer_attrs: &Attributes,
  ) -> Mat {
    let effective = outer_attrs.and(&self.attributes);
    (self.attach)(upstream, materializer, &effective)
  }
}

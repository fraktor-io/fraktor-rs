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

//! The source of a hub that merges its producers (`MergeHub`).

use core::marker::PhantomData;

use super::{hub_settings::HubSettings, DrainingMergeHub, MergeHubSink};
use crate::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  io::IllegalArgumentError,
  operators::SourceStage,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

const DEFAULT_SETTINGS: HubSettings = HubSettings::new(16, 0).expect("the default buffer holds elements");

/// A source whose materialized [`MergeHubSink`] can be run any number of times, each run feeding its
/// elements to this source (`MergeHub.source`).
///
/// Every materialization is a hub of its own. The elements come in the order in which the producers
/// sent them. A producer that completes or fails is removed, and the hub goes on. When the consumer
/// has cancelled, the hub ends, and it cancels every producer, also those that come later.
pub struct MergeHub<T> {
  settings: HubSettings,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for MergeHub<T> {
  fn clone(&self) -> Self {
    Self::with_settings(self.settings)
  }
}

impl<T> Default for MergeHub<T> {
  /// A hub that buffers 16 elements of each producer.
  fn default() -> Self {
    Self::with_settings(DEFAULT_SETTINGS)
  }
}

impl<T> MergeHub<T> {
  const fn with_settings(settings: HubSettings) -> Self {
    Self { settings, _element: PhantomData }
  }

  /// Creates a hub that buffers up to `per_producer_buffer_size` elements of each producer.
  ///
  /// # Errors
  ///
  /// Returns an error when `per_producer_buffer_size` is zero.
  pub fn new(per_producer_buffer_size: usize) -> Result<Self, StreamError> {
    Self::with_max_total_buffer(per_producer_buffer_size, 0)
  }

  /// Creates a hub that also cancels new producers while `max_total_buffer_size` elements or more are
  /// buffered (`0`: no limit).
  ///
  /// Producers that were taken on before go on up to their own limit, so the total can pass it.
  ///
  /// # Errors
  ///
  /// Returns an error when `per_producer_buffer_size` is zero.
  pub fn with_max_total_buffer(
    per_producer_buffer_size: usize,
    max_total_buffer_size: usize,
  ) -> Result<Self, StreamError> {
    HubSettings::new(per_producer_buffer_size, max_total_buffer_size)
      .map(Self::with_settings)
      .ok_or_else(|| StreamError::from_error(IllegalArgumentError::requirement_failed("Buffer size must be positive")))
  }

  /// Lets the hub also materialize a [`DrainingControl`](super::DrainingControl)
  /// (`MergeHub.sourceWithDraining`).
  #[must_use]
  pub const fn with_draining(self) -> DrainingMergeHub<T> {
    DrainingMergeHub::new(self.settings)
  }
}

impl<T: Send + 'static> MergeHub<T> {
  /// The hub as a source that materializes the sink of its producers (`MergeHub.source`, `Hub.scala:157`).
  #[must_use]
  pub fn source(self) -> Source<T, Sink<T, NotUsed>> {
    Source::from_stage("MergeHub", self).map_materialized_value(Sink::from_stage)
  }
}

impl<T: Send + 'static> SourceStage for MergeHub<T> {
  type Mat = MergeHubSink<T>;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, sink, _) = self.settings.create_hub(out_conn, cx);
    Ok((logic, sink))
  }
}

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

//! The sink of a hub that hands every element to all its consumers (`BroadcastHub`).

use core::marker::PhantomData;

use super::{
  hub_logic::{self, HubSettings},
  BroadcastHubSource,
};
use crate::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  io::IllegalArgumentError,
  operators::SinkStage,
  stage::{CreateContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};

const DEFAULT_BUFFER_SIZE: u32 = 256;

/// A sink whose materialized [`BroadcastHubSource`] can be run any number of times, each run
/// receiving the elements of this sink from the slowest running one on (`BroadcastHub.sink`).
///
/// Every materialization is a hub of its own. The producer gets at most the buffer size ahead of the
/// slowest consumer. While no consumer is attached, the hub takes elements until its buffer is full.
///
/// The hub remembers how it ended, so a source that runs later ends the same way: a failure reaches
/// the consumers at once and may overtake buffered elements, a completion follows the last element.
/// A cancelled consumer is removed, and the last one leaves the unread elements to the next.
pub struct BroadcastHub<T> {
  settings: HubSettings,
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for BroadcastHub<T> {
  fn clone(&self) -> Self {
    Self::with_settings(self.settings)
  }
}

impl<T> Default for BroadcastHub<T> {
  /// A hub with the default buffer of 256 elements.
  fn default() -> Self {
    Self::with_settings(HubSettings { start_after: 0, buffer_size: DEFAULT_BUFFER_SIZE })
  }
}

impl<T> BroadcastHub<T> {
  const fn with_settings(settings: HubSettings) -> Self {
    Self { settings, _element: PhantomData }
  }

  /// Creates a hub that buffers up to `buffer_size` elements and starts without a consumer.
  ///
  /// # Errors
  ///
  /// Returns an error unless `buffer_size` is a power of two below 4096.
  pub fn new(buffer_size: usize) -> Result<Self, StreamError> {
    Self::starting_after(0, buffer_size)
  }

  /// Creates a hub that asks for its first element once `consumers` consumers have attached.
  ///
  /// The number counts for the start only: the hub goes on when consumers have left.
  ///
  /// # Errors
  ///
  /// Returns an error unless `buffer_size` is a power of two below 4096.
  pub fn starting_after(consumers: usize, buffer_size: usize) -> Result<Self, StreamError> {
    let broken = |message| Err(StreamError::from_error(IllegalArgumentError::requirement_failed(message)));
    if buffer_size == 0 {
      return broken("Buffer size must be positive");
    }
    if buffer_size >= 4096 {
      return broken("Buffer size larger then 4095 is not allowed");
    }
    if !buffer_size.is_power_of_two() {
      return broken("Buffer size must be a power of two");
    }
    Ok(Self::with_settings(HubSettings { start_after: consumers, buffer_size: buffer_size as u32 }))
  }
}

impl<T: Clone + Send + Sync + 'static> BroadcastHub<T> {
  /// The hub as a sink that materializes the source of its consumers (`BroadcastHub.sink`,
  /// `Hub.scala:487,512,530`).
  #[must_use]
  pub fn sink(self) -> Sink<T, Source<T, NotUsed>> {
    Sink::from_stage(self).map_materialized_value(|source| Source::from_stage("BroadcastHubSource", source))
  }
}

impl<T: Clone + Send + Sync + 'static> SinkStage for BroadcastHub<T> {
  type Mat = BroadcastHubSource<T>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([in_conn].into(), [].into());
    logic.set_label("BroadcastHub");
    logic.set_attributes(cx.inherited());
    let executor = cx.env().supervisor().map(StreamSupervisor::task_executor);
    let shared = hub_logic::install(&mut logic, self.settings, executor);
    Ok((logic, BroadcastHubSource::new(shared, self.settings)))
  }
}

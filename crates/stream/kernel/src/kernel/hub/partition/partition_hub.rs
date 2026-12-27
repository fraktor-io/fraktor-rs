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

//! The sink of a hub that sends each element to one of its consumers (`PartitionHub`).

use alloc::boxed::Box;

use fraktor_stream_kernel_domain::hub::PartitionIntake;

use super::{hub_logic, ConsumerInfo, PartitionHubSource};
use crate::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  io::IllegalArgumentError,
  operators::SinkStage,
  stage::{CreateContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

/// Chooses a consumer for each element of one hub.
pub(super) type Partitioner<T> = Box<dyn FnMut(&ConsumerInfo<'_>, &T) -> Result<Option<u64>, StreamError> + Send>;

type PartitionerFactory<T> = dyn Fn() -> Partitioner<T> + Send + Sync;

/// A sink whose materialized [`PartitionHubSource`] can be run any number of times. A function chooses the
/// run that receives an element.
///
/// Every materialization is a hub of its own. The consumers share one buffer: when it is full, the
/// producer waits, also if only one consumer is slow. Elements that arrive while no consumer is attached
/// wait for the next one, unless the producer completes first.
///
/// The hub remembers how it ended, so a source that runs later ends the same way. A failure reaches the
/// consumers at once and may overtake buffered elements. When the producer completes, each consumer that
/// is attached then completes after its last element. A consumer that comes while others still read gets
/// nothing, and does not complete.
///
/// A cancelled consumer is removed with what waited for it. One that is cancelled before the hub has
/// answered it, such as `Sink::cancelled`, stays: the partitioner sees it, and what is sent to it fills the
/// buffer.
pub struct PartitionHub<T> {
  partitioner: Arc<PartitionerFactory<T>>,
  intake: PartitionIntake,
}

impl<T> Clone for PartitionHub<T> {
  fn clone(&self) -> Self {
    Self { partitioner: self.partitioner.clone(), intake: self.intake }
  }
}

impl<T: Send + 'static> PartitionHub<T> {
  /// The size of the buffer that Pekko uses unless told otherwise.
  pub const DEFAULT_BUFFER_SIZE: usize = 256;

  /// Creates a hub whose `partitioner` needs no state (`PartitionHub.sink`).
  ///
  /// The partitioner gets the number of consumers and the element. It returns the index of a consumer, or
  /// `None` to drop the element. The hub asks for its first element once `start_after` consumers have
  /// attached. That number counts for the start only.
  ///
  /// An error of the partitioner, or an index without a consumer, fails the hub: the producer is cancelled
  /// and every consumer completes.
  ///
  /// # Errors
  ///
  /// Returns an error when `buffer_size` is zero.
  pub fn new(
    partitioner: impl Fn(usize, &T) -> Result<Option<usize>, StreamError> + Send + Sync + 'static,
    start_after: usize,
    buffer_size: usize,
  ) -> Result<Self, StreamError> {
    let partitioner = Arc::new(partitioner);
    let factory = move || {
      let partitioner = partitioner.clone();
      move |consumers: &ConsumerInfo<'_>, element: &T| {
        partitioner(consumers.size(), element)?.map(|index| consumers.consumer_id_by_index(index)).transpose()
      }
    };
    Self::stateful(factory, start_after, buffer_size)
  }

  /// Creates a hub whose partitioner keeps a state, such as the last consumer of a round robin
  /// (`PartitionHub.statefulSink`).
  ///
  /// `partitioner` is called once for each materialization. The function that it returns gets the
  /// attached consumers and the element. It returns the identifier of a consumer, or `None` to drop the
  /// element. Everything else is as for [`new`](Self::new).
  ///
  /// # Errors
  ///
  /// Returns an error when `buffer_size` is zero.
  pub fn stateful<P>(
    partitioner: impl Fn() -> P + Send + Sync + 'static,
    start_after: usize,
    buffer_size: usize,
  ) -> Result<Self, StreamError>
  where
    P: FnMut(&ConsumerInfo<'_>, &T) -> Result<Option<u64>, StreamError> + Send + 'static,
  {
    let intake = PartitionIntake::new(start_after, buffer_size).ok_or_else(|| {
      StreamError::from_error(IllegalArgumentError::requirement_failed("Buffer size must be positive"))
    })?;
    let factory: Box<PartitionerFactory<T>> = Box::new(move || Box::new(partitioner()));
    Ok(Self { partitioner: Arc::from(factory), intake })
  }
}

impl<T: Send + 'static> PartitionHub<T> {
  /// The hub as a sink that materializes the source of its consumers (`PartitionHub.sink`, `Hub.scala:1040-1045`).
  #[must_use]
  pub fn sink(self) -> Sink<T, Source<T, NotUsed>> {
    Sink::from_stage(self).map_materialized_value(|source| Source::from_stage("PartitionHubSource", source))
  }
}

impl<T: Send + 'static> SinkStage for PartitionHub<T> {
  type Mat = PartitionHubSource<T>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([in_conn].into(), [].into());
    logic.set_label("PartitionHub");
    logic.set_attributes(cx.inherited());
    let shared = hub_logic::install(&mut logic, self.intake, (self.partitioner)());
    Ok((logic, PartitionHubSource::new(shared, self.intake)))
  }
}

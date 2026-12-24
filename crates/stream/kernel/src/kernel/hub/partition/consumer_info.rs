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

//! What a partitioner knows of the consumers (`PartitionHub.ConsumerInfo`, `Hub.scala:1088-1117,1311-1330`).

use alloc::format;

use super::consumer_event::ConsumerEvent;
use crate::kernel::{error::StreamError, hub::hub_consumer::HubConsumer, io::IllegalArgumentError};

pub(super) fn unknown_consumer(id: u64) -> StreamError {
  StreamError::from_error(IllegalArgumentError::new(format!("Invalid stream identifier: {id}")))
}

/// The consumers that are attached to a [`PartitionHub`](super::PartitionHub) while its partitioner
/// chooses one of them. There is always at least one.
pub struct ConsumerInfo<'a> {
  consumers: &'a [HubConsumer<ConsumerEvent>],
  queue_size: &'a dyn Fn(u64) -> Option<usize>,
}

impl<'a> ConsumerInfo<'a> {
  /// `consumers` are in the order of their identifiers.
  pub(super) const fn new(
    consumers: &'a [HubConsumer<ConsumerEvent>],
    queue_size: &'a dyn Fn(u64) -> Option<usize>,
  ) -> Self {
    Self { consumers, queue_size }
  }

  /// The number of consumers.
  #[must_use]
  pub const fn size(&self) -> usize {
    self.consumers.len()
  }

  /// The identifiers of the consumers in ascending order.
  pub fn consumer_ids(&self) -> impl ExactSizeIterator<Item = u64> + '_ {
    self.consumers.iter().map(|consumer| consumer.id)
  }

  /// The identifier of the consumer at `index`.
  ///
  /// # Errors
  ///
  /// Returns an error when there are not so many consumers.
  pub fn consumer_id_by_index(&self, index: usize) -> Result<u64, StreamError> {
    self.consumers.get(index).map(|consumer| consumer.id).ok_or_else(|| {
      let size = self.size();
      StreamError::from_error(IllegalArgumentError::new(format!("There is no consumer {index} among {size}")))
    })
  }

  /// The number of elements that wait for the consumer. A larger one than that of the others can mean that
  /// the consumer is slow.
  ///
  /// The consumers go on meanwhile, so the number may be out of date at once.
  ///
  /// # Errors
  ///
  /// Returns an error for a consumer that is not attached.
  pub fn queue_size(&self, consumer_id: u64) -> Result<usize, StreamError> {
    (self.queue_size)(consumer_id).ok_or_else(|| unknown_consumer(consumer_id))
  }
}

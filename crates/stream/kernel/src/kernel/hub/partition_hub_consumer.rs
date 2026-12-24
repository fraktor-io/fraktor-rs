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

//! A consumer attached to a [`PartitionHub`](crate::kernel::hub::PartitionHub).

use crate::kernel::{
  hub::{partition_hub::PartitionHubState, HubPeerStatus, HubPoll},
  sync::{Arc, LockCell},
};

/// Consumer handle of a `PartitionHub` (one materialization of its `Source`).
///
/// Dropping the handle detaches the consumer like [`cancel`](Self::cancel).
pub struct PartitionHubConsumer<T> {
  state: Arc<LockCell<PartitionHubState<T>>>,
  id: usize,
}

impl<T> PartitionHubConsumer<T> {
  pub(crate) const fn new(state: Arc<LockCell<PartitionHubState<T>>>, id: usize) -> Self {
    Self { state, id }
  }

  /// Identifier the partitioner returns to route an element here.
  #[must_use]
  pub const fn id(&self) -> usize {
    self.id
  }

  /// Where this consumer is in its lifecycle.
  #[must_use]
  pub fn status(&self) -> HubPeerStatus {
    self.state.with(|state| state.status(self.id))
  }

  /// Number of elements queued for this consumer (`ConsumerInfo.queueSize`).
  #[must_use]
  pub fn queued(&self) -> usize {
    self.state.with(|state| state.queued(self.id))
  }

  /// Takes the next element queued for this consumer, or reports completion or failure.
  #[must_use]
  pub fn poll(&self) -> HubPoll<T> {
    self.state.with(|state| state.poll(self.id))
  }

  /// Detaches the consumer and discards its queue.
  pub fn cancel(&self) {
    let discarded = self.state.with(|state| state.unregister(self.id));
    drop(discarded);
  }
}

impl<T> Drop for PartitionHubConsumer<T> {
  // Hub.scala:1552-1555: `postStop` sends `UnRegister` however the operator ends.
  fn drop(&mut self) {
    self.cancel();
  }
}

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

//! A producer attached to a [`MergeHub`](crate::kernel::hub::MergeHub).

use crate::kernel::{
  hub::{merge_hub::MergeHubState, HubPeerStatus},
  sync::{Arc, LockCell},
};

/// Producer handle of a `MergeHub` (the materialized `Sink` of `MergeHub.source`).
///
/// Dropping the handle detaches the producer like [`finish`](Self::finish).
pub struct MergeHubProducer<T> {
  state: Arc<LockCell<MergeHubState<T>>>,
  id: usize,
}

impl<T> MergeHubProducer<T> {
  pub(crate) const fn new(state: Arc<LockCell<MergeHubState<T>>>, id: usize) -> Self {
    Self { state, id }
  }

  /// Where this producer is in its lifecycle.
  #[must_use]
  pub fn status(&self) -> HubPeerStatus {
    self.state.with(|state| state.status(self.id))
  }

  /// Buffers `element`; hands it back unless the producer is active and has room in its buffer.
  ///
  /// A full buffer takes elements again after the hub has read half of its size, rounded up.
  ///
  /// # Errors
  ///
  /// Returns the element when the registration is still pending, the buffer of this producer is full,
  /// or the producer was closed.
  pub fn push(&self, element: T) -> Result<(), T> {
    self.state.with(|state| state.push(self.id, element))
  }

  /// Detaches the producer after its upstream finished (`Deregister`).
  pub fn finish(&self) {
    self.state.with(|state| state.finish(self.id));
  }
}

impl<T> Drop for MergeHubProducer<T> {
  // Hub.scala:401-404: `postStop` sends `Deregister` however the operator ends.
  fn drop(&mut self) {
    self.finish();
  }
}

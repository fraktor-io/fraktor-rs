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

//! A consumer attached to a [`BroadcastHub`](crate::kernel::hub::BroadcastHub).

use crate::kernel::{
  hub::{broadcast_hub::BroadcastHubState, HubPeerStatus, HubPoll},
  sync::{Arc, LockCell},
};

/// Consumer handle of a `BroadcastHub` (one materialization of its `Source`).
///
/// Dropping the handle detaches the consumer like [`cancel`](Self::cancel).
pub struct BroadcastHubConsumer<T> {
  state: Arc<LockCell<BroadcastHubState<T>>>,
  id: usize,
}

impl<T: Clone> BroadcastHubConsumer<T> {
  pub(crate) const fn new(state: Arc<LockCell<BroadcastHubState<T>>>, id: usize) -> Self {
    Self { state, id }
  }

  /// Identifier passed to the `on_initialize` callback of `BroadcastHub::process_registrations`.
  #[must_use]
  pub const fn id(&self) -> usize {
    self.id
  }

  /// Where this consumer is in its lifecycle.
  #[must_use]
  pub fn status(&self) -> HubPeerStatus {
    self.state.with(|state| state.status(self.id))
  }

  /// Reads the element at this consumer's offset, or reports completion or failure.
  #[must_use]
  pub fn poll(&self) -> HubPoll<T> {
    let (read, evicted) = self.state.with(|state| state.read(self.id));
    drop(evicted);
    read.map_or_else(|status| HubPoll::from_status(&status), |element| HubPoll::Element(T::clone(&element)))
  }

  /// Detaches the consumer, releasing the elements only it still held in the buffer.
  pub fn cancel(&self) {
    let evicted = self.state.with(|state| state.unregister(self.id));
    drop(evicted);
  }
}

impl<T> Drop for BroadcastHubConsumer<T> {
  // Hub.scala:965-973: `postStop` sends `UnRegister` however the operator ends.
  fn drop(&mut self) {
    let evicted = self.state.with(|state| state.unregister(self.id));
    drop(evicted);
  }
}

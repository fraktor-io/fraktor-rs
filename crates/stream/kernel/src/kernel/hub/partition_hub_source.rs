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

//! The handle through which consumers attach to a
//! [`PartitionHub`](crate::kernel::hub::PartitionHub).

use crate::kernel::{
  hub::{partition_hub::PartitionHubState, PartitionHubConsumer},
  sync::{Arc, LockCell},
};

/// Attaches consumers to a `PartitionHub` from any thread (its materialized `Source`).
pub struct PartitionHubSource<T> {
  state: Arc<LockCell<PartitionHubState<T>>>,
}

impl<T> PartitionHubSource<T> {
  pub(crate) const fn new(state: Arc<LockCell<PartitionHubState<T>>>) -> Self {
    Self { state }
  }

  /// Registers a consumer, pending until the hub processes it or closed at once by an ended hub.
  #[must_use]
  pub fn register(&self) -> PartitionHubConsumer<T> {
    let id = self.state.with(PartitionHubState::register);
    PartitionHubConsumer::new(self.state.clone(), id)
  }
}

impl<T> Clone for PartitionHubSource<T> {
  fn clone(&self) -> Self {
    Self::new(self.state.clone())
  }
}

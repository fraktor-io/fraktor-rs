// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Default snapshot adapter used when no [`SnapshotAdapter`] is configured.

use alloc::format;
use core::any::type_name;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

use crate::{EffectorError, SnapshotAdapter};

/// Stores the state itself (`NoOpSnapshotAdapter.scala:24-26`).
pub(crate) struct NoOpSnapshotAdapter;

impl<S: Clone + Send + Sync + 'static> SnapshotAdapter<S> for NoOpSnapshotAdapter {
  fn adapt_to_journal(&self, state: &S) -> Message {
    Message::new(state.clone())
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<S, ActorError> {
    let state = payload.downcast_ref::<S>().cloned();
    state.ok_or_else(|| EffectorError::SnapshotConversion(format!("the snapshot is not a {}", type_name::<S>())).into())
  }
}

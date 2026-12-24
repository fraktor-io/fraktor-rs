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

use alloc::string::ToString;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

use crate::{EffectorError, SnapshotAdapter};

/// Placeholder adapter that reports [`EffectorError::SnapshotConversion`] if snapshots are used
/// without registering a [`SnapshotAdapter`].
pub(crate) struct NoOpSnapshotAdapter;

impl<S> SnapshotAdapter<S> for NoOpSnapshotAdapter {
  fn adapt_to_journal(&self, _state: &S) -> Message {
    Message::new(())
  }

  fn adapt_from_journal(&self, _payload: &Message) -> Result<S, ActorError> {
    Err(EffectorError::SnapshotConversion("no snapshot adapter configured".to_string()).into())
  }
}

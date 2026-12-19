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

//! The stage's end of the queue, which wakes the reader however the stage goes away.

use super::{SharedBuffer, StreamToAdapterMessage};
use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  sync::{Arc, LockCell},
};

/// Queues `Failed` when dropped unless upstream signalled completion, whether `postStop` ran or the
/// stage was dropped without it (`InputStreamSinkStage.scala:109-111`).
pub(super) struct StageEnd {
  shared: Arc<LockCell<SharedBuffer>>,
  label: &'static str,
}

impl StageEnd {
  pub(super) const fn new(shared: Arc<LockCell<SharedBuffer>>, label: &'static str) -> Self {
    Self { shared, label }
  }
}

impl Drop for StageEnd {
  fn drop(&mut self) {
    let label = self.label;
    SharedBuffer::notify(&self.shared, |buffer| {
      buffer.signal_stop(|| {
        StreamToAdapterMessage::Failed(StreamError::from_error(AbruptStageTerminationError::new(label)))
      })
    });
  }
}

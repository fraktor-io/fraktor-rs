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

//! Stream inspection entry point (`MaterializerState.scala:38-82`).

use core::time::Duration;

use fraktor_actor_kernel::kernel::{actor::ClassicActorSystemProvider, timing::timeout::Timeout};

use super::{StreamMaterializer, StreamSnapshotsFuture, SystemMaterializer};
use crate::kernel::{error::StreamError, stage_actor::StreamSupervisorCommand};

/// "Arbitrary timeout: operation should always be quick, when it times out it will be because the
/// materializer stopped" (`MaterializerState.scala:66`).
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(10);

/// Inspection entry point for the running streams of a [`StreamMaterializer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaterializerState;

impl MaterializerState {
  /// Asks the actors of all running streams of `materializer` for their snapshots
  /// (`MaterializerState.scala:54-60`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when `materializer` has no supervisor, so that no actor runs its
  /// streams.
  pub fn stream_snapshots(materializer: &StreamMaterializer) -> Result<StreamSnapshotsFuture, StreamError> {
    let supervisor = materializer.supervisor().ok_or_else(|| {
      StreamError::from_message("IllegalArgumentException: Unsupported Materializer without a StreamSupervisor")
    })?;
    let question = StreamSupervisorCommand::GetChildrenSnapshots(SNAPSHOT_TIMEOUT);
    Ok(StreamSnapshotsFuture::new(supervisor.actor_ref().ask_with_status(question, Timeout::new(SNAPSHOT_TIMEOUT))))
  }

  /// Asks the actors of all running streams of the default materializer of `system` for their
  /// snapshots (`MaterializerState.scala:43-49`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when `system` refuses its [`SystemMaterializer`] extension.
  pub fn stream_snapshots_of_system(
    system: &(impl ClassicActorSystemProvider + ?Sized),
  ) -> Result<StreamSnapshotsFuture, StreamError> {
    let extension = SystemMaterializer::try_get(system).map_err(StreamError::from_error)?;
    Self::stream_snapshots(extension.materializer())
  }
}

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

//! One run of the inbound streams (`ArteryTcpTransport.scala:295-396`).

use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::{bytes::byte_string::ByteString, sync::Arc};
use fraktor_stream_kernel::kernel::{
  dsl::Flow, error::StreamError, flow_control::SharedKillSwitch, operators::sink::SinkCompletion, traversal::NotUsed,
};

/// What a materialization of the inbound streams leaves behind.
#[derive(Clone)]
pub(crate) struct InboundRun {
  /// Ends the streams of this run and the connections that feed them (`inboundKillSwitch`).
  pub(crate) kill_switch: SharedKillSwitch,
  /// What every connection runs through (`newInboundConnectionFlow`).
  pub(crate) connection: Flow<ByteString, ByteString, NotUsed>,
  /// The ends of the streams, one list for each. The ordinary stream has one end for each lane.
  pub(crate) completed: Vec<Vec<SinkCompletion>>,
  /// Whether a stream of this run has ended already (`Future.firstCompletedOf`).
  pub(crate) has_ended: Arc<AtomicBool>,
}

impl InboundRun {
  /// Whether this is the first end of a stream of the run.
  pub(crate) fn is_first_end(&self) -> bool {
    !self.has_ended.swap(true, Ordering::AcqRel)
  }

  /// Waits for the end of every stream, whether it failed or not.
  pub(crate) async fn all_ended(self) {
    for completed in self.completed.into_iter().flatten() {
      drop(completed.await);
    }
  }
}

/// Waits for the lanes of a stream in their order. The first failure is the one of the stream
/// (`Future.sequence`, `ArteryTcpTransport.scala:478`).
pub(crate) async fn stream_ended(lanes: Vec<SinkCompletion>) -> Result<(), StreamError> {
  for lane in lanes {
    lane.await?;
  }
  Ok(())
}

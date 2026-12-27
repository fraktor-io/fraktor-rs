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

//! The end of one run of an outbound stream (`Association.scala:907-915`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::{actor::scheduler::TaskExecutor, pattern::detached::DetachedFuture, sync::Arc};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  flow_control::{monitor::WatchTerminationFuture, KillSwitch, SharedKillSwitch},
  operators::sink::SinkCompletion,
};

/// The ends of the parts of one run.
#[derive(Clone)]
pub(crate) struct RunCompletion {
  /// The lanes in front of a merge hub. Empty when the one queue of the stream goes straight to the transport.
  lanes: Vec<WatchTerminationFuture>,
  transport: SinkCompletion,
}

impl RunCompletion {
  pub(crate) const fn new(lanes: Vec<WatchTerminationFuture>, transport: SinkCompletion) -> Self {
    Self { lanes, transport }
  }

  /// Whether a part has ended. The others follow it (see [`tear_down_together`](Self::tear_down_together)).
  pub(crate) fn has_begun_to_end(&self) -> bool {
    self.transport.is_completed() || self.lanes.iter().any(|lane| lane.value().is_some())
  }

  /// Waits for the lanes in their order and then for the transport. The first failure is the one of the run
  /// (`allCompleted`, `Association.scala:915`).
  pub(crate) async fn all(self) -> Result<(), StreamError> {
    for lane in self.lanes {
      lane.await?;
    }
    self.transport.await
  }

  /// Ends every part when one part has ended (`Association.scala:907-913`).
  pub(crate) fn tear_down_together(&self, kill_switch: &SharedKillSwitch, executor: &Arc<dyn TaskExecutor>) {
    for lane in &self.lanes {
      let kill_switch = kill_switch.clone();
      DetachedFuture::start(lane.clone(), Arc::clone(executor)).on_complete(
        move |end| match end {
          | Ok(Ok(())) => kill_switch.shutdown(),
          | Ok(Err(reason)) => kill_switch.abort(reason),
          // The executor has stopped with its system, which ends the streams.
          | Err(_) => {},
        },
        Arc::clone(executor),
      );
    }
    // A transport that fails cancels the lanes through the hub.
    let kill_switch = kill_switch.clone();
    DetachedFuture::start(self.transport.clone(), Arc::clone(executor)).on_complete(
      move |end| {
        if matches!(end, Ok(Ok(()))) {
          kill_switch.shutdown();
        }
      },
      Arc::clone(executor),
    );
  }
}

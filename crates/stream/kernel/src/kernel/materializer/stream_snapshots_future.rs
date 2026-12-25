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

//! Answer to a question for the snapshots of the running streams of a materializer
//! (`MaterializerState.requestFromSupervisor`, `MaterializerState.scala:64-72`).

use alloc::vec::Vec;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use fraktor_actor_kernel::kernel::pattern::{StatusAskError, StatusAskFuture};

use super::StreamSnapshot;
use crate::kernel::{error::StreamError, stage_actor::StreamSupervisorReply};

/// Resolves to one [`StreamSnapshot`] for each stream that ran when its actor was asked.
///
/// It fails when a stream actor does not answer in time, or when the materializer stopped.
#[derive(Debug)]
pub struct StreamSnapshotsFuture {
  ask: StatusAskFuture,
}

impl StreamSnapshotsFuture {
  pub(crate) const fn new(ask: StatusAskFuture) -> Self {
    Self { ask }
  }
}

impl Future for StreamSnapshotsFuture {
  type Output = Result<Vec<StreamSnapshot>, StreamError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.ask).poll(cx).map(|answer| {
      let message = answer.map_err(StreamError::from_error)?;
      match message.downcast_ref::<StreamSupervisorReply>() {
        | Some(StreamSupervisorReply::ChildrenSnapshots(snapshots)) => Ok(snapshots.clone()),
        | _ => Err(StreamError::from_error(StatusAskError::UnexpectedReply)),
      }
    })
  }
}

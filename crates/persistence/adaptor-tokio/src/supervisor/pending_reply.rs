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

//! The one reply that every supervised request gets.

use std::mem;

use tokio::sync::mpsc;

use crate::driver::TokioDriverError;

use super::{TokioPersistenceResponse, TokioTaskReply};

/// Sends exactly one reply, when it is dropped.
///
/// A runtime that stops drops its tasks at any point, also before their first poll. The reply then says so.
pub(super) struct PendingReply {
  session_id: u64,
  request_id: u64,
  outcome: Result<TokioPersistenceResponse, TokioDriverError>,
  reply_tx: mpsc::UnboundedSender<TokioTaskReply>,
}

impl PendingReply {
  pub(super) const fn new(session_id: u64, request_id: u64, reply_tx: mpsc::UnboundedSender<TokioTaskReply>) -> Self {
    Self { session_id, request_id, outcome: Err(TokioDriverError::RuntimeStopped), reply_tx }
  }

  pub(super) fn send(mut self, outcome: Result<TokioPersistenceResponse, TokioDriverError>) {
    self.outcome = outcome;
  }
}

impl Drop for PendingReply {
  fn drop(&mut self) {
    let outcome = mem::replace(&mut self.outcome, Err(TokioDriverError::RuntimeStopped));
    drop(self.reply_tx.send(TokioTaskReply { session_id: self.session_id, request_id: self.request_id, outcome }));
  }
}

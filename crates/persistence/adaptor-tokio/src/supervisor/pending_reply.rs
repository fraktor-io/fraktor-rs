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

use fraktor_persistence_port::PersistencePluginId;
use tokio::sync::mpsc;

use crate::driver::TokioDriverError;

use super::{TokioPersistenceResponse, TokioTaskReply};

/// The end of a request, as its task reports it to the supervisor.
pub(super) struct EndedCall {
  pub(super) reply: TokioTaskReply,
  /// The journal plugin whose earlier writes hold back the reply.
  pub(super) ordered_by: Option<PersistencePluginId>,
}

/// Sends exactly one reply, when it is dropped.
///
/// A runtime that stops drops its tasks at any point, also before their first poll. The reply then says so.
pub(super) struct PendingReply {
  session_id: u64,
  request_id: u64,
  ordered_by: Option<PersistencePluginId>,
  outcome: Result<TokioPersistenceResponse, TokioDriverError>,
  reply_tx: mpsc::UnboundedSender<EndedCall>,
}

impl PendingReply {
  pub(super) const fn new(
    session_id: u64,
    request_id: u64,
    ordered_by: Option<PersistencePluginId>,
    reply_tx: mpsc::UnboundedSender<EndedCall>,
  ) -> Self {
    Self { session_id, request_id, ordered_by, outcome: Err(TokioDriverError::RuntimeStopped), reply_tx }
  }

  pub(super) fn send(mut self, outcome: Result<TokioPersistenceResponse, TokioDriverError>) {
    self.outcome = outcome;
  }
}

impl Drop for PendingReply {
  fn drop(&mut self) {
    let outcome = mem::replace(&mut self.outcome, Err(TokioDriverError::RuntimeStopped));
    let reply = TokioTaskReply { session_id: self.session_id, request_id: self.request_id, outcome };
    drop(self.reply_tx.send(EndedCall { reply, ordered_by: self.ordered_by.take() }));
  }
}

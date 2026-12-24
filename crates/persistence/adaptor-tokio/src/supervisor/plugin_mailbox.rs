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

//! How the calls to a plugin start.

use std::{
  future::{poll_fn, Future},
  panic::{catch_unwind, AssertUnwindSafe},
  pin::{pin, Pin},
  task::{ready, Poll},
};

use tokio::{
  spawn,
  sync::{mpsc, oneshot},
  task::unconstrained,
  time::Instant,
};

use crate::driver::TokioDriverError;

use super::TokioPersistenceResponse;

type Call = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What a caller can wait for after it has made a call. Both fail when the runtime drops the call.
pub(super) struct PluginAnswer {
  /// When the plugin received the call.
  pub(super) started: oneshot::Receiver<Instant>,
  pub(super) response: oneshot::Receiver<Result<TokioPersistenceResponse, TokioDriverError>>,
}

/// Starts the calls to one plugin in request order, like the mailbox of a plugin actor in Pekko.
///
/// The first poll of a call hands the request to the plugin and ends before the next call starts.
/// After that, each call runs to its end in a task of its own, even if nobody waits for the answer.
pub(super) struct PluginMailbox {
  calls: mpsc::UnboundedSender<Call>,
}

impl PluginMailbox {
  pub(super) fn open() -> Self {
    let (calls, queued) = mpsc::unbounded_channel();
    drop(spawn(start_calls(queued)));
    Self { calls }
  }

  /// Whether the runtime of the mailbox still runs.
  pub(super) fn is_open(&self) -> bool {
    !self.calls.is_closed()
  }

  pub(super) fn send(
    &self,
    operation: impl Future<Output = TokioPersistenceResponse> + Send + 'static,
  ) -> PluginAnswer {
    let (call, answer) = call(operation);
    drop(self.calls.send(call));
    answer
  }
}

/// Starts a call at once, whatever other calls do.
pub(super) fn start_now(operation: impl Future<Output = TokioPersistenceResponse> + Send + 'static) -> PluginAnswer {
  let (call, answer) = call(operation);
  drop(spawn(call));
  answer
}

fn call(operation: impl Future<Output = TokioPersistenceResponse> + Send + 'static) -> (Call, PluginAnswer) {
  let (start, started) = oneshot::channel();
  let (respond, response) = oneshot::channel();
  let call = Box::pin(async move {
    start.send(Instant::now()).ok();
    drop(respond.send(catch_panic(operation).await));
  });
  (call, PluginAnswer { started, response })
}

/// Reports a panic as a value, so that a dropped call can only mean that the runtime has stopped.
async fn catch_panic<T>(operation: impl Future<Output = T>) -> Result<T, TokioDriverError> {
  let mut operation = pin!(operation);
  poll_fn(|cx| {
    let polled = catch_unwind(AssertUnwindSafe(|| operation.as_mut().poll(cx)));
    Poll::Ready(match polled {
      | Ok(polled) => Ok(ready!(polled)),
      | Err(_) => Err(TokioDriverError::Panicked),
    })
  })
  .await
}

async fn start_calls(mut queued: mpsc::UnboundedReceiver<Call>) {
  while let Some(mut call) = queued.recv().await {
    // Without `unconstrained`, a spent task budget could end the first poll before the plugin has the request.
    let is_running = poll_fn(|cx| {
      let first = catch_unwind(AssertUnwindSafe(|| pin!(unconstrained(call.as_mut())).poll(cx)));
      Poll::Ready(matches!(first, Ok(Poll::Pending)))
    })
    .await;
    if is_running {
      drop(spawn(call));
    } else {
      drop(catch_unwind(AssertUnwindSafe(|| drop(call))));
    }
  }
}

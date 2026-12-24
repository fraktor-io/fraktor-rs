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
  task::{ready, Context, Poll, Waker},
  time::Duration,
};

use tokio::{
  runtime::{Handle, RuntimeFlavor},
  spawn,
  sync::{mpsc, oneshot},
  task::{spawn_blocking, unconstrained},
  time::{timeout, Instant},
};

use crate::driver::TokioDriverError;

use super::TokioPersistenceResponse;

type Call = Pin<Box<dyn Future<Output = ()> + Send>>;

/// How many calls one run of a mailbox starts at most, as on the default dispatcher of Pekko.
const THROUGHPUT: usize = 5;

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

  /// Sends a save or a deletion of snapshots, whose `limit` starts when the plugin receives it.
  ///
  /// As in Pekko, the end of the operation is a message to the plugin actor itself, which then answers the caller.
  /// After a failure or at the limit, it first starts `after_failure`, if there is one. So this happens also when
  /// nobody waits for the operation, and nobody gets the result of `after_failure` (`SnapshotStore.scala:65-126`).
  pub(super) fn send_and_end_here<A>(
    &self,
    operation: impl Future<Output = TokioPersistenceResponse> + Send + 'static,
    limit: Option<Duration>,
    after_failure: Option<A>,
  ) -> PluginAnswer
  where
    A: Future<Output = TokioPersistenceResponse> + Send + 'static,
  {
    let (operation, PluginAnswer { started, response: ended }) = call(operation);
    let (respond, response) = oneshot::channel();
    let calls = self.calls.clone();
    drop(self.calls.send(Box::pin(async move {
      let received = Instant::now();
      drop(spawn(async move {
        let ended = match limit {
          | Some(limit) => timeout(limit.saturating_sub(received.elapsed()), ended).await,
          | None => Ok(ended.await),
        };
        let outcome = match ended {
          | Ok(Ok(outcome)) => outcome,
          // The runtime has stopped and dropped the operation.
          | Ok(Err(_)) => return,
          | Err(_) => Err(TokioDriverError::TimedOut),
        };
        drop(calls.send(end_operation(after_failure, respond, outcome)));
      }));
      operation.await;
    })));
    PluginAnswer { started, response }
  }
}

/// Reports `outcome` to the caller of a snapshot operation. After a failure, the plugin first gets `after_failure`.
fn end_operation(
  after_failure: Option<impl Future<Output = TokioPersistenceResponse> + Send + 'static>,
  respond: oneshot::Sender<Result<TokioPersistenceResponse, TokioDriverError>>,
  outcome: Result<TokioPersistenceResponse, TokioDriverError>,
) -> Call {
  let is_saved = matches!(outcome, Ok(TokioPersistenceResponse::SaveSnapshot(Ok(()))));
  let next = after_failure.filter(|_| !is_saved).map(|operation| call(operation).0);
  Box::pin(async move {
    let Some(mut next) = next else {
      drop(respond.send(outcome));
      return;
    };
    let is_running = poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await;
    drop(respond.send(outcome));
    if is_running {
      next.await;
    }
  })
}

/// Starts a call at once, whatever other calls do.
pub(super) fn start_now(operation: impl Future<Output = TokioPersistenceResponse> + Send + 'static) -> PluginAnswer {
  let (call, answer) = call(operation);
  drop(spawn(off_worker(|| start(call))));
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
  while let Some(call) = queued.recv().await {
    let run = off_worker(move || {
      start(call);
      (1..THROUGHPUT).map_while(|_| queued.try_recv().ok()).for_each(start);
      queued
    });
    let Some(rest) = run.await else { return };
    queued = rest;
  }
}

/// Runs the first polls of calls, in which a plugin can block its thread. Returns `None` when the runtime stops before.
///
/// In Pekko such a plugin costs its dispatcher one thread. A worker of a Tokio runtime keeps some of its tasks to
/// itself, so there the plugin could also stop the reply to its own call. The polls therefore run on the threads that
/// the runtime has for work that blocks. A runtime with a single thread runs them on that thread, like a dispatcher
/// of Pekko with one thread.
async fn off_worker<T: Send + 'static>(polls: impl FnOnce() -> T + Send + 'static) -> Option<T> {
  if Handle::current().runtime_flavor() == RuntimeFlavor::CurrentThread {
    return Some(polls());
  }
  spawn_blocking(polls).await.ok()
}

/// Hands the request of `call` to the plugin, and leaves the rest of the call to a task of its own.
fn start(mut call: Call) {
  // That task polls the call again at once, so nothing has to wake this poll.
  let mut cx = Context::from_waker(Waker::noop());
  // Without `unconstrained`, a spent task budget could end the poll before the plugin has the request.
  let first = catch_unwind(AssertUnwindSafe(|| pin!(unconstrained(call.as_mut())).poll(&mut cx)));
  if matches!(first, Ok(Poll::Pending)) {
    drop(spawn(call));
  } else {
    drop(catch_unwind(AssertUnwindSafe(|| drop(call))));
  }
}

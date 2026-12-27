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

//! A transport whose shutdown ends when the test says so.

use std::{
  error::Error,
  fmt,
  future::{poll_fn, Future},
  sync::{Arc, Mutex, PoisonError},
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::Done;
use fraktor_remote_kernel::kernel::shutdown::RemoteShutdownHandle;

/// Why the shutdown of the transport fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ShutdownRefused;

impl fmt::Display for ShutdownRefused {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the port is stuck")
  }
}

impl Error for ShutdownRefused {}

#[derive(Default)]
struct Slot {
  shutdowns: usize,
  outcome: Option<Result<Done, ShutdownRefused>>,
  waker: Option<Waker>,
}

#[derive(Default)]
pub(crate) struct TestTransport {
  slot: Arc<Mutex<Slot>>,
}

impl TestTransport {
  /// How often the shutdown was asked for.
  pub(crate) fn shutdowns(&self) -> usize {
    self.slot.lock().unwrap_or_else(PoisonError::into_inner).shutdowns
  }

  /// Ends the shutdown that is under way.
  pub(crate) fn end(&self, outcome: Result<Done, ShutdownRefused>) {
    let waker = {
      let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
      slot.outcome = Some(outcome);
      slot.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl RemoteShutdownHandle for TestTransport {
  type Error = ShutdownRefused;

  fn shutdown(&self) -> impl Future<Output = Result<Done, ShutdownRefused>> + Send + 'static {
    self.slot.lock().unwrap_or_else(PoisonError::into_inner).shutdowns += 1;
    let slot = Arc::clone(&self.slot);
    poll_fn(move |context| {
      let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
      match slot.outcome {
        | Some(outcome) => Poll::Ready(outcome),
        | None => {
          slot.waker = Some(context.waker().clone());
          Poll::Pending
        },
      }
    })
  }
}

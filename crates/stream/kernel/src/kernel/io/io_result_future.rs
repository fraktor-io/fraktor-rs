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

//! The materialized `Future[IOResult]` of the file and stream converter stages.

use alloc::vec::Vec;
use core::{
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::kernel::{
  error::StreamError,
  io::IoResult,
  sync::{Arc, LockCell},
};

struct IoResultSlot {
  outcome: Option<Result<IoResult, StreamError>>,
  wakers: DropOneByOne<Vec<Waker>>,
}

/// A write-once cell completed by an IO stage with its [`IoResult`] or a failure.
///
/// Every clone observes the same outcome, and awaiting any clone wakes once the stage completes it.
#[derive(Clone)]
pub struct IoResultFuture {
  slot: Arc<LockCell<IoResultSlot>>,
}

impl Default for IoResultFuture {
  fn default() -> Self {
    Self::new()
  }
}

impl IoResultFuture {
  /// An uncompleted future.
  #[must_use]
  pub fn new() -> Self {
    Self { slot: Arc::new(LockCell::new(IoResultSlot { outcome: None, wakers: DropOneByOne::default() })) }
  }

  /// Returns the outcome once completed (`Future.value`).
  #[must_use]
  pub fn value(&self) -> Option<Result<IoResult, StreamError>> {
    self.slot.with(|slot| slot.outcome.clone())
  }

  /// Returns `true` once completed.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.slot.with(|slot| slot.outcome.is_some())
  }

  /// Completes with `outcome` unless already completed (`Promise.tryComplete`), then wakes the
  /// waiting tasks after the lock is released; returns whether this call completed it.
  pub(crate) fn try_complete(&self, outcome: Result<IoResult, StreamError>) -> bool {
    let mut fresh = Some(outcome);
    let wakers = self.slot.with(|slot| {
      if slot.outcome.is_some() {
        return None;
      }
      slot.outcome = fresh.take();
      Some(mem::take(&mut slot.wakers))
    });
    drop(fresh);
    let Some(wakers) = wakers else { return false };
    for waker in wakers {
      StreamError::run_cleanup(move || waker.wake());
    }
    true
  }
}

impl Future for IoResultFuture {
  type Output = Result<IoResult, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut fresh = Some(cx.waker().clone());
    let ready = self.slot.with(|slot| match &slot.outcome {
      | Some(outcome) => Poll::Ready(outcome.clone()),
      | None => {
        if let Some(waker) = fresh.take_if(|waker| !slot.wakers.iter().any(|known| known.will_wake(waker))) {
          slot.wakers.push(waker);
        }
        Poll::Pending
      },
    });
    drop(fresh);
    ready
  }
}

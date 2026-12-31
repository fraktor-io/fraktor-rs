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

//! Future outcome of one `SinkQueueWithCancel::pull` call (`Future[Option[T]]`).

use core::{
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use crate::kernel::{
  error::StreamError,
  sync::{Arc, CloneSlot, LockCell},
};

enum PullSlot<T> {
  Pending(Option<Waker>),
  Ready(CloneSlot<Result<Option<T>, StreamError>>),
  Taken,
}

/// Completing side of a [`PullFuture`].
pub(super) struct PullPromise<T> {
  slot: Arc<LockCell<PullSlot<T>>>,
}

impl<T> PullPromise<T> {
  pub(super) fn pair() -> (Self, PullFuture<T>) {
    let slot = Arc::new(LockCell::new(PullSlot::Pending(None)));
    (Self { slot: slot.clone() }, PullFuture { slot })
  }

  /// Completes the pull once; later completions are dropped (`Promise.tryComplete`).
  pub(super) fn complete(&self, result: Result<Option<T>, StreamError>) {
    let mut fresh = Some(result);
    let waker = self.slot.with(|slot| match slot {
      | PullSlot::Pending(waker) => {
        let waker = waker.take();
        if let Some(result) = fresh.take() {
          *slot = PullSlot::Ready(CloneSlot::new(result));
        }
        waker
      },
      | PullSlot::Ready(_) | PullSlot::Taken => None,
    });
    drop(fresh);
    if let Some(waker) = waker {
      drop(StreamError::catching(|| waker.wake()));
    }
  }
}

/// Future resolving to the next element (`Some`), the end of the stream (`None`), or the failure of
/// one sink queue pull.
pub struct PullFuture<T> {
  slot: Arc<LockCell<PullSlot<T>>>,
}

impl<T: Clone> PullFuture<T> {
  /// Returns the completed outcome until the future is polled to completion (`Future.value`).
  #[must_use]
  pub fn value(&self) -> Option<Result<Option<T>, StreamError>> {
    let shared = self.slot.with(|slot| match slot {
      | PullSlot::Ready(result) => Some(result.share()),
      | PullSlot::Pending(_) | PullSlot::Taken => None,
    });
    shared.and_then(|cell| cell.read())
  }
}

impl<T> Future for PullFuture<T> {
  type Output = Result<Option<T>, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut fresh = Some(cx.waker().clone());
    let (ready, previous) = self.slot.with(|slot| match slot {
      | PullSlot::Pending(waker) => (None, mem::replace(waker, fresh.take())),
      | PullSlot::Ready(_) => match mem::replace(slot, PullSlot::Taken) {
        | PullSlot::Ready(result) => (Some(result), None),
        | PullSlot::Pending(_) | PullSlot::Taken => (None, None),
      },
      | PullSlot::Taken => (None, None),
    });
    drop(previous);
    drop(fresh);
    ready.and_then(CloneSlot::take).map_or(Poll::Pending, Poll::Ready)
  }
}

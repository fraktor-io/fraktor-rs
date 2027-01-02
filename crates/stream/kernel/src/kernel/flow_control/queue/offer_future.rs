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

//! Future outcome of one `SourceQueueWithComplete::offer` call (`Future[QueueOfferResult]`).

use core::{
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use super::QueueOfferResult;
use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

pub(super) struct OfferSlot {
  result: Option<Result<QueueOfferResult, StreamError>>,
  waker: Option<Waker>,
}

/// Completing side of an [`OfferFuture`].
pub(super) struct OfferPromise {
  slot: Arc<LockCell<OfferSlot>>,
}

impl OfferPromise {
  pub(super) fn pair() -> (Self, OfferFuture) {
    let slot = Arc::new(LockCell::new(OfferSlot { result: None, waker: None }));
    (Self { slot: slot.clone() }, OfferFuture { slot })
  }

  pub(super) fn complete(&self, result: Result<QueueOfferResult, StreamError>) {
    let mut fresh = Some(result);
    let waker = self.slot.with(|slot| {
      if slot.result.is_none() {
        slot.result = fresh.take();
        mem::take(&mut slot.waker)
      } else {
        None
      }
    });
    drop(fresh);
    if let Some(waker) = waker {
      StreamError::run_cleanup(move || waker.wake());
    }
  }
}

/// Future resolving to the [`QueueOfferResult`] (or error) of one asynchronous queue offer.
pub struct OfferFuture {
  slot: Arc<LockCell<OfferSlot>>,
}

impl OfferFuture {
  /// Returns the completed outcome if resolved (`Future.value`).
  #[must_use]
  pub fn value(&self) -> Option<Result<QueueOfferResult, StreamError>> {
    self.slot.with(|slot| slot.result.clone())
  }
}

impl Future for OfferFuture {
  type Output = Result<QueueOfferResult, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut fresh = Some(cx.waker().clone());
    let (ready, previous) = self.slot.with(|slot| match &slot.result {
      | Some(result) => (Some(result.clone()), None),
      | None => (None, mem::replace(&mut slot.waker, fresh.take())),
    });
    drop(previous);
    drop(fresh);
    ready.map_or(Poll::Pending, Poll::Ready)
  }
}

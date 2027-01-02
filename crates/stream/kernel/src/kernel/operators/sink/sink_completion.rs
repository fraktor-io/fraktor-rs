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

//! Per-materialization completion handle materialized by [`ForeachSink`](super::ForeachSink).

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
  sync::{Arc, LockCell},
};

struct CompletionSlot {
  outcome: Option<Result<(), StreamError>>,
  wakers: DropOneByOne<Vec<Waker>>,
}

/// Materialized completion outcome of a single sink materialization (`Future[Done]`).
///
/// Every clone observes the same outcome, and awaiting any clone wakes once the sink terminates.
#[derive(Clone)]
pub struct SinkCompletion {
  outcome: Arc<LockCell<CompletionSlot>>,
}

impl SinkCompletion {
  pub(crate) fn new() -> Self {
    Self { outcome: Arc::new(LockCell::new(CompletionSlot { outcome: None, wakers: DropOneByOne::default() })) }
  }

  pub(crate) fn complete(&self, result: Result<(), StreamError>) {
    let mut fresh = Some(result);
    let wakers = self.outcome.with(|slot| {
      if slot.outcome.is_some() {
        return DropOneByOne::default();
      }
      slot.outcome = fresh.take();
      mem::take(&mut slot.wakers)
    });
    drop(fresh);
    for waker in wakers {
      StreamError::run_cleanup(move || waker.wake());
    }
  }

  /// Returns the terminal outcome once the sink has completed or failed.
  #[must_use]
  pub fn value(&self) -> Option<Result<(), StreamError>> {
    self.outcome.with(|slot| slot.outcome.clone())
  }

  /// Returns `true` once a terminal outcome has been recorded.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.outcome.with(|slot| slot.outcome.is_some())
  }
}

impl Future for SinkCompletion {
  type Output = Result<(), StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut fresh = Some(cx.waker().clone());
    let ready = self.outcome.with(|slot| match &slot.outcome {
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

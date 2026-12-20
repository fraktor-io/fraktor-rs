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

//! Blocking the calling thread on a future of `tokio::sync` until a deadline.

use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::sync::Arc;
use std::task::Wake;
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

#[cfg(test)]
#[path = "wait_test.rs"]
mod tests;

/// Wakes the thread that polls the future by unparking it.
struct Unparker(Thread);

impl Wake for Unparker {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.unpark();
  }
}

/// Polls `future` on the calling thread, parking it between polls, until the
/// future completes or `deadline` passes. Without a deadline it waits until
/// the future completes.
///
/// Returns `None` once the deadline has passed, even for a future that would
/// complete: a caller that loops on it therefore stops at its deadline, and
/// takes what it waited for itself.
///
/// It needs no runtime: the future is woken by whoever completes it, and a
/// spurious unpark only polls it once more.
pub(crate) fn block_until<F: Future>(future: F, deadline: Option<Instant>) -> Option<F::Output> {
  let mut future = pin!(future);
  let waker = Waker::from(Arc::new(Unparker(thread::current())));
  let mut context = Context::from_waker(&waker);
  loop {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
      return None;
    }
    if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
      return Some(output);
    }
    match deadline {
      | Some(deadline) => thread::park_timeout(deadline.saturating_duration_since(Instant::now())),
      | None => thread::park(),
    }
  }
}

/// The deadline `max` from now, or `None` when it lies beyond what an
/// [`Instant`] can hold.
pub(crate) fn deadline_after(max: Duration) -> Option<Instant> {
  Instant::now().checked_add(max)
}

/// Arms the waiter before reading the channel or the signal so a notification
/// after an empty read still completes the wait. Read once more at the bound.
pub(crate) fn poll_within<T>(
  notify: &Notify,
  deadline: Option<Instant>,
  mut take: impl FnMut() -> Option<T>,
) -> Option<T> {
  loop {
    let arrived = notify.notified();
    if let Some(item) = take() {
      return Some(item);
    }
    if block_until(arrived, deadline).is_none() {
      return take();
    }
  }
}

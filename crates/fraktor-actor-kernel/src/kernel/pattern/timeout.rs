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

//! `timeout`, after `org.apache.pekko.pattern.FutureTimeoutSupport.timeout`.

use alloc::format;
use core::future::{poll_fn, Future};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use crate::kernel::routing::TimeoutException;

#[cfg(test)]
#[path = "timeout_test.rs"]
mod tests;

/// Returns the output of `value`, or a [`TimeoutException`] if it has not
/// completed within `duration`.
///
/// Mirrors `timeout(duration, using)(value)` (`FutureTimeoutSupport.scala:97-122`):
/// `value` starts at once, a `value` that is ready on its first poll is
/// returned without starting the wait, and otherwise the first of the two to
/// complete decides. A future reports its completion only when it is polled,
/// so when both have completed by the same later poll the order is not
/// known; `value` is then preferred, as `tokio::time::timeout` does. The
/// deadline is therefore not a cutoff that stops a `value` which completes
/// after the wait did but before the next poll. On a timeout the unfinished `value` is dropped, as
/// Pekko cancels a `CompletableFuture`; the wait is dropped as soon as
/// `value` completes, as Pekko cancels its scheduled timeout. As
/// `retry_with` does, the caller supplies the wait through `wait_for`.
///
/// # Errors
///
/// Returns [`TimeoutException`] when `duration` passes before `value`
/// completes.
pub async fn timeout<F, W>(
  duration: Duration,
  wait_for: impl FnOnce(Duration) -> W,
  value: impl FnOnce() -> F,
) -> Result<F::Output, TimeoutException>
where
  F: Future,
  W: Future<Output = ()>,
{
  let mut value = pin!(value());
  let mut wait_for = Some(wait_for);
  let mut wait = pin!(None::<W>);
  poll_fn(move |context| {
    if let Poll::Ready(output) = value.as_mut().poll(context) {
      return Poll::Ready(Ok(output));
    }
    if let Some(start) = wait_for.take() {
      wait.set(Some(start(duration)));
    }
    match wait.as_mut().as_pin_mut().map(|wait| wait.poll(context)) {
      | Some(Poll::Ready(())) => {
        Poll::Ready(Err(TimeoutException::new(format!("Timeout of {} milliseconds expired", duration.as_millis()))))
      },
      | _ => Poll::Pending,
    }
  })
  .await
}

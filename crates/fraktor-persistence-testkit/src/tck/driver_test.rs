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

use std::{
  future::Future,
  panic::{catch_unwind, AssertUnwindSafe},
  pin::Pin,
  task::{Context, Poll},
  time::{Duration, Instant},
};

use super::{drive_mode_with_timeout, WakeLatch};
use crate::{dilated, tck::TckMode};

struct SelfWakingForever;

impl Future for SelfWakingForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

struct SelfWakingBounded(usize);

impl Future for SelfWakingBounded {
  type Output = usize;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.0 == 0 {
      return Poll::Ready(1025);
    }
    this.0 -= 1;
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

#[test]
fn wake_latch_rejects_pending_notification_after_deadline_expiry() {
  let latch = WakeLatch::default();
  latch.notify();
  assert!(!latch.wait_until(Some(Instant::now())));
}

#[test]
fn driver_enforces_deadline_even_when_future_self_wakes_immediately() {
  for mode in [TckMode::DirectSync, TckMode::DirectAsync] {
    let err = catch_unwind(AssertUnwindSafe(|| {
      drive_mode_with_timeout(mode, SelfWakingForever, dilated(Duration::from_millis(20)));
    }))
    .expect_err("self-waking future must time out once deadline expires");
    let message = err
      .downcast_ref::<String>()
      .map(String::as_str)
      .or_else(|| err.downcast_ref::<&str>().copied())
      .unwrap_or_default();
    assert!(message.contains("timed out"), "unexpected panic message for {mode:?}: {message}");
  }
}

#[test]
fn driver_allows_more_than_1024_pending_polls_within_deadline() {
  for mode in [TckMode::DirectSync, TckMode::DirectAsync] {
    let output = drive_mode_with_timeout(mode, SelfWakingBounded(1025), dilated(Duration::from_secs(5)));
    assert_eq!(output, 1025);
  }
}

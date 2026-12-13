// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests of the completion of a coordinated shutdown run.

use alloc::string::String;
use alloc::task::Wake;
use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use std::sync::Mutex;

use super::CoordinatedShutdownFuture;
use crate::kernel::routing::TimeoutException;
use crate::kernel::sync::{Arc, SpinLockFactory};

/// Polls the completion again when it is woken, as an executor that polls
/// on the waking thread does.
struct RepollingWaker {
  future: Mutex<Option<CoordinatedShutdownFuture>>,
  ready: AtomicUsize,
}

impl Wake for RepollingWaker {
  fn wake(self: Arc<Self>) {
    let future = self.future.lock().unwrap().clone();
    if let Some(mut future) = future {
      let waker = Waker::noop();
      if Pin::new(&mut future).poll(&mut Context::from_waker(waker)).is_ready() {
        self.ready.fetch_add(1, Ordering::AcqRel);
      }
    }
  }
}

#[test]
fn the_first_result_is_kept_and_read_by_every_handle() {
  let completion = CoordinatedShutdownFuture::new(&SpinLockFactory);
  let other = completion.clone();
  assert!(!other.is_completed());

  assert!(completion.complete(Ok(())));
  assert!(!completion.complete(Err(Arc::new(TimeoutException::new(String::from("late"))))));

  assert!(matches!(other.result(), Some(Ok(()))));
}

#[test]
fn a_waiter_is_woken_after_the_lock_is_released() {
  let completion = CoordinatedShutdownFuture::new(&SpinLockFactory);
  let repolling = Arc::new(RepollingWaker { future: Mutex::new(Some(completion.clone())), ready: AtomicUsize::new(0) });
  let waker = Waker::from(Arc::clone(&repolling));
  let mut waiting = completion.clone();
  assert!(Pin::new(&mut waiting).poll(&mut Context::from_waker(&waker)).is_pending());
  assert!(Pin::new(&mut waiting).poll(&mut Context::from_waker(&waker)).is_pending());

  completion.complete(Ok(()));

  assert_eq!(repolling.ready.load(Ordering::Acquire), 1, "one waker for the repeated poll, woken once");
  let mut done = completion;
  assert!(matches!(Pin::new(&mut done).poll(&mut Context::from_waker(&waker)), Poll::Ready(Ok(()))));
}

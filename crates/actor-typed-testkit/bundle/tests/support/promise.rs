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

//! A value completed once from outside, readable as a future.

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

/// Stands for Pekko's `Promise` and Java's `CompletableFuture`: a clone of
/// the promise is the future that completes when the promise is completed.
pub struct Promise<T> {
  slot: Arc<Mutex<(Option<T>, Option<Waker>)>>,
}

impl<T> Clone for Promise<T> {
  fn clone(&self) -> Self {
    Self { slot: Arc::clone(&self.slot) }
  }
}

impl<T> Promise<T> {
  /// Returns a promise not completed yet.
  pub fn new() -> Self {
    Self { slot: Arc::new(Mutex::new((None, None))) }
  }

  /// Completes the promise with `value`, and wakes the future that waits on
  /// it.
  pub fn complete(&self, value: T) {
    let waker = {
      let mut slot = self.slot.lock().unwrap();
      slot.0 = Some(value);
      slot.1.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl<T> Future for Promise<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<T> {
    let mut slot = self.slot.lock().unwrap();
    match slot.0.take() {
      | Some(value) => Poll::Ready(value),
      | None => {
        let previous = slot.1.replace(context.waker().clone());
        drop(slot);
        drop(previous);
        Poll::Pending
      },
    }
  }
}

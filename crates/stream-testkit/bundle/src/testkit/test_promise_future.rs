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

//! The future side of a [`TestPromise`](super::TestPromise) (`Promise.future`).

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll},
};

use fraktor_stream_kernel::kernel::error::StreamError;

use super::test_promise::{lock_slot, PromiseSlot};

/// Completes when its promise completes; the outcome is taken once.
pub struct TestPromiseFuture<T> {
  slot: Arc<Mutex<PromiseSlot<T>>>,
}

impl<T> TestPromiseFuture<T> {
  pub(crate) const fn new(slot: Arc<Mutex<PromiseSlot<T>>>) -> Self {
    Self { slot }
  }
}

impl<T> Future for TestPromiseFuture<T> {
  type Output = Result<T, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // The new waker is cloned and the replaced one dropped outside the lock.
    let fresh = cx.waker().clone();
    let (outcome, replaced) = {
      let mut slot = lock_slot(&self.slot);
      match slot.result.take() {
        | Some(result) => {
          slot.taken = true;
          (Poll::Ready(result), Some(fresh))
        },
        | None => (Poll::Pending, slot.waker.replace(fresh)),
      }
    };
    drop(replaced);
    outcome
  }
}

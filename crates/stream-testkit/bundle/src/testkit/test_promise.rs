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

//! A future completed by the test (`Promise[T]`).

use std::{
  mem,
  sync::{Arc, Mutex, MutexGuard},
  task::Waker,
};

use fraktor_actor_kernel::kernel::UserValue;
use fraktor_stream_kernel::kernel::error::StreamError;

use super::TestPromiseFuture;

pub(crate) struct PromiseSlot<T> {
  pub(crate) result: Option<Result<T, StreamError>>,
  pub(crate) taken: bool,
  pub(crate) future_made: bool,
  pub(crate) waker: Option<Waker>,
}

pub(crate) fn lock_slot<T>(slot: &Mutex<PromiseSlot<T>>) -> MutexGuard<'_, PromiseSlot<T>> {
  slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The completing side of a [`TestPromiseFuture`]; completing it wakes the future's task.
pub struct TestPromise<T> {
  slot: Arc<Mutex<PromiseSlot<T>>>,
}

impl<T> Clone for TestPromise<T> {
  fn clone(&self) -> Self {
    Self { slot: self.slot.clone() }
  }
}

impl<T> TestPromise<T> {
  /// Creates a promise that has not completed.
  #[must_use]
  pub fn new() -> Self {
    Self { slot: Arc::new(Mutex::new(PromiseSlot { result: None, taken: false, future_made: false, waker: None })) }
  }

  /// Returns the future of the promise, which is its only receiver.
  ///
  /// # Panics
  ///
  /// Panics when the future of this promise was already taken.
  #[must_use]
  pub fn future(&self) -> TestPromiseFuture<T> {
    let first = !mem::replace(&mut lock_slot(&self.slot).future_made, true);
    assert!(first, "the future of a TestPromise is taken once");
    TestPromiseFuture::new(self.slot.clone())
  }

  /// Completes the promise with `element` (`Promise.success`).
  pub fn success(&self, element: T) {
    self.complete(Ok(element));
  }

  /// Fails the promise with `error` (`Promise.failure`).
  pub fn failure(&self, error: StreamError) {
    self.complete(Err(error));
  }

  /// Returns whether the promise completed.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    let slot = lock_slot(&self.slot);
    slot.result.is_some() || slot.taken
  }

  fn complete(&self, result: Result<T, StreamError>) {
    let result = UserValue::new(result);
    let waker = {
      let mut slot = lock_slot(&self.slot);
      assert!(slot.result.is_none() && !slot.taken, "promise already completed");
      slot.result = Some(result.into_inner());
      mem::take(&mut slot.waker)
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl<T> Default for TestPromise<T> {
  fn default() -> Self {
    Self::new()
  }
}

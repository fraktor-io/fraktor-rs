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

//! What waits for a [`Promise`](super::Promise).

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use super::Completion;
use crate::kernel::pattern::shared_outcome::OutcomeHandle;

/// The future of a [`Promise`](super::Promise). It ends with a clone of the value, or with
/// the cause of the failure, and gives the same result again when it is polled again.
///
/// A clone waits on its own.
pub struct PromiseFuture<T> {
  outcome: OutcomeHandle<Completion<T>>,
}

impl<T> PromiseFuture<T> {
  pub(super) fn new(outcome: OutcomeHandle<Completion<T>>) -> Self {
    Self { outcome }
  }

  /// Whether there is a result.
  pub fn is_completed(&self) -> bool {
    self.outcome.is_completed()
  }
}

impl<T: Clone> Future for PromiseFuture<T> {
  type Output = Completion<T>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    self.outcome.poll(context.waker()).map(|completion| (*completion).clone())
  }
}

impl<T> Clone for PromiseFuture<T> {
  fn clone(&self) -> Self {
    Self::new(self.outcome.clone())
  }
}

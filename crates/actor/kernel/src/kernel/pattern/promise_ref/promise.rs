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

//! A result that its owner gives once.

use super::{Completion, PromiseFuture};
use crate::kernel::pattern::shared_outcome::{shared_outcome, OutcomeCompleter, OutcomeHandle};
use crate::kernel::sync::Arc;

/// A result that is given once, and the futures that wait for it.
///
/// It stands for `scala.concurrent.Promise`, which `PromiseRef.promise` hands out
/// (`PromiseRef.scala:52-55`). A clone is one more reference to the same promise.
///
/// The futures never end when the last reference goes before there is a result.
pub struct Promise<T> {
  completer: Arc<OutcomeCompleter<Completion<T>>>,
  outcome: OutcomeHandle<Completion<T>>,
}

impl<T: Send + Sync + 'static> Promise<T> {
  /// Makes a promise without a result.
  pub fn new() -> Self {
    let (completer, outcome) = shared_outcome();
    Self { completer: Arc::new(completer), outcome }
  }
}

impl<T: Send + Sync + 'static> Default for Promise<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> Promise<T> {
  /// Completes the promise with a value, or fails it with a cause.
  ///
  /// # Errors
  ///
  /// Returns `completion` when there is a result already, where `tryComplete` of Scala
  /// returns `false`.
  pub fn try_complete(&self, completion: Completion<T>) -> Result<(), Completion<T>> {
    self.completer.try_complete(completion)
  }

  /// Whether there is a result.
  pub fn is_completed(&self) -> bool {
    self.outcome.is_completed()
  }

  /// Returns a future that ends with the result.
  pub fn future(&self) -> PromiseFuture<T> {
    PromiseFuture::new(self.outcome.clone())
  }

  /// What completes the promise without a future that keeps the result.
  pub(super) fn completer(&self) -> Arc<OutcomeCompleter<Completion<T>>> {
    Arc::clone(&self.completer)
  }

  /// Has `callback` called on the thread that completes the promise, or now when there is a
  /// result, as under `ExecutionContext.parasitic`.
  pub(super) fn on_complete(&self, callback: impl FnOnce(Arc<Completion<T>>) + Send + 'static) {
    self.outcome.clone().on_complete(callback);
  }
}

impl<T> Clone for Promise<T> {
  fn clone(&self) -> Self {
    Self { completer: self.completer(), outcome: self.outcome.clone() }
  }
}

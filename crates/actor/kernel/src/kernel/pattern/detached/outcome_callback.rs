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

//! What a detached future calls with its outcome.

use alloc::boxed::Box;

use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_context::{report_panic_of, submit};
use crate::kernel::sync::Arc;

/// A callback that waits for an outcome, and the executor that runs it.
pub(super) struct OutcomeCallback<T> {
  callback: Box<dyn FnOnce(Result<T, ActorError>) + Send>,
  executor: Arc<dyn TaskExecutor>,
}

impl<T: Send + 'static> OutcomeCallback<T> {
  pub(super) fn new(
    callback: impl FnOnce(Result<T, ActorError>) + Send + 'static,
    executor: Arc<dyn TaskExecutor>,
  ) -> Self {
    Self { callback: Box::new(callback), executor }
  }

  /// Hands the call with `outcome` to the executor. Neither a panic of the callback
  /// nor an executor that refuses it unwinds into the one that ends the work: the
  /// executor gets both as a failure to report.
  ///
  /// # Panics
  ///
  /// Panics when the report of a refusal does, which leaves `Promise.complete` or `onComplete`
  /// in Pekko. A panic of the report of a callback leaves the task of the callback, which the
  /// executor reports (`AbstractDispatcher.scala:58-64`).
  pub(super) fn submit(self, outcome: Result<T, ActorError>) {
    let Self { callback, executor } = self;
    let context = Arc::clone(&executor);
    let call = move || report_panic_of(|| callback(outcome), &context);
    if let Err(failure) = submit(&executor, Box::new(call)) {
      failure.report_to(&executor);
    }
  }
}

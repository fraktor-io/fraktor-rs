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

use core::future::Future;

/// Runs a task supplied by the caller on an asynchronous executor.
pub trait TaskSpawner {
  /// The executor's failure to finish a spawned task.
  type Error;

  /// A handle that completes when the spawned task has finished.
  type Join<T: Send + 'static>: Future<Output = Result<T, Self::Error>> + Send;

  /// Starts polling the task and returns its join handle.
  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> Self::Join<T>;

  /// Runs synchronous work away from the async executor's workers.
  fn spawn_blocking<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> Self::Join<T>;

  /// Returns a function that transfers a value to an independent blocking
  /// context for destruction, without waiting for its destructor to finish.
  ///
  /// The function can be called while the task executor is shutting down.
  /// Destruction may complete after a cancelled task has been joined.
  fn detached_dropper<T: Send + 'static>(&self) -> impl FnOnce(T) + Send + 'static + use<Self, T>;
}

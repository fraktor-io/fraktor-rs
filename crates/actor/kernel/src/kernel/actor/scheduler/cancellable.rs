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

//! Cancellation handle for a scheduled task.

use crate::kernel::sync::Arc;

/// Signifies something that can be cancelled.
///
/// Mirrors `org.apache.pekko.actor.Cancellable`. Cancellation is best-effort
/// and idempotent: only the call that transitions a pending task to the
/// cancelled state returns `true`.
pub trait Cancellable: Send + Sync {
  /// Attempts to cancel the scheduled task.
  ///
  /// Returns `true` if this call successfully cancelled the task, or `false`
  /// if it was already cancelled or had already started executing.
  ///
  /// The tasks of the coordinated shutdown answer `true` again when they
  /// were cancelled before, as Pekko's do
  /// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:465-482`).
  fn cancel(&self) -> bool;

  /// Returns `true` if the task has been cancelled.
  fn is_cancelled(&self) -> bool;
}

impl<T: Cancellable + ?Sized> Cancellable for Arc<T> {
  fn cancel(&self) -> bool {
    (**self).cancel()
  }

  fn is_cancelled(&self) -> bool {
    (**self).is_cancelled()
  }
}

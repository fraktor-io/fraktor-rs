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

//! The port for waiting until a one-time operation publishes its result.

/// A signal that lets a caller sleep until an operation completes.
///
/// A notification sent before the wait is retained. Once notified, this
/// signal remains ready, since the operation's completion is permanent.
pub trait CompletionSignal: Send + Sync {
  /// Publishes completion and wakes the waiting caller.
  fn notify(&self);

  /// Sleeps until notified, without a deadline.
  fn wait(&self);
}

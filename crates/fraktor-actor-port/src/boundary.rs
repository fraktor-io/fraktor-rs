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

//! The port that carries values between the shards of a system.

use core::time::Duration;

/// Carries values of type `E` to whoever polls the other end, without looking
/// inside them.
///
/// The kernel's boundary carries its envelopes through a transport; the value
/// stays generic so that an implementation knows nothing of the kernel's types
/// (#946, design §2.5).
pub trait Transport<E: Send>: Send + Sync {
  /// Posts one value for the other end to take. A closed transport drops it.
  fn post(&self, item: E);

  /// Takes one value if one is already waiting.
  fn poll(&self) -> Option<E>;

  /// Waits at most `max` for one value.
  fn poll_within(&self, max: Duration) -> Option<E>;

  /// Returns whether a value was posted and not yet taken.
  fn has_pending(&self) -> bool;

  /// Stops the transport from taking new values.
  fn close(&self);
}

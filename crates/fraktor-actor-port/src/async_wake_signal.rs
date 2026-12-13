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
use core::time::Duration;

use crate::WakeSignal;

/// Lets a task wait on the same signal as callers of [`WakeSignal::wait`].
pub trait AsyncWakeSignal: WakeSignal {
  /// Waits for a notification or for `limit` to pass on the system clock.
  /// `None` waits without a timer. A notification sent before the wait must
  /// be available to it unless another waiter has consumed it.
  fn wait_async(&self, limit: Option<Duration>) -> impl Future<Output = ()> + Send;
}

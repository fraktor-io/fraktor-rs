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

//! Timers of the remote kernel.

use core::time::Duration;

use crate::TimerKey;

/// Schedules and cancels the kernel's timers; a fired timer comes back to the kernel as an input.
pub trait RemoteTimerPort {
  /// Fires `key` once after `delay`, replacing an earlier timer of the same key.
  fn schedule_once(&mut self, key: TimerKey, delay: Duration);

  /// Fires `key` every `interval`, first after `interval`, replacing an earlier timer of the key.
  fn schedule_with_fixed_delay(&mut self, key: TimerKey, interval: Duration);

  /// Cancels the timer of `key`, if any.
  fn cancel(&mut self, key: TimerKey);
}

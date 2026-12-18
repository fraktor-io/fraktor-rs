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

//! Active timer entry tracked by `TimerSchedulerImpl`.

use crate::kernel::actor::scheduler::Cancellable;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// Stored state for one active timer registration.
pub(crate) struct TimerEntry {
  /// User message delivered when the timer fires.
  pub(crate) message: Message,
  /// `false` for single-shot timers; `true` for fixed-delay and fixed-rate timers.
  pub(crate) repeat: bool,
  /// Generation issued when this timer was started.
  pub(crate) generation: u64,
  /// Cancellation handle returned by the underlying `Scheduler`.
  pub(crate) task: Arc<dyn Cancellable>,
}

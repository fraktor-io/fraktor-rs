// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The message that a timer sends to its owner (`TimerMessages.Scheduled`, `GraphStage.scala`).

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_remote_port::TimerKey;

/// What a [`SchedulerRemoteTimer`](super::SchedulerRemoteTimer) sends to its owner. The owner hands it
/// back to [`accept`](super::SchedulerRemoteTimer::accept), which says whether it still counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteTimerSignal(pub(super) Signal);

impl RemoteTimerSignal {
  /// The key of the timer that sent this signal.
  #[must_use]
  pub const fn key(&self) -> TimerKey {
    match self.0 {
      | Signal::Fired { key, .. } | Signal::Refused { key, .. } => key,
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Signal {
  /// The schedule `id` of `key` fired.
  Fired { key: TimerKey, id: u64, repeating: bool },
  /// The scheduler refused to book `key`.
  Refused { key: TimerKey, error: ScheduleError },
}

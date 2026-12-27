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

//! How long one run of a mailbox may keep taking messages.

use core::time::Duration;

use fraktor_actor_kernel_domain::dispatch::DefaultDispatcherPolicy;

/// The time after which a run takes no further message.
///
/// Mirrors `throughput-deadline-time` of a Pekko dispatcher
/// (`reference.conf:625`). Pekko treats a deadline that is not at least one
/// millisecond as no deadline (`AbstractDispatcher.scala:372`), so
/// [`new`](Self::new) gives none for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ThroughputDeadline(Duration);

impl ThroughputDeadline {
  /// A deadline of `duration`, or none when it is under one millisecond.
  pub fn new(duration: Duration) -> Option<Self> {
    Self::resolve(Some(duration), None)
  }

  /// The deadline of a dispatcher whose own section gives `own`, and whose
  /// default dispatcher gives `default`.
  pub(crate) fn resolve(own: Option<Duration>, default: Option<Duration>) -> Option<Self> {
    DefaultDispatcherPolicy::resolve_throughput_deadline(own, default).map(Self)
  }

  /// Returns the moment the run must stop taking messages, when it starts at
  /// `start`.
  /// A deadline too far to add saturates at `Duration::MAX`, which no clock
  /// reaches.
  pub(crate) fn from(self, start: Duration) -> Duration {
    start.saturating_add(self.0)
  }
}

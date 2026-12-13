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

//! Monotonic identity for a `TimerSchedulerImpl` instance.

use portable_atomic::{AtomicU64, Ordering};

/// Monotonically allocated identifier for one `TimerSchedulerImpl` incarnation.
///
/// Mirrors the reference-identity `owner` check in Pekko's
/// `TimerSchedulerImpl` without raw pointer comparison or ABA reuse across
/// actor restarts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TimerOwnerId(u64);

static NEXT_TIMER_OWNER_ID: AtomicU64 = AtomicU64::new(1);

impl TimerOwnerId {
  /// Allocates a fresh, unique owner identifier.
  pub(crate) fn next() -> Self {
    Self(NEXT_TIMER_OWNER_ID.fetch_add(1, Ordering::Relaxed))
  }
}

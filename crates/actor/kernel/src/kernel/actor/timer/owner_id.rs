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

//! Identity of an instance that owns timers.

use crate::kernel::sync::Arc;

/// Tells one instance of a `TimerSchedulerImpl` or of a finite state machine
/// apart from every other.
///
/// Mirrors the reference-identity `owner` check in Pekko's `TimerSchedulerImpl`
/// and `FSM`. Two identities are equal when they are clones of the same one. A
/// scheduled message holds a clone, so the allocation of an old incarnation is
/// not reused while one of its messages can still arrive.
#[derive(Clone, Debug)]
pub(crate) struct TimerOwnerId(Arc<()>);

impl TimerOwnerId {
  /// Creates an identity that differs from every other.
  pub(crate) fn new() -> Self {
    Self(Arc::new(()))
  }
}

impl PartialEq for TimerOwnerId {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

impl Eq for TimerOwnerId {}

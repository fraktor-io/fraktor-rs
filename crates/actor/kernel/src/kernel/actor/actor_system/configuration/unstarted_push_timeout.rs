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

//! How long a sender waits for a top-level actor that is being started.

use core::time::Duration;

use crate::kernel::actor::setup::Setup;

/// The most time a sender waits for a top-level actor that is being started.
///
/// Mirrors `pekko.actor.unstarted-push-timeout` (`reference.conf:142-145`,
/// `ActorSystem.Settings.UnstartedPushTimeout` in `ActorSystem.scala:425`).
/// While the guardian moves what the actor was sent before its start into its
/// mailbox, another thread that sends waits for the end of the move
/// (`RepointableActorRef.scala:222, 267-290`). When the time is over, its
/// message goes to the dead letters. The default is 10 seconds.
///
/// Set it in an actor system's setup. A host that cannot block a caller keeps
/// what it sends meanwhile, and reads no time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UnstartedPushTimeout(Duration);

impl Setup for UnstartedPushTimeout {}

impl Default for UnstartedPushTimeout {
  fn default() -> Self {
    Self::defaults()
  }
}

impl UnstartedPushTimeout {
  /// Returns the 10 seconds of Pekko's `reference.conf`.
  pub const fn defaults() -> Self {
    Self::new(Duration::from_secs(10))
  }

  /// Creates a setting that lets a sender wait for `timeout` at most.
  pub const fn new(timeout: Duration) -> Self {
    Self(timeout)
  }

  /// Returns `pekko.actor.unstarted-push-timeout`.
  pub const fn duration(self) -> Duration {
    self.0
  }
}

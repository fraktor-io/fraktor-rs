// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The default capacity of the stash of a restarting actor.

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};

/// How many messages and signals a supervised actor stashes while it waits for
/// its restart, unless its strategy names a capacity itself.
///
/// Set this in an actor system's setup to override the default of 1000. It
/// stands for `pekko.actor.typed.restart-stash-capacity`
/// (`actor-typed/src/main/resources/reference.conf:27`). A strategy names its
/// own with
/// [`with_stash_capacity`](crate::behavior::RestartSupervisorStrategy::with_stash_capacity).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestartStashCapacity(usize);

impl RestartStashCapacity {
  /// Sets the capacity; with 0, everything that arrives before the restart is
  /// dropped.
  #[must_use]
  pub const fn new(capacity: usize) -> Self {
    Self(capacity)
  }

  /// Returns the capacity.
  #[must_use]
  pub const fn get(self) -> usize {
    self.0
  }

  /// Returns the capacity that `setup` names, or the default.
  pub(crate) fn of(setup: &ActorSystemSetup) -> Self {
    setup.get::<Self>().copied().unwrap_or_default()
  }
}

impl Default for RestartStashCapacity {
  fn default() -> Self {
    Self(1000)
  }
}

impl Setup for RestartStashCapacity {}

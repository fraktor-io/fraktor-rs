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

//! What is known about the thread that drops an actor system (#3601).

/// Whether the thread that drops a system may wait, as far as the execution
/// host can tell.
///
/// The threads of the JVM may always wait, so `close` of Pekko never asks
/// (`ActorSystem.scala:1137-1141`). A worker of an asynchronous runtime may not.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CallerContext {
  /// The host controls the thread and knows that it may wait.
  Blocking,
  /// The thread runs the tasks of an asynchronous runtime.
  Async,
  /// The host cannot tell.
  Unknown,
}

impl CallerContext {
  /// Reads the answer of the host, which is `None` where it cannot tell.
  #[must_use]
  pub const fn from_host(may_block: Option<bool>) -> Self {
    match may_block {
      | Some(true) => Self::Blocking,
      | Some(false) => Self::Async,
      | None => Self::Unknown,
    }
  }

  /// Tells whether the caller may wait on a boundary that allows it or not.
  ///
  /// Both have to agree: a boundary cannot know the thread, and a host cannot
  /// know the boundary.
  #[must_use]
  pub const fn may_block(self, boundary_permits: bool) -> bool {
    boundary_permits && matches!(self, Self::Blocking)
  }

  /// Tells whether the caller may run actors that are ready, such as their
  /// `post_stop`, without waiting for anything.
  ///
  /// On a worker of an asynchronous runtime such a callback could wait for a
  /// task that only this worker can run. Inside the system's own work it would
  /// run in the middle of another actor.
  #[must_use]
  pub const fn may_run_ready_work(self, inside_own_work: bool) -> bool {
    !inside_own_work && !matches!(self, Self::Async)
  }
}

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

//! Failure signalled when an actor watched by `Flow.watch` or `Flow.ask` terminates
//! (`WatchedActorTerminatedException.scala:23-24`).

use alloc::string::String;
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_stream_kernel_domain::actor_interop::WatchedStageKind;

/// Signals that the actor watched by `Flow.watch` (`"Watch"`) or `Flow.ask` (`"ask()"`)
/// terminated before upstream finished.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchedActorTerminatedError {
  watching_stage_name: String,
  target: ActorRef,
}

impl WatchedActorTerminatedError {
  /// Creates the failure naming `watching_stage_name` and the terminated `target`.
  #[must_use]
  pub fn new(watching_stage_name: impl Into<String>, target: ActorRef) -> Self {
    Self { watching_stage_name: watching_stage_name.into(), target }
  }

  /// Creates the failure for `kind` (`"Watch"` or `"ask()"`) and the terminated `target`.
  #[must_use]
  pub fn for_kind(kind: WatchedStageKind, target: ActorRef) -> Self {
    let name = match kind {
      | WatchedStageKind::Watch => "Watch",
      | WatchedStageKind::Ask => "ask()",
    };
    Self::new(name, target)
  }

  /// Returns the name of the stage that watched the terminated actor.
  #[must_use]
  pub fn watching_stage_name(&self) -> &str {
    &self.watching_stage_name
  }

  /// Returns the terminated actor reference.
  #[must_use]
  pub const fn target(&self) -> &ActorRef {
    &self.target
  }
}

impl fmt::Display for WatchedActorTerminatedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Actor watched by [{}] has terminated! Was: {}", self.watching_stage_name, self.target)
  }
}

impl Error for WatchedActorTerminatedError {}

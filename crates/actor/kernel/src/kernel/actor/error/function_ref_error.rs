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

//! Why an actor takes no function reference.

use core::error;
use core::fmt;

use crate::kernel::actor::actor_path::ActorPath;

/// Why an actor takes no function reference.
///
/// In Pekko `addFunctionRef` is a method of `ActorCell`
/// (`dungeon/Children.scala:81-95`), so a caller first needs the cell.
/// [`WeakActorSystem::try_add_function_ref`](crate::kernel::actor::actor_system::WeakActorSystem::try_add_function_ref)
/// returns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FunctionRefError {
  /// The reference is not an actor of a local system, such as a function
  /// reference or the dead letters.
  NotAnActor {
    /// The path of the refused parent.
    parent: ActorPath,
  },
  /// The actor has no cell yet, because its parent has not handled its
  /// `Supervise`. Pekko's `RepointableActorRef` has an `UnstartedCell` until
  /// then (`RepointableActorRef.scala:94-104,112-136`).
  NoCell {
    /// The path of the actor.
    parent: ActorPath,
  },
  /// The actor has ended its function references, or a system is gone.
  Ended {
    /// The path of the actor.
    parent: ActorPath,
  },
}

impl fmt::Display for FunctionRefError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NotAnActor { parent } => write!(formatter, "{parent} is not an actor, so it takes no function reference"),
      | Self::NoCell { parent } => {
        write!(formatter, "{parent} takes no function reference before its parent has started it")
      },
      | Self::Ended { parent } => write!(formatter, "{parent} has ended, so it takes no function reference"),
    }
  }
}

impl error::Error for FunctionRefError {}

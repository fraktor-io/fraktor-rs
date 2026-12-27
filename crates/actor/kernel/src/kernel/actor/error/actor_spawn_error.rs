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

//! Why a parent takes no new child.

use core::error;
use core::fmt;

use crate::kernel::actor::actor_path::ActorPath;

/// Why a parent takes no new child.
///
/// It is apart from the refusal of the name
/// ([`InvalidActorNameError`](super::InvalidActorNameError)) and of the
/// configuration ([`ConfigurationError`](super::ConfigurationError)).
/// [`ActorCreationError::Spawn`](super::ActorCreationError::Spawn) holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActorSpawnError {
  /// The parent or its system is terminating or terminated.
  ///
  /// `ActorCell.makeChild` refuses the child of such a parent
  /// (`dungeon/Children.scala:313-314`). A parent that the actor system did
  /// not create is refused in the same way.
  Terminating,
  /// The parent is not an actor, such as a function reference or the dead
  /// letters. In Pekko only an `ActorCell` has `actorOf`
  /// (`dungeon/Children.scala:59-66`).
  NotAnActor {
    /// The path of the refused parent.
    parent: ActorPath,
  },
}

impl fmt::Display for ActorSpawnError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Terminating => formatter.write_str("cannot create children while terminating or terminated"),
      | Self::NotAnActor { parent } => write!(formatter, "{parent} is not an actor, so it cannot have children"),
    }
  }
}

impl error::Error for ActorSpawnError {}

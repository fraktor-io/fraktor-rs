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

//! What a system asks its provider to create.

use core::fmt;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::Props;
use crate::kernel::executor::children::ReservedName;
use crate::kernel::executor::spawn::SpawnOrigin;
use crate::kernel::executor::SharedTables;

/// An actor about to be created under a name that is reserved for it.
///
/// Holds the arguments of Pekko's `ActorRefProvider.actorOf`
/// (`ActorRefProvider.scala:132-140`). The deployment for the path is not
/// applied yet: the local provider looks it up when it creates the actor.
/// Dropping the request gives the name back, as `makeChild` does when the
/// provider throws (`dungeon/Children.scala:330-338`).
#[must_use = "the actor is not created until a provider takes the request"]
pub struct ActorOfRequest<'a> {
  pub(crate) tables: &'a SharedTables,
  pub(crate) name: ReservedName,
  pub(crate) props: Props,
  pub(crate) supervisor: &'a ActorRef,
  pub(crate) strategy: SupervisorStrategy,
  pub(crate) origin: SpawnOrigin,
  pub(crate) recheck_parent: bool,
  pub(crate) local_only: bool,
}

impl ActorOfRequest<'_> {
  /// Returns the path of the actor, whose name is reserved.
  pub fn path(&self) -> &ActorPath {
    self.name.path()
  }

  /// Returns the recipe of the actor, before the deployment for its path.
  pub const fn props(&self) -> &Props {
    &self.props
  }

  /// Returns the parent of the actor.
  pub const fn supervisor(&self) -> &ActorRef {
    self.supervisor
  }

  /// Returns whether every provider creates the actor locally and looks for no
  /// remote deployment.
  ///
  /// Mirrors `systemService`: it is true for a direct child of `/system`
  /// (`ActorSystem.scala:941-942`) and false for every other actor, also for one
  /// further below `/system` (`dungeon/Children.scala:59-62`).
  pub const fn is_local_only(&self) -> bool {
    self.local_only
  }
}

impl fmt::Debug for ActorOfRequest<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ActorOfRequest")
      .field("path", self.path())
      .field("local_only", &self.local_only)
      .finish_non_exhaustive()
  }
}

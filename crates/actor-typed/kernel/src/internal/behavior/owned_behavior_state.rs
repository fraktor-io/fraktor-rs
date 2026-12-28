// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor identity and mutable state covered by the same exclusive borrow.

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_typed_domain::behavior::ActorOwnershipVerdict;

use crate::context::{ActorContext, WrongActorContextError};

#[cfg(test)]
#[path = "owned_behavior_state_test.rs"]
mod tests;

/// Mirrors the context check in `AbstractBehavior.scala:82-98`. The first
/// delivery binds the instance because constructors do not take a context.
/// Path and incarnation match typed actor reference equality without keeping
/// an actor or its mailbox alive.
pub(super) struct OwnedBehaviorState<S> {
  owner: Option<(ActorPath, i32)>,
  value: S,
}

impl<S> OwnedBehaviorState<S> {
  pub(super) const fn new(value: S) -> Self {
    Self { owner: None, value }
  }

  pub(super) fn for_context<T: 'static>(
    &mut self,
    ctx: &mut dyn ActorContext<T>,
  ) -> Result<&mut S, WrongActorContextError> {
    // Read the same self reference through the kernel when available. Wrapping
    // it in a new typed ActorRef for every delivery would allocate an Arc.
    let mut identity = None;
    ctx.lend_classic(&mut |classic| {
      let actor = classic.self_ref();
      identity = Some((actor.path(), actor.uid()));
    });
    let (path, uid) = identity.unwrap_or_else(|| {
      let actor = ctx.self_ref();
      (actor.path().clone(), actor.uid())
    });
    self.for_actor(path, uid)
  }

  fn for_actor(&mut self, path: ActorPath, uid: i32) -> Result<&mut S, WrongActorContextError> {
    let (bound_incarnation, same_path) = match &self.owner {
      | None => (None, false),
      | Some((owner, incarnation)) => (Some(*incarnation), *owner == path),
    };
    match ActorOwnershipVerdict::decide(bound_incarnation, same_path, uid) {
      | ActorOwnershipVerdict::BindOwner => self.owner = Some((path, uid)),
      | ActorOwnershipVerdict::AllowSameOwner => {},
      | ActorOwnershipVerdict::RejectForeignOwner => return Err(WrongActorContextError),
    }
    Ok(&mut self.value)
  }
}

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

//! A handle that names one actor without keeping where its messages go alive.

use alloc::boxed::Box;

use super::{ActorRef, ActorRefCore, ActorRefIdentity, Endpoint};
use crate::kernel::{
  executor::{NoOpBoundary, ShardBoundary},
  sync::{Arc, Weak},
};

/// A handle that names one actor without keeping where its messages go alive.
///
/// Pekko has no counterpart: a Pekko `ActorRef` is left to the garbage
/// collector, so a closure may hold the reference it is installed in. An
/// [`ActorRef`] owns the place its messages go, so a value that the actor's
/// own endpoint owns, such as the handler of a function reference, cannot
/// hold a strong handle to that actor without a cycle that is never freed.
/// It holds this handle instead and upgrades it when it needs to name the
/// actor.
///
/// [`upgrade`](Self::upgrade) answers a handle while the [`ActorRef`] this one
/// was made from, or a clone of it, still exists. An equal [`ActorRef`] that
/// was made on its own, such as a remote path read a second time, does not
/// count. The answer does not tell whether the actor runs: a stopped actor that
/// a test still holds a handle to upgrades, and a message to it goes to dead
/// letters as it would through that handle.
#[derive(Clone)]
pub struct WeakActorRef {
  identity: ActorRefIdentity,
  core: Weak<ActorRefCore>,
}

impl WeakActorRef {
  pub(super) fn new(identity: ActorRefIdentity, core: Weak<ActorRefCore>) -> Self {
    Self { identity, core }
  }

  /// Returns a handle to the actor while the [`ActorRef`] this one was made
  /// from, or a clone of it, still exists.
  pub fn upgrade(&self) -> Option<ActorRef> {
    self.core.upgrade().map(ActorRef::from_core)
  }

  /// Returns a handle that names the actor and sends nowhere.
  pub(crate) fn unreachable(&self) -> ActorRef {
    let nowhere = Arc::from(Box::new(NoOpBoundary) as Box<dyn ShardBoundary>);
    ActorRef::from_core(Arc::new(ActorRefCore {
      identity: self.identity.clone(),
      endpoint: Endpoint::Boundary(nowhere),
    }))
  }

  /// Returns whether [`upgrade`](Self::upgrade) answers no handle any more,
  /// without making one.
  pub(crate) fn is_gone(&self) -> bool {
    self.core.strong_count() == 0
  }

  /// Returns whether this handle and `other` name the same actor.
  pub(crate) fn same_actor(&self, other: &WeakActorRef) -> bool {
    self.identity == other.identity
  }
}

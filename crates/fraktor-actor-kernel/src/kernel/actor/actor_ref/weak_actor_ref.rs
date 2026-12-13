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

use super::actor_ref_value::ActorRef;
use super::endpoint::WeakEndpoint;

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
/// [`upgrade`](Self::upgrade) answers a handle while some [`ActorRef`] to the
/// same actor still exists. It does not tell whether the actor runs: a
/// stopped actor that a test still holds a handle to upgrades, and a message
/// to it goes to dead letters as it would through that handle.
#[derive(Clone)]
pub struct WeakActorRef {
  identity: ActorRef,
  endpoint: WeakEndpoint,
}

impl WeakActorRef {
  pub(crate) fn new(identity: ActorRef, endpoint: WeakEndpoint) -> Self {
    Self { identity, endpoint }
  }

  /// Returns a handle to the actor while some [`ActorRef`] to it still exists.
  pub fn upgrade(&self) -> Option<ActorRef> {
    self.endpoint.upgrade().map(|endpoint| self.identity.with_endpoint(endpoint))
  }

  /// Returns the handle that names the actor and sends nowhere.
  pub(crate) fn identity(&self) -> &ActorRef {
    &self.identity
  }

  /// Returns whether no [`ActorRef`] to the actor exists any more, without
  /// making one.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn is_gone(&self) -> bool {
    self.endpoint.is_gone()
  }

  /// Returns whether this handle and `other` name the same actor.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn same_actor(&self, other: &WeakActorRef) -> bool {
    self.identity == other.identity
  }
}

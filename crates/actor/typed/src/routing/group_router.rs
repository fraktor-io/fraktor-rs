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

//! The group router and its options.

use alloc::{boxed::Box, string::String, sync::Arc};
use core::num::NonZeroU32;

use crate::{
  actor_system::ActorSystemView,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  internal::routing::{ConsistentHashingLogic, InitialGroupRouterImpl, RandomLogic, RoundRobinLogic, RoutingLogic},
  receptionist::ServiceKey,
};

type LogicFactory<T> = Arc<dyn Fn(&dyn ActorSystemView) -> Box<dyn RoutingLogic<T>> + Send + Sync>;

/// A router that tracks routees registered under a [`ServiceKey`] in the
/// receptionist and forwards messages to them.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.GroupRouter`
/// (`scaladsl/Routers.scala:55-120`) and `GroupRouterBuilder`
/// (`GroupRouterImpl.scala:29-55`). Convert it with [`Behavior::from`] to
/// spawn it. By default a group router uses random routing with
/// `prefer_local_routees = false`.
pub struct GroupRouter<T: 'static> {
  key: ServiceKey<T>,
  prefer_local_routees: bool,
  logic_factory: LogicFactory<T>,
}

impl<T: Send + 'static> GroupRouter<T> {
  pub(crate) fn new(key: ServiceKey<T>) -> Self {
    Self {
      key,
      prefer_local_routees: false,
      logic_factory: Arc::new(|_: &dyn ActorSystemView| Box::new(RandomLogic::new())),
    }
  }

  /// Routes each message to a routee selected at random across all reachable
  /// routees. This is the default for group routers.
  ///
  /// Mirrors `GroupRouter.withRandomRouting()`.
  #[must_use]
  pub fn with_random_routing(self) -> Self {
    self.with_random_routing_prefer_local(false)
  }

  /// Routes each message to a routee selected at random, optionally preferring
  /// local routees when any are available.
  ///
  /// Mirrors `GroupRouter.withRandomRouting(preferLocalRoutees)`.
  #[must_use]
  pub fn with_random_routing_prefer_local(self, prefer_local_routees: bool) -> Self {
    Self {
      prefer_local_routees,
      logic_factory: Arc::new(|_: &dyn ActorSystemView| Box::new(RandomLogic::new())),
      ..self
    }
  }

  /// Routes messages to routees in turn across all reachable routees.
  ///
  /// Mirrors `GroupRouter.withRoundRobinRouting()`.
  #[must_use]
  pub fn with_round_robin_routing(self) -> Self {
    self.with_round_robin_routing_prefer_local(false)
  }

  /// Routes messages to routees in turn, optionally preferring local routees
  /// when any are available.
  ///
  /// Mirrors `GroupRouter.withRoundRobinRouting(preferLocalRoutees)`.
  #[must_use]
  pub fn with_round_robin_routing_prefer_local(self, prefer_local_routees: bool) -> Self {
    Self {
      prefer_local_routees,
      logic_factory: Arc::new(|_: &dyn ActorSystemView| Box::new(RoundRobinLogic::new())),
      ..self
    }
  }

  /// Routes each message to the routee that owns its hash key on a consistent
  /// hashing ring.
  ///
  /// Resets `prefer_local_routees` to `false`, as Pekko's
  /// `GroupRouterBuilder.withConsistentHashingRouting` does.
  ///
  /// Mirrors `GroupRouter.withConsistentHashingRouting`.
  #[must_use]
  pub fn with_consistent_hashing_routing(
    self,
    virtual_nodes_factor: NonZeroU32,
    mapping: impl Fn(&T) -> String + Send + Sync + 'static,
  ) -> Self {
    let mapping: Arc<dyn Fn(&T) -> String + Send + Sync> = Arc::new(mapping);
    Self {
      prefer_local_routees: false,
      logic_factory: Arc::new(move |system: &dyn ActorSystemView| {
        Box::new(ConsistentHashingLogic::new(virtual_nodes_factor, Arc::clone(&mapping), system.address().clone()))
      }),
      ..self
    }
  }
}

impl<T: Send + 'static> From<GroupRouter<T>> for Behavior<T> {
  fn from(router: GroupRouter<T>) -> Self {
    Behaviors::setup(move |ctx: &mut dyn ActorContext<T>| {
      let logic = (router.logic_factory)(ctx.system());
      InitialGroupRouterImpl::start(ctx, router.key.clone(), router.prefer_local_routees, logic)
    })
  }
}

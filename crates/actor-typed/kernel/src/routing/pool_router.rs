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

//! The pool router and its options.

use alloc::{boxed::Box, string::String, sync::Arc};
use core::num::NonZeroU32;

use fraktor_actor_kernel::kernel::UserValue;

use crate::{
  actor_system::ActorSystemView,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  internal::routing::{
    BroadcastPredicate, ConsistentHashingLogic, PoolRouterImpl, RandomLogic, RoundRobinLogic, RoutingLogic,
  },
  props::Props,
};

type LogicFactory<T> = Arc<dyn Fn(&dyn ActorSystemView) -> Box<dyn RoutingLogic<T>> + Send + Sync>;

/// A pool of children that one actor forwards its messages to, with options
/// to change how it routes them.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.PoolRouter`
/// (`scaladsl/Routers.scala:109-169`) and its builder `PoolRouterBuilder`
/// (`PoolRouterImpl.scala:29-71`). Pekko's pool router is itself a behavior;
/// convert it with [`Behavior::from`] to spawn it. Each actor that starts the
/// behavior spawns its own children and routing logic.
pub struct PoolRouter<T: 'static> {
  pool_size: usize,
  behavior: UserValue<Behavior<T>>,
  logic_factory: UserValue<LogicFactory<T>>,
  broadcast: UserValue<Option<BroadcastPredicate<T>>>,
  routee_props: Props,
}

impl<T: Send + 'static> PoolRouter<T> {
  pub(crate) fn new(pool_size: usize, behavior: Behavior<T>) -> Self {
    Self {
      pool_size: Self::positive(pool_size),
      behavior: UserValue::new(behavior),
      logic_factory: Self::logic_factory(|_| Box::new(RoundRobinLogic::new())),
      broadcast: UserValue::new(None),
      routee_props: Props::empty(),
    }
  }

  fn logic_factory(
    make: impl Fn(&dyn ActorSystemView) -> Box<dyn RoutingLogic<T>> + Send + Sync + 'static,
  ) -> UserValue<LogicFactory<T>> {
    UserValue::new(Arc::new(make))
  }

  fn positive(pool_size: usize) -> usize {
    assert!(pool_size >= 1, "pool size must be positive, was {pool_size}");
    pool_size
  }

  /// Routes each message to a routee selected at random.
  ///
  /// Random routing makes it less likely that every `pool_size`-th message
  /// of one producer lands in the mailbox of the same slow actor.
  ///
  /// Mirrors `PoolRouter.withRandomRouting`.
  #[must_use]
  pub fn with_random_routing(self) -> Self {
    Self { logic_factory: Self::logic_factory(|_| Box::new(RandomLogic::new())), ..self }
  }

  /// Routes the messages to the routees in turn, which gives each routee the
  /// same share. This is the default of a pool.
  ///
  /// Mirrors `PoolRouter.withRoundRobinRouting`.
  #[must_use]
  pub fn with_round_robin_routing(self) -> Self {
    Self { logic_factory: Self::logic_factory(|_| Box::new(RoundRobinLogic::new())), ..self }
  }

  /// Routes each message to the routee that owns its hash key on a
  /// consistent hashing ring.
  ///
  /// `virtual_nodes_factor` points on the ring stand for each routee, and
  /// `mapping` gives the hash key of a message. The type of
  /// `virtual_nodes_factor` rules out the `0` that Pekko's logic refuses when
  /// the pool starts (`RoutingLogic.scala:103`).
  ///
  /// Mirrors `PoolRouter.withConsistentHashingRouting`.
  #[must_use]
  pub fn with_consistent_hashing_routing(
    self,
    virtual_nodes_factor: NonZeroU32,
    mapping: impl Fn(&T) -> String + Send + Sync + 'static,
  ) -> Self {
    let mapping: Arc<dyn Fn(&T) -> String + Send + Sync> = Arc::new(mapping);
    Self {
      logic_factory: Self::logic_factory(move |system| {
        Box::new(ConsistentHashingLogic::new(virtual_nodes_factor, Arc::clone(&mapping), system.address().clone()))
      }),
      ..self
    }
  }

  /// Sets the number of routees.
  ///
  /// Mirrors `PoolRouter.withPoolSize`.
  ///
  /// # Panics
  ///
  /// Panics when `pool_size` is `0`.
  #[must_use]
  pub fn with_pool_size(self, pool_size: usize) -> Self {
    Self { pool_size: Self::positive(pool_size), ..self }
  }

  /// Sets the props the routees are spawned with.
  ///
  /// Mirrors `PoolRouter.withRouteeProps`.
  #[must_use]
  pub fn with_routee_props(self, routee_props: impl Into<Props>) -> Self {
    Self { routee_props: routee_props.into(), ..self }
  }

  /// Sends every message that `predicate` accepts to all routees.
  ///
  /// Mirrors `PoolRouter.withBroadcastPredicate`.
  #[must_use]
  pub fn with_broadcast_predicate(self, predicate: impl Fn(&T) -> bool + Send + Sync + 'static) -> Self
  where
    T: Clone,
  {
    Self { broadcast: UserValue::new(Some(BroadcastPredicate::new(predicate))), ..self }
  }
}

impl<T: Send + 'static> From<PoolRouter<T>> for Behavior<T> {
  fn from(router: PoolRouter<T>) -> Self {
    Behaviors::setup(move |ctx: &mut dyn ActorContext<T>| {
      let logic = (router.logic_factory)(ctx.system());
      PoolRouterImpl::start(
        ctx,
        router.pool_size,
        &router.behavior,
        &router.routee_props,
        logic,
        router.broadcast.clone(),
      )
    })
  }
}

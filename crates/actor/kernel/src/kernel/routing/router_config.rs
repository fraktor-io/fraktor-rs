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

//! Router configurations carried by a recipe or resolved from deployment.

mod custom_router_config;
mod from_config;
mod group_router_config;
mod pool_kind;
mod pool_routee_placement;
#[cfg(test)]
mod router_config_test;

pub use custom_router_config::CustomRouterConfig;
pub use from_config::FromConfig;
pub use group_router_config::GroupRouterConfig;
pub use pool_kind::PoolKind;
pub use pool_routee_placement::PoolRouteePlacement;

use alloc::{format, string::String};

use crate::kernel::{
  actor::actor_path::ActorPath,
  actor::supervision::{Directive, RestartLimit, RestartWindow, SupervisorStrategy},
  actor::Props,
  dispatch::DEFAULT_DISPATCHER_ID,
  routing::{consistent_hashing::ConsistentHashMapping, Resizer},
  sync::Arc,
};

/// A pool router configuration: the pool, the number of routees, the
/// dispatcher of the router head, the resizer, the strategy that supervises
/// the routees, and whether the routees run on the pool's own dispatcher.
///
/// Mirrors the pool routers of `org.apache.pekko.routing` (`RoundRobinPool`
/// and its siblings): `nrOfInstances`, `routerDispatcher`, `resizer`,
/// `supervisorStrategy` and `usePoolDispatcher`. The dispatcher of the
/// routees is the recipe's own dispatcher (`Props::with_dispatcher`); the
/// head's dispatcher is `router_dispatcher`, which is what the original's
/// pool `withDispatcher` sets.
///
/// Broadcast, RoundRobin, Random, SmallestMailbox, and ScatterGatherFirstCompleted
/// pools create child routees when the router starts. A pool with a resizer
/// grows and shrinks as the resizer asks (`ResizablePoolCell`).
#[derive(Clone, Debug)]
pub struct RouterConfig {
  /// The routing strategy for the pool.
  pub pool: PoolKind,
  /// The initial number of routees in the pool.
  pub nr_of_instances: usize,
  /// The dispatcher of the router head, when one is named.
  pub router_dispatcher: Option<String>,
  resizer: Option<Arc<dyn Resizer>>,
  supervisor_strategy: Option<SupervisorStrategy>,
  use_pool_dispatcher: bool,
  hash_mapping: Option<ConsistentHashMapping>,
  negative_nr_of_instances: Option<i32>,
  routee_placement: Option<Arc<dyn PoolRouteePlacement>>,
}

impl RouterConfig {
  /// Creates a pool of `nr_of_instances` routees routed by `pool`, with the
  /// default dispatcher for the head, no resizer, `Pool.defaultSupervisorStrategy`
  /// and the routees on the recipe's dispatcher.
  ///
  /// Mirrors `RoundRobinPool(nrOfInstances)` and its siblings.
  pub fn new(pool: PoolKind, nr_of_instances: usize) -> Self {
    Self {
      pool,
      nr_of_instances,
      router_dispatcher: None,
      resizer: None,
      supervisor_strategy: None,
      use_pool_dispatcher: false,
      hash_mapping: None,
      negative_nr_of_instances: None,
      routee_placement: None,
    }
  }

  /// Creates a pool with the size a deployment section writes, in the
  /// original's `Int` range.
  ///
  /// A size below zero creates no routees, as `RoutedActorCell.start` does,
  /// and is kept as written for [`negative_nr_of_instances`](Self::negative_nr_of_instances).
  pub fn with_written_size(pool: PoolKind, nr_of_instances: i32) -> Self {
    let mut config = Self::new(pool, usize::try_from(nr_of_instances).unwrap_or(0));
    if nr_of_instances < 0 {
      config.negative_nr_of_instances = Some(nr_of_instances);
    }
    config
  }

  /// Returns the size as written when a deployment section wrote one below
  /// zero, as the original's `nrOfInstances` keeps it; such a pool has no
  /// routees and [`nr_of_instances`](Self::nr_of_instances) is zero.
  #[must_use]
  pub fn negative_nr_of_instances(&self) -> Option<i32> {
    if self.nr_of_instances == 0 {
      self.negative_nr_of_instances
    } else {
      None
    }
  }

  /// Returns a copy of this configuration whose head runs on `dispatcher`.
  ///
  /// Mirrors the pools' `withDispatcher`.
  #[must_use]
  pub fn with_router_dispatcher(mut self, dispatcher: &str) -> Self {
    self.router_dispatcher = Some(String::from(dispatcher));
    self
  }

  /// Returns a copy of this configuration with `resizer`.
  ///
  /// Mirrors the pools' `withResizer`.
  #[must_use]
  pub fn with_resizer(mut self, resizer: impl Resizer) -> Self {
    self.resizer = Some(<dyn Resizer>::shared(resizer));
    self
  }

  /// Returns a copy of this configuration whose head supervises the routees
  /// with `strategy`.
  ///
  /// Mirrors the pools' `withSupervisorStrategy`.
  #[must_use]
  pub fn with_supervisor_strategy(mut self, strategy: SupervisorStrategy) -> Self {
    self.supervisor_strategy = Some(strategy);
    self
  }

  /// Returns a copy of this configuration that runs the routees on the
  /// pool's own dispatcher when `use_pool_dispatcher` is `true`.
  ///
  /// Mirrors the pools' `usePoolDispatcher` parameter, which a deployment
  /// section sets when it has a `pool-dispatcher`. A routee whose recipe
  /// names no dispatcher then runs on the dispatcher registered as
  /// `pekko.actor.deployment.<path of the router without /user>.pool-dispatcher`.
  #[must_use]
  pub fn with_pool_dispatcher(mut self, use_pool_dispatcher: bool) -> Self {
    self.use_pool_dispatcher = use_pool_dispatcher;
    self
  }

  /// Returns a copy of this configuration with `hash_mapping` for consistent
  /// hashing pools.
  ///
  /// Mirrors `ConsistentHashingPool.hashMapping` / `withHashMapper`.
  #[must_use]
  pub fn with_hash_mapping(mut self, hash_mapping: ConsistentHashMapping) -> Self {
    self.hash_mapping = Some(hash_mapping);
    self
  }

  /// Returns the consistent hash mapping, when one is set.
  #[must_use]
  pub fn hash_mapping(&self) -> Option<&ConsistentHashMapping> {
    self.hash_mapping.as_ref()
  }

  /// Returns a copy of this configuration whose routees are deployed as `routee_placement` says, or as the
  /// routees of a local pool for `None`.
  #[must_use]
  pub fn with_routee_placement(mut self, routee_placement: Option<Arc<dyn PoolRouteePlacement>>) -> Self {
    self.routee_placement = routee_placement;
    self
  }

  /// Returns the placement of the routees, when a provider decides it.
  #[must_use]
  pub const fn routee_placement(&self) -> Option<&Arc<dyn PoolRouteePlacement>> {
    self.routee_placement.as_ref()
  }

  /// Returns the dispatcher of the router head: the one named, or the
  /// default dispatcher, the pools' default `routerDispatcher`.
  pub(crate) fn head_dispatcher(&self) -> &str {
    self.router_dispatcher.as_deref().unwrap_or(DEFAULT_DISPATCHER_ID)
  }

  /// Returns this configuration with the hash mapping of another
  /// consistent-hashing pool, set or not, as
  /// `copy(hashMapping = otherRouter.hashMapping)` does
  /// (`ConsistentHashing.scala:359`).
  pub(crate) fn with_hash_mapping_of(mut self, other: &RouterConfig) -> Self {
    self.hash_mapping.clone_from(&other.hash_mapping);
    self
  }

  /// Returns the resizer, when one is set.
  ///
  /// Mirrors `Pool.resizer`.
  pub fn resizer(&self) -> Option<&dyn Resizer> {
    self.resizer.as_deref()
  }

  /// Returns the resizer as the pool's endpoint shares it.
  pub(crate) fn shared_resizer(&self) -> Option<&Arc<dyn Resizer>> {
    self.resizer.as_ref()
  }

  /// Returns the strategy set for the routees, or `None` for
  /// `Pool.defaultSupervisorStrategy`, which escalates every failure.
  ///
  /// Mirrors `Pool.supervisorStrategy`.
  pub fn supervisor_strategy(&self) -> Option<&SupervisorStrategy> {
    self.supervisor_strategy.as_ref()
  }

  /// Returns whether the routees run on the pool's own dispatcher.
  ///
  /// Mirrors `Pool.usePoolDispatcher`.
  pub fn use_pool_dispatcher(&self) -> bool {
    self.use_pool_dispatcher
  }

  /// Returns this configuration with the supervisor strategy and the
  /// resizer that it leaves unset taken from `other`.
  ///
  /// Mirrors `PoolOverrideUnsetConfig.overrideUnsetConfig`
  /// (`RouterConfig.scala:116-133`) for another pool: the strategy is taken
  /// when this one is the default and the other's is not, and the resizer
  /// when this one has none. Every other value stays this configuration's.
  #[must_use]
  pub fn override_unset_config(&self, other: &RouterConfig) -> RouterConfig {
    self.override_unset(other.supervisor_strategy(), other.shared_resizer())
  }

  /// Returns the strategy the head supervises its routees with: the one
  /// set, or `Pool.defaultSupervisorStrategy`
  /// (`OneForOneStrategy() { case _ => Escalate }`, `RouterConfig.scala`),
  /// which escalates every failure of a routee to the router's parent.
  pub(crate) fn routee_supervisor_strategy(&self) -> SupervisorStrategy {
    self.supervisor_strategy.clone().unwrap_or_else(Self::default_pool_strategy)
  }

  /// Returns `routee_props` with the pool's own dispatcher when the pool
  /// uses one and the recipe names the default dispatcher.
  ///
  /// Mirrors `Pool.enrichWithPoolDispatcher` (`RouterConfig.scala`): the
  /// dispatcher is `pekko.actor.deployment.` followed by the router's path
  /// without its first element (`/user`) and `.pool-dispatcher`.
  pub(crate) fn enrich_with_pool_dispatcher(&self, routee_props: Props, router_path: &ActorPath) -> Props {
    // An empty name is `NoDispatcherGiven`, which Pekko's `Props.dispatcher`
    // reads as the default dispatcher (`Props.scala:159-162`).
    let default = matches!(routee_props.dispatcher(), None | Some("" | DEFAULT_DISPATCHER_ID));
    if !self.use_pool_dispatcher || !default {
      return routee_props;
    }
    let path: String = router_path.elements().iter().skip(1).map(|element| format!("/{element}")).collect();
    routee_props.with_dispatcher(&format!("pekko.actor.deployment.{path}.pool-dispatcher"))
  }

  /// `Pool.defaultSupervisorStrategy`.
  pub(crate) fn default_pool_strategy() -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
      .with_decider(|_, _| Directive::Escalate)
  }

  /// Takes the strategy and the resizer that this configuration leaves unset
  /// from another pool's `strategy` and `resizer`.
  pub(crate) fn override_unset(
    &self,
    strategy: Option<&SupervisorStrategy>,
    resizer: Option<&Arc<dyn Resizer>>,
  ) -> RouterConfig {
    let mut merged = self.clone();
    if merged.supervisor_strategy.is_none() {
      merged.supervisor_strategy = strategy.cloned();
    }
    if merged.resizer.is_none() {
      merged.resizer = resizer.cloned();
    }
    merged
  }
}

impl PartialEq for RouterConfig {
  /// Compares as the original's pool case classes do. The supervisor
  /// strategies compare as Pekko's strategies do, and an unset strategy is
  /// `Pool.defaultSupervisorStrategy`.
  ///
  /// An unnamed head dispatcher compares as the default dispatcher, the
  /// pools' default `routerDispatcher` (`Dispatchers.DefaultDispatcherId`).
  fn eq(&self, other: &Self) -> bool {
    self.pool == other.pool
      && self.nr_of_instances == other.nr_of_instances
      && self.negative_nr_of_instances() == other.negative_nr_of_instances()
      && self.head_dispatcher() == other.head_dispatcher()
      && <dyn Resizer>::options_equal_as_pekko(self.resizer(), other.resizer())
      && self.use_pool_dispatcher == other.use_pool_dispatcher
      && self.hash_mapping == other.hash_mapping
      && self.routee_placement.as_deref() == other.routee_placement.as_deref()
      && self.routee_supervisor_strategy().equals_as_pekko(&other.routee_supervisor_strategy())
  }
}

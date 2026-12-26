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

//! The typed value of one `pekko.actor.deployment` section.

use alloc::{collections::BTreeMap, string::String, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel_domain::actor::DeploySetting;
use fraktor_actor_port::executor::ExecutorSettings;

use super::{
  deployment_value::DeploymentValue, number_of_instances::NumberOfInstances,
  optimal_size_exploring_resizer_section::OptimalSizeExploringResizerSection, resizer_section::ResizerSection,
  router_selection::RouterSelection,
};

const ROUTER: RouterSelection = RouterSelection::FromCode;
const NR_OF_INSTANCES: NumberOfInstances = NumberOfInstances::Value(1);
const WITHIN: Duration = Duration::from_secs(5);
const VIRTUAL_NODES_FACTOR: u32 = 10;
const TAIL_CHOPPING_INTERVAL: Duration = Duration::from_millis(10);

/// One section of `pekko.actor.deployment`, as a typed value.
///
/// Each key is a [`DeploySetting`]: [`Given`](DeploySetting::Given) with the
/// value the section's configuration holds, or
/// [`NotGiven`](DeploySetting::NotGiven) when the configuration does not hold
/// the key. [`default`](Self::default) holds every key with reference.conf's
/// `pekko.actor.deployment.default` value, as the configuration
/// `Deployer.parseConfig` keeps after `config.withFallback(default)`
/// (`Deployer.scala:271`); [`empty`](Self::empty) holds none, as the empty
/// `config` of a `Deploy` built in code (`Deployer.scala:70`). A section handed
/// to the [`Deployer`](super::Deployer) is the configuration as written: it is
/// written over [`empty`](Self::empty), for example
/// `DeploymentSection { router: RouterSelection::RoundRobinPool.into(), ..DeploymentSection::empty() }`,
/// and the deployer fills the defaults in. A section written over
/// [`default`](Self::default) holds every key as written, the `resizer` object
/// included, so the deployer enables a resizer for its pool
/// (`Deployer.scala:288-291`).
/// The port has no configuration file, so a `default` section supplied by a
/// user cannot be layered over the others; the `Deployer` skips that key.
#[derive(Clone, PartialEq, Debug)]
pub struct DeploymentSection {
  /// The `router` of the section.
  pub router: DeploySetting<RouterSelection>,
  /// The `nr-of-instances` of the section.
  pub nr_of_instances: DeploySetting<NumberOfInstances>,
  /// The `within` of the section; the default is five seconds.
  pub within: DeploySetting<Duration>,
  /// The `virtual-nodes-factor` of the section; the default is ten.
  /// The pool and group constructors of the original do not read it
  /// for consistent hashing, so it never reaches a result.
  pub virtual_nodes_factor: DeploySetting<u32>,
  /// The `dispatcher` of the section; the default is the empty name,
  /// `NoDispatcherGiven`.
  pub dispatcher: DeploySetting<String>,
  /// The `mailbox` of the section; the default is the empty name,
  /// `NoMailboxGiven`.
  pub mailbox: DeploySetting<String>,
  /// The `resizer` object of the section, key by key. A section the
  /// [`Deployer`](super::Deployer) reads enables the resizer when the section
  /// as written holds this object at all, even with `enabled = off` written
  /// out, as the original does for backwards compatibility
  /// (`Deployer.scala:288-291`).
  pub resizer: DeploySetting<ResizerSection>,
  /// The `optimal-size-exploring-resizer` object of the section, key by
  /// key; the resizer is enabled when its `enabled` reads on. Enabling both
  /// `resizer` and `optimal_size_exploring_resizer` is refused with
  /// [`DeployError::ResizerInitialization`](super::DeployError::ResizerInitialization).
  pub optimal_size_exploring_resizer: DeploySetting<OptimalSizeExploringResizerSection>,
  /// Whether the section names a `pool-dispatcher`; the original's
  /// `config.hasPath("pool-dispatcher")`.
  pub pool_dispatcher_given: bool,
  /// Executor kind, parallelism parameters, and `throughput` of the section's
  /// `pool-dispatcher` (`pekko.actor.deployment.<path>.pool-dispatcher`), when
  /// configured. Setting this also marks `pool-dispatcher` as present.
  pub pool_dispatcher: DeploySetting<ExecutorSettings>,
  /// The `routees.paths` the group kinds read; empty by default.
  pub routees_paths: DeploySetting<Vec<String>>,
  /// The `tail-chopping-router.interval` of the section; the default
  /// is ten milliseconds.
  pub tail_chopping_interval: DeploySetting<Duration>,
  /// The keys of the section that the fields above do not hold, with
  /// their values and types as written; empty by default. A router named by
  /// [`CustomRouterRegistry`](super::CustomRouterRegistry) reads them,
  /// as the original's router reads the section's `Config` (`foo = bar`).
  pub settings: BTreeMap<String, DeploymentValue>,
}

impl Default for DeploymentSection {
  /// The values of reference.conf's `pekko.actor.deployment.default`.
  fn default() -> Self {
    Self {
      router: DeploySetting::Given(ROUTER),
      nr_of_instances: DeploySetting::Given(NR_OF_INSTANCES),
      within: DeploySetting::Given(WITHIN),
      virtual_nodes_factor: DeploySetting::Given(VIRTUAL_NODES_FACTOR),
      dispatcher: DeploySetting::Given(String::new()),
      mailbox: DeploySetting::Given(String::new()),
      resizer: DeploySetting::Given(ResizerSection::default()),
      optimal_size_exploring_resizer: DeploySetting::Given(OptimalSizeExploringResizerSection::default()),
      pool_dispatcher_given: false,
      pool_dispatcher: DeploySetting::NotGiven,
      routees_paths: DeploySetting::Given(Vec::new()),
      tail_chopping_interval: DeploySetting::Given(TAIL_CHOPPING_INTERVAL),
      settings: BTreeMap::new(),
    }
  }
}

impl DeploymentSection {
  /// The section of an empty configuration: no key is given.
  #[must_use]
  pub fn empty() -> Self {
    Self {
      router: DeploySetting::NotGiven,
      nr_of_instances: DeploySetting::NotGiven,
      within: DeploySetting::NotGiven,
      virtual_nodes_factor: DeploySetting::NotGiven,
      dispatcher: DeploySetting::NotGiven,
      mailbox: DeploySetting::NotGiven,
      resizer: DeploySetting::NotGiven,
      optimal_size_exploring_resizer: DeploySetting::NotGiven,
      pool_dispatcher_given: false,
      pool_dispatcher: DeploySetting::NotGiven,
      routees_paths: DeploySetting::NotGiven,
      tail_chopping_interval: DeploySetting::NotGiven,
      settings: BTreeMap::new(),
    }
  }

  /// Returns this section with the keys it does not give taken from
  /// `other`, as `config.withFallback(other.config)` does in
  /// `Deploy.withFallback` (`Deployer.scala:112`): each typed key by
  /// [`DeploySetting::with_fallback`], the `resizer` and
  /// `optimal-size-exploring-resizer` objects key by key when both hold them
  /// ([`DeploySetting::with_fallback_nested`]), each key of
  /// [`settings`](Self::settings) from this section when it has it, and
  /// `pool-dispatcher` when either section has it. `routees.paths` is one
  /// list, taken whole, and `tail-chopping-router.interval` one leaf.
  #[must_use]
  pub fn with_fallback(self, other: DeploymentSection) -> Self {
    Self {
      router: self.router.with_fallback(other.router),
      nr_of_instances: self.nr_of_instances.with_fallback(other.nr_of_instances),
      within: self.within.with_fallback(other.within),
      virtual_nodes_factor: self.virtual_nodes_factor.with_fallback(other.virtual_nodes_factor),
      dispatcher: self.dispatcher.with_fallback(other.dispatcher),
      mailbox: self.mailbox.with_fallback(other.mailbox),
      resizer: self.resizer.with_fallback_nested(other.resizer, ResizerSection::with_fallback),
      optimal_size_exploring_resizer: self
        .optimal_size_exploring_resizer
        .with_fallback_nested(other.optimal_size_exploring_resizer, OptimalSizeExploringResizerSection::with_fallback),
      pool_dispatcher_given: presence(self.pool_dispatcher_given)
        .with_fallback(presence(other.pool_dispatcher_given))
        .given()
        .is_some(),
      pool_dispatcher: self
        .pool_dispatcher
        .with_fallback_nested(other.pool_dispatcher, ExecutorSettings::with_fallback),
      routees_paths: self.routees_paths.with_fallback(other.routees_paths),
      tail_chopping_interval: self.tail_chopping_interval.with_fallback(other.tail_chopping_interval),
      settings: layered_settings(self.settings, other.settings),
    }
  }

  /// The `router` the section reads, reference.conf's default when unset.
  pub(crate) fn read_router(&self) -> &RouterSelection {
    self.router.given_or(&ROUTER)
  }

  /// The `nr-of-instances` the section reads, reference.conf's default when unset.
  pub(crate) fn read_nr_of_instances(&self) -> &NumberOfInstances {
    self.nr_of_instances.given_or(&NR_OF_INSTANCES)
  }

  /// The `within` the section reads, reference.conf's default when unset.
  pub(crate) fn read_within(&self) -> Duration {
    *self.within.given_or(&WITHIN)
  }

  /// The `resizer` object the section holds, when it holds one.
  pub(crate) fn read_resizer(&self) -> Option<&ResizerSection> {
    self.resizer.given()
  }

  /// The `optimal-size-exploring-resizer` object the section holds, when it holds one.
  pub(crate) fn read_optimal_size_exploring_resizer(&self) -> Option<&OptimalSizeExploringResizerSection> {
    self.optimal_size_exploring_resizer.given()
  }

  /// The `routees.paths` the section reads; none when unset.
  pub(crate) fn read_routees_paths(&self) -> &[String] {
    self.routees_paths.given().map_or(&[], Vec::as_slice)
  }

  /// The `tail-chopping-router.interval` the section reads, reference.conf's default when unset.
  pub(crate) fn read_tail_chopping_interval(&self) -> Duration {
    *self.tail_chopping_interval.given_or(&TAIL_CHOPPING_INTERVAL)
  }

  /// Whether the section configures a `pool-dispatcher`, either by setting
  /// [`pool_dispatcher_given`](Self::pool_dispatcher_given) or by providing
  /// [`pool_dispatcher`](Self::pool_dispatcher) settings.
  pub(crate) fn has_pool_dispatcher(&self) -> bool {
    self.pool_dispatcher_given || self.pool_dispatcher.given().is_some()
  }

  /// The [`ExecutorSettings`] of the section's `pool-dispatcher`, when given.
  pub(crate) fn read_pool_dispatcher(&self) -> Option<ExecutorSettings> {
    self.pool_dispatcher.given().copied()
  }
}

/// A key that holds no value, such as `pool-dispatcher`, as a setting: given
/// when the configuration holds it.
fn presence(held: bool) -> DeploySetting<()> {
  if held {
    DeploySetting::Given(())
  } else {
    DeploySetting::NotGiven
  }
}

/// The keys of two `settings`, each taken from the preferred configuration
/// when it holds it and from the other one otherwise.
fn layered_settings(
  preferred: BTreeMap<String, DeploymentValue>,
  mut fallback: BTreeMap<String, DeploymentValue>,
) -> BTreeMap<String, DeploymentValue> {
  let mut layered: BTreeMap<String, DeploymentValue> = preferred
    .into_iter()
    .filter_map(|(key, value)| {
      let theirs = fallback.remove(&key).map_or(DeploySetting::NotGiven, DeploySetting::Given);
      DeploySetting::Given(value).with_fallback(theirs).given().cloned().map(|value| (key, value))
    })
    .collect();
  layered.append(&mut fallback);
  layered
}

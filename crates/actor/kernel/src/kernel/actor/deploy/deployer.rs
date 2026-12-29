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

//! The deployer: typed sections in, deployments out, lookup by path.

use alloc::{string::String, vec::Vec};
use core::time::Duration;

use fraktor_actor_domain::actor::DeploySetting;
use fraktor_actor_port::executor::ExecutorSettings;

use super::{
  custom_router_registry::CustomRouterRegistry, default_resizer::DefaultResizer, deploy_error::DeployError,
  deployed_resizer::DeployedResizer, deployed_router::DeployedRouter, deployment_section::DeploymentSection,
  group_kind::GroupKind, number_of_instances::NumberOfInstances, resizer_section::ResizerSection,
  router_selection::RouterSelection, setting_tree::SettingTree, Deploy,
};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::error::{ConfigurationError, InvalidActorNameError};
use crate::kernel::actor::setup::Setup;
use crate::kernel::collections::wildcard_index::WildcardIndex;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::DefaultOptimalSizeExploringResizer;

use alloc::format;

#[cfg(test)]
#[path = "deployer_test.rs"]
mod tests;

/// The deployer: the deployments of a system, read from typed
/// sections.
///
/// Mirrors `org.apache.pekko.actor.Deployer`, narrowed to building
/// from typed sections, registering a [`Deploy`], and looking one up.
/// The original holds the index in an `AtomicReference` and swaps it
/// with a compare-and-set; the port holds the immutable index as a
/// value and replaces it through `&mut self`, which the cases (a
/// single-threaded lookup) cannot tell apart.
///
/// Handed to an actor system through
/// [`ActorSystemSetup`](crate::kernel::actor::setup::ActorSystemSetup), the
/// deployer is consulted when an actor that is not a router is created:
/// the dispatcher and mailbox of the deployment found for the actor's
/// path override the ones in its `Props`.
#[derive(Clone, Debug, Default)]
pub struct Deployer {
  index: WildcardIndex<Deploy>,
}

impl Deployer {
  /// Builds a deployer from the key and section of each deployment.
  ///
  /// Mirrors the original's constructor, which parses each section of
  /// `pekko.actor.deployment` and deploys the result. The key
  /// `"default"` is skipped, as the original's constructor branches on
  /// it; a user-supplied default section is not layered over the
  /// others. When the same
  /// key appears twice, the later section replaces the earlier one
  /// whole, which no HOCON input can produce.
  ///
  /// Note (the split trap): keys are split by the rule of
  /// `split_deployment_path`, so a key without a leading `/` such
  /// as `"a/b"` shrinks to `/b`, and a one-element key such as `"svc"`
  /// splits to nothing and is silently not registered. That is the
  /// original's behaviour, not an error.
  ///
  /// # Errors
  ///
  /// Returns the [`DeployError`] of the first section that fails to
  /// interpret or to register, in the order given. A section with a value that
  /// waits for a substitution, `"default"` too, is
  /// [`DeployError::NotResolved`], unless a field that was set later replaces it.
  pub fn from_sections(sections: impl IntoIterator<Item = (String, DeploymentSection)>) -> Result<Self, DeployError> {
    Self::from_sections_with_routers(sections, &CustomRouterRegistry::new())
  }

  /// Builds a deployer as [`from_sections`](Self::from_sections) does,
  /// creating the router of a section whose `router` names one of the
  /// user's routers through `routers`.
  ///
  /// Mirrors the original's constructor reading a section whose
  /// `router` is a class name: the class is instantiated by reflection
  /// with the section's `Config`. The port calls the function `routers`
  /// holds under the name, with the section.
  ///
  /// # Errors
  ///
  /// As [`from_sections`](Self::from_sections); a name that is neither
  /// built in nor registered in `routers` is
  /// [`DeployError::UnsupportedRouter`], the original's "Cannot
  /// instantiate router".
  pub fn from_sections_with_routers(
    sections: impl IntoIterator<Item = (String, DeploymentSection)>,
    routers: &CustomRouterRegistry,
  ) -> Result<Self, DeployError> {
    let mut deployer = Self { index: WildcardIndex::new() };
    for (key, section) in sections {
      if let Some(deploy) = Self::parse_section(key, section, routers)? {
        deployer.deploy(deploy)?;
      }
    }
    Ok(deployer)
  }

  /// Interprets one section, or returns `None` for the key `"default"`, which names no deployment.
  ///
  /// Mirrors `Deployer.parseConfig` (`Deployer.scala:269-286`), which another deployer extends by what it reads
  /// in addition, such as `RemoteDeployer`. It then registers the result by [`deploy`](Self::deploy).
  ///
  /// # Errors
  ///
  /// As [`from_sections_with_routers`](Self::from_sections_with_routers), for the values of the section.
  pub fn parse_section(
    key: String,
    section: DeploymentSection,
    routers: &CustomRouterRegistry,
  ) -> Result<Option<Deploy>, DeployError> {
    let section = section.without_replaced_substitutions();
    if let Some(path) = section.unresolved_path() {
      return Err(DeployError::NotResolved { path: String::from(path), key });
    }
    if key == "default" {
      return Ok(None);
    }
    // `parseConfig` keeps the configuration with the reference.conf defaults
    // filled in (`Deployer.scala:271, 275`), and `createRouterConfig` builds
    // the router from it with `resizer.enabled = on` layered over it when the
    // section as written holds any of `resizer` (`Deployer.scala:288-292`).
    let resizer_written = section.read_resizer().is_some();
    let section = section.with_fallback(DeploymentSection::default());
    let construction = if resizer_written { resizer_enabled().with_fallback(section.clone()) } else { section.clone() };
    let router = interpret(&construction, &key, routers)?;
    Ok(Some(Deploy {
      path: key,
      dispatcher: section.dispatcher.clone().name(),
      mailbox: section.mailbox.clone().name(),
      section,
      router,
      scope: DeploySetting::NotGiven,
      ..Deploy::default()
    }))
  }

  /// Registers an already interpreted deployment.
  ///
  /// Mirrors `Deployer.deploy`: every element of the path is
  /// validated first, and only then is the deployment inserted into
  /// the index. An empty element fails with the deployment-specific
  /// message of the original, and an element the index refuses (a
  /// double wildcard used as a suffix) fails after validation.
  ///
  /// # Errors
  ///
  /// Returns [`DeployError::InvalidName`] for an empty or invalid
  /// element and [`DeployError::Index`] for a pattern the index
  /// refuses.
  pub fn deploy(&mut self, deploy: Deploy) -> Result<(), DeployError> {
    let elements = split_deployment_path(&deploy.path);
    for element in &elements {
      if element.is_empty() {
        return Err(DeployError::InvalidName(InvalidActorNameError::invalid_name(format!(
          "Actor name in deployment [{}] must not be empty",
          deploy.path
        ))));
      }
      ActorPath::validate_path_element_in_path(element, &deploy.path)
        .map_err(|message| DeployError::InvalidName(InvalidActorNameError::invalid_name(message)))?;
    }
    let refs: Vec<&str> = elements.iter().map(String::as_str).collect();
    self.index.insert_mut(&refs, deploy).map_err(DeployError::Index)
  }

  /// Looks up the deployment for a sequence of path elements.
  ///
  /// Mirrors `Deployer.lookup(path: Iterable[String])`.
  #[must_use]
  pub fn lookup(&self, elements: &[&str]) -> Option<&Deploy> {
    self.index.find(elements)
  }

  /// Looks up the deployment for a path string.
  ///
  /// The path is split by `split_deployment_path`, the same rule
  /// the original's tests apply with `service.split("/").drop(1)`.
  #[must_use]
  pub fn lookup_path(&self, path: &str) -> Option<&Deploy> {
    let elements = split_deployment_path(path);
    let refs: Vec<&str> = elements.iter().map(String::as_str).collect();
    self.lookup(&refs)
  }

  /// Returns whether `dispatcher_id` names a deployment `pool-dispatcher`
  /// (`pekko.actor.deployment.<path>.pool-dispatcher`) whose section sets
  /// `pool_dispatcher_given` or `pool_dispatcher` (#1754, #88).
  ///
  /// Mirrors `Dispatchers.hasDispatcher` finding a `pool-dispatcher` section
  /// under `pekko.actor.deployment` in the configuration tree.
  pub(crate) fn has_pool_dispatcher(&self, dispatcher_id: &str) -> bool {
    self.pool_dispatcher_deploy(dispatcher_id).is_some_and(|deploy| deploy.section.has_pool_dispatcher())
  }

  /// Returns the [`ExecutorSettings`] configured on the deployment
  /// `pool-dispatcher` section for `dispatcher_id`, when present (#88).
  pub(crate) fn pool_dispatcher_settings(&self, dispatcher_id: &str) -> Option<ExecutorSettings> {
    self.pool_dispatcher_deploy(dispatcher_id).and_then(|deploy| deploy.section.read_pool_dispatcher())
  }

  /// Returns the `mailbox` that the deployment `pool-dispatcher` section for
  /// `dispatcher_id` names, when present.
  pub(crate) fn pool_dispatcher_mailbox(&self, dispatcher_id: &str) -> Result<Option<String>, ConfigurationError> {
    self.pool_dispatcher_deploy(dispatcher_id).map_or(Ok(None), |deploy| deploy.section.read_pool_dispatcher_mailbox())
  }

  /// Returns the deployment at the exact path named by `dispatcher_id`
  /// (`pekko.actor.deployment.<path>.pool-dispatcher`), without wildcard
  /// matching.
  ///
  /// Mirrors Pekko's `Dispatchers.hasDispatcher` / `Dispatchers.config`
  /// (`Dispatchers.scala:157, 218-220`) and `BalancingPool.newRoutee`
  /// (`Balancing.scala:129-136`), which check `settings.config.hasPath(id)`
  /// against the exact HOCON path rather than `Deployer`'s wildcard index.
  /// The id is read as a path there: quotes around a key change nothing, and
  /// a name with a dot is one key only in quotes. A router that makes the id
  /// from its own path writes none, so it finds no section for such a name.
  fn pool_dispatcher_deploy(&self, dispatcher_id: &str) -> Option<&Deploy> {
    let keys = SettingTree::parts(dispatcher_id)?;
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let ["pekko", "actor", "deployment", path, "pool-dispatcher"] = keys[..] else {
      return None;
    };
    if !path.starts_with('/') || path.len() <= 1 {
      return None;
    }
    self.lookup_path(path).filter(|deploy| deploy.path == path)
  }

  /// Returns a copy of the deployment found for `path`, looked up with
  /// `lookup(path.elements.drop(1))` as `LocalActorRefProvider.actorOf` does.
  /// [`Deploy::applied_props`] then overrides the creation's `Props`: in the
  /// non-router branch the deployment's dispatcher and mailbox, in the
  /// router branch only the deployment's router, by `withFallback` over the
  /// router of the `Props`.
  pub(crate) fn deployment_for(&self, path: &ActorPath) -> Option<Deploy> {
    if self.index.is_empty() {
      return None;
    }
    self.lookup(path.names_from_root().get(1..)?).cloned()
  }
}

impl Setup for Deployer {}

/// Splits a deployment path the way Java's `path.split("/").drop(1)`
/// does: trailing empty strings are dropped, and then the first
/// element is dropped.
///
/// This is a JVM-specific behaviour of the original, kept as one
/// function so `deploy` and `lookup_path` split alike (design of
/// #195, section 2.3).
fn split_deployment_path(path: &str) -> Vec<String> {
  if path.is_empty() {
    // Java: "".split("/") is [""], and drop(1) leaves nothing.
    return Vec::new();
  }
  let mut parts: Vec<&str> = path.split('/').collect();
  while parts.len() > 1 && parts.last() == Some(&"") {
    parts.pop();
  }
  parts.into_iter().skip(1).map(String::from).collect()
}

/// Reads the count of a section, for the kinds that read it.
///
/// # Errors
///
/// Returns [`DeployError::WrongType`] for a value that is not a
/// 32-bit integer, as the original's `getInt` does.
fn read_count(section: &DeploymentSection) -> Result<i32, DeployError> {
  match section.read_nr_of_instances() {
    | NumberOfInstances::Value(value) => Ok(*value),
    | NumberOfInstances::NotANumber(value) => {
      Err(DeployError::WrongType { key: "nr-of-instances", value: value.clone() })
    },
  }
}

/// Builds the resizer of a section, for the kinds that read it.
///
/// Mirrors `Resizer.fromConfig` (`Resizer.scala:80-90`) over the section the
/// router is built from: each resizer is enabled when its `enabled` reads on,
/// and both are refused.
///
/// # Errors
///
/// Returns [`DeployError::InvalidResizer`] when the values fail the
/// constructor's validation and [`DeployError::ResizerInitialization`] when
/// both resizers are enabled.
fn read_resizer(section: &DeploymentSection) -> Result<Option<DeployedResizer>, DeployError> {
  let default = section.read_resizer().filter(|resizer| resizer.read_enabled());
  let optimal = section.read_optimal_size_exploring_resizer().filter(|optimal| optimal.read_enabled());
  match (default, optimal) {
    | (Some(_), Some(_)) => Err(DeployError::ResizerInitialization {
      reason: String::from("cannot enable both resizer and optimal-size-exploring-resizer"),
    }),
    | (None, None) => Ok(None),
    | (None, Some(optimal)) => DefaultOptimalSizeExploringResizer::from_section(optimal)
      .map(|resizer| Some(DeployedResizer::OptimalSizeExploring(resizer))),
    | (Some(resizer), None) => DefaultResizer::new(
      resizer.read_lower_bound(),
      resizer.read_upper_bound(),
      resizer.read_pressure_threshold(),
      resizer.read_rampup_rate(),
      resizer.read_backoff_threshold(),
      resizer.read_backoff_rate(),
      resizer.read_messages_per_resize(),
    )
    .map(|resizer| Some(DeployedResizer::Default(resizer))),
  }
}

/// Reads a duration of a section the way the original's `Config`
/// constructors do: as whole milliseconds, dropping any part below
/// one millisecond (`getMillisDuration`). This applies only while a
/// section is interpreted; a router value built from code keeps the
/// duration it was given.
fn whole_millis(duration: Duration) -> Duration {
  Duration::from_millis(duration.as_secs().saturating_mul(1_000).saturating_add(u64::from(duration.subsec_millis())))
}

/// Interprets a section into the router of its deployment.
///
/// Mirrors `Deployer.createRouterConfig` with the `Config`
/// constructors of each router kind: each kind reads only the fields
/// its constructor reads. Pools read the count; the resizer is read
/// by every pool except balancing; groups read only their paths and
/// their own values; `from-code` reads nothing; a user's router is
/// created from the whole section by the function registered under its
/// name.
fn interpret(
  section: &DeploymentSection,
  key: &str,
  routers: &CustomRouterRegistry,
) -> Result<DeployedRouter, DeployError> {
  let pool = |kind: PoolKind, resizer: Option<DeployedResizer>, use_pool_dispatcher: bool| {
    Ok(DeployedRouter::Pool {
      kind,
      nr_of_instances: read_count(section)?,
      resizer,
      use_pool_dispatcher,
      routee_placement: None,
    })
  };
  match section.read_router() {
    | RouterSelection::FromCode => Ok(DeployedRouter::NoRouter),
    | RouterSelection::RoundRobinPool => {
      pool(PoolKind::RoundRobin, read_resizer(section)?, section.has_pool_dispatcher())
    },
    | RouterSelection::RandomPool => pool(PoolKind::Random, read_resizer(section)?, section.has_pool_dispatcher()),
    | RouterSelection::BalancingPool => pool(PoolKind::Balancing, None, false),
    | RouterSelection::SmallestMailboxPool => {
      pool(PoolKind::SmallestMailbox, read_resizer(section)?, section.has_pool_dispatcher())
    },
    | RouterSelection::BroadcastPool => {
      pool(PoolKind::Broadcast, read_resizer(section)?, section.has_pool_dispatcher())
    },
    | RouterSelection::ScatterGatherPool => pool(
      PoolKind::ScatterGatherFirstCompleted { within: whole_millis(section.read_within()) },
      read_resizer(section)?,
      section.has_pool_dispatcher(),
    ),
    | RouterSelection::TailChoppingPool => pool(
      PoolKind::TailChopping {
        within: whole_millis(section.read_within()),
        interval: whole_millis(section.read_tail_chopping_interval()),
      },
      read_resizer(section)?,
      section.has_pool_dispatcher(),
    ),
    | RouterSelection::ConsistentHashingPool => pool(
      PoolKind::ConsistentHashing { virtual_nodes_factor: 0 },
      read_resizer(section)?,
      section.has_pool_dispatcher(),
    ),
    | RouterSelection::RoundRobinGroup => Ok(group(GroupKind::RoundRobin, section)),
    | RouterSelection::RandomGroup => Ok(group(GroupKind::Random, section)),
    | RouterSelection::BroadcastGroup => Ok(group(GroupKind::Broadcast, section)),
    | RouterSelection::ScatterGatherGroup => {
      Ok(group(GroupKind::ScatterGatherFirstCompleted { within: whole_millis(section.read_within()) }, section))
    },
    | RouterSelection::TailChoppingGroup => Ok(group(
      GroupKind::TailChopping {
        within: whole_millis(section.read_within()),
        interval: whole_millis(section.read_tail_chopping_interval()),
      },
      section,
    )),
    | RouterSelection::ConsistentHashingGroup => {
      Ok(group(GroupKind::ConsistentHashing { virtual_nodes_factor: 0 }, section))
    },
    | RouterSelection::Custom(name) => match routers.create(name, section) {
      | Some(Ok(router)) => Ok(DeployedRouter::Custom(router)),
      | Some(Err(cause)) => {
        Err(DeployError::RouterInstantiation { selection: name.clone(), key: String::from(key), cause })
      },
      | None => Err(DeployError::UnsupportedRouter { selection: name.clone(), key: String::from(key) }),
    },
  }
}

/// The configuration `resizer.enabled = on`, which `createRouterConfig`
/// layers over a section that holds any of `resizer` (`resizerEnabled`,
/// `Deployer.scala:288-291`).
fn resizer_enabled() -> DeploymentSection {
  DeploymentSection {
    resizer: DeploySetting::Given(ResizerSection { enabled: DeploySetting::Given(true), ..ResizerSection::empty() }),
    ..DeploymentSection::empty()
  }
}

fn group(kind: GroupKind, section: &DeploymentSection) -> DeployedRouter {
  DeployedRouter::Group { kind, paths: section.read_routees_paths().to_vec() }
}

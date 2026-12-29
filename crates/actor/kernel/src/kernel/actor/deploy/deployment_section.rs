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

use alloc::{collections::BTreeMap, format, string::String, vec::Vec};
use core::{mem, time::Duration};

use fraktor_actor_domain::actor::{DeploySetting, PoolMailboxDecision, PoolMailboxSetting};
use fraktor_actor_port::executor::ExecutorSettings;

use super::{
  deployment_value::DeploymentValue, deployment_value_error::DeploymentValueError,
  number_of_instances::NumberOfInstances, optimal_size_exploring_resizer_section::OptimalSizeExploringResizerSection,
  resizer_section::ResizerSection, router_selection::RouterSelection, setting_tree::SettingTree,
  typed_setting::TypedSetting,
};
use crate::kernel::actor::error::ConfigurationError;

#[cfg(test)]
#[path = "deployment_section_test.rs"]
mod tests;

const ROUTER: RouterSelection = RouterSelection::FromCode;
const NR_OF_INSTANCES: NumberOfInstances = NumberOfInstances::Value(1);
const WITHIN: Duration = Duration::from_secs(5);
const VIRTUAL_NODES_FACTOR: u32 = 10;
const TAIL_CHOPPING_INTERVAL: Duration = Duration::from_millis(10);

/// Whether the field at a path, with its value and whether that is an object, stays.
type Keep<'a> = dyn FnMut(&[&str], &dyn TypedSetting, bool) -> bool + 'a;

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
///
/// Two sections are equal when the configurations that they stand for are, as `Deploy.equals` compares them
/// (`Deployer.scala:146-156`). A field and the value in [`settings`](Self::settings) that it was read from are one
/// key, and numbers count by their value: `nr-of-instances = 2.0` equals `nr-of-instances = 2`.
#[derive(Clone, Debug)]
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
  /// their values and types as written; empty by default. A known key is here
  /// too when a peer sent a value that its field does not write back as it
  /// came: the field is unset for `null` or a value that it cannot hold, and
  /// holds what the key reads as otherwise, such as `1` for `1.5`. The field
  /// counts when it is set to something else afterwards. A value that waits for a substitution leaves its field
  /// unset and is here as [`DeploymentValue::Substitution`] or [`DeploymentValue::DelayedMerge`]; the
  /// [`Deployer`](super::Deployer) refuses a section that holds one, unless its
  /// field was set afterwards. For `pool-dispatcher` that field is
  /// [`pool_dispatcher_given`](Self::pool_dispatcher_given). A router named by
  /// [`CustomRouterRegistry`](super::CustomRouterRegistry) reads them,
  /// as the original's router reads the section's `Config` (`foo = bar`).
  ///
  /// The routees of a balancing pool share one queue of the mailbox that `pool-dispatcher.mailbox` names
  /// (`Dispatchers.scala:342-347`).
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

impl PartialEq for DeploymentSection {
  fn eq(&self, other: &Self) -> bool {
    self.pool_dispatcher == other.pool_dispatcher
      && self.has_pool_dispatcher() == other.has_pool_dispatcher()
      && self.configuration() == other.configuration()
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
  /// ([`DeploySetting::with_fallback_nested`]), and `pool-dispatcher` when
  /// either section has it. `routees.paths` is one list, taken whole, and
  /// `tail-chopping-router.interval` one leaf.
  ///
  /// The paths of [`settings`](Self::settings) name keys of the same
  /// configuration: a value here that is no object, `null` too, hides what
  /// `other` has at its path and beneath it, in a field or in `settings`. Two values of which one waits for a
  /// substitution are both kept in `settings`, as [`DeploymentValue::DelayedMerge`], and the field is unset.
  /// The keys of [`pool_dispatcher`](Self::pool_dispatcher) have no form as a setting, so that field stays given.
  #[must_use]
  pub fn with_fallback(mut self, mut other: DeploymentSection) -> Self {
    self = self.without_replaced_substitutions();
    other = other.without_replaced_substitutions();
    let mut settings = SettingTree::from_settings(mem::take(&mut self.settings));
    let mut other_settings = SettingTree::from_settings(mem::take(&mut other.settings));
    let pool_dispatcher =
      self.pool_dispatcher.clone().with_fallback_nested(other.pool_dispatcher.clone(), ExecutorSettings::with_fallback);
    let executor_waits = [&settings, &other_settings].iter().any(|tree| tree.waits(&["pool-dispatcher"], true));
    self.retain_fields(&mut |path, value, is_object| {
      if other_settings.waits(path, is_object) {
        settings.adopt(path, value);
        return false;
      }
      other_settings.yield_to(path, is_object);
      true
    });
    other.retain_fields(&mut |path, value, is_object| {
      if settings.waits(path, true) {
        other_settings.adopt(path, value);
        return false;
      }
      !settings.hides(path, is_object)
    });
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
      pool_dispatcher: if executor_waits {
        pool_dispatcher
      } else {
        self.pool_dispatcher.with_fallback_nested(other.pool_dispatcher, ExecutorSettings::with_fallback)
      },
      routees_paths: self.routees_paths.with_fallback(other.routees_paths),
      tail_chopping_interval: self.tail_chopping_interval.with_fallback(other.tail_chopping_interval),
      settings: settings.with_fallback(other_settings).into_settings(),
    }
  }

  /// This section without the settings that wait for a substitution and that a field replaces. Reading a section
  /// leaves such a field unset, so a given one was set later and counts. The settings of an executor alone do not:
  /// [`with_fallback`](Self::with_fallback) keeps them beside a substitution.
  pub(super) fn without_replaced_substitutions(mut self) -> Self {
    if self.unresolved_path().is_none() {
      return self;
    }
    let mut settings = SettingTree::from_settings(mem::take(&mut self.settings));
    let pool_dispatcher_given = self.pool_dispatcher_given;
    self.retain_fields(&mut |path, _, is_object| {
      if pool_dispatcher_given || path != ["pool-dispatcher"] {
        settings.yield_unresolved_to(path, is_object);
      }
      true
    });
    self.settings = settings.into_settings();
    self
  }

  /// The configuration of this section: its settings, and each field that they do not hold as it was written. Only
  /// the settings of [`pool_dispatcher`](Self::pool_dispatcher) are missing, which have no form as a setting.
  fn configuration(&self) -> SettingTree {
    let mut section = self.clone().without_replaced_substitutions();
    let mut configuration = SettingTree::from_settings(mem::take(&mut section.settings));
    section.retain_fields(&mut |path, value, _| {
      configuration.adopt(path, value);
      true
    });
    configuration
  }

  /// Unsets each field that is given and that `keep` refuses. `keep` takes the path of the field, its value, and
  /// whether the field holds an object. The keys of an object come before it.
  fn retain_fields(&mut self, keep: &mut Keep<'_>) {
    retain(&mut self.router, &["router"], keep);
    retain(&mut self.nr_of_instances, &["nr-of-instances"], keep);
    retain(&mut self.within, &["within"], keep);
    retain(&mut self.virtual_nodes_factor, &["virtual-nodes-factor"], keep);
    retain(&mut self.dispatcher, &["dispatcher"], keep);
    retain(&mut self.mailbox, &["mailbox"], keep);
    retain(&mut self.routees_paths, &["routees", "paths"], keep);
    retain(&mut self.tail_chopping_interval, &["tail-chopping-router", "interval"], keep);
    if self.has_pool_dispatcher() && !keep(&["pool-dispatcher"], &(), true) {
      self.pool_dispatcher_given = false;
      self.pool_dispatcher = DeploySetting::NotGiven;
    }
    if let DeploySetting::Given(resizer) = &mut self.resizer {
      resizer.retain_fields(&mut |key, value| keep(&["resizer", key], value, false));
      if !keep(&["resizer"], &(), true) {
        self.resizer = DeploySetting::NotGiven;
      }
    }
    let exploring = "optimal-size-exploring-resizer";
    if let DeploySetting::Given(resizer) = &mut self.optimal_size_exploring_resizer {
      resizer.retain_fields(&mut |key, value| keep(&[exploring, key], value, false));
      if !keep(&[exploring], &(), true) {
        self.optimal_size_exploring_resizer = DeploySetting::NotGiven;
      }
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

  /// The path of the first setting that waits for a substitution, itself or inside a list or an object.
  pub(crate) fn unresolved_path(&self) -> Option<&str> {
    self.settings.iter().find(|(_, value)| value.holds_unresolved()).map(|(path, _)| path.as_str())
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

  /// The value that [`settings`](Self::settings) hold at the keys of `path`, whichever spelling they were written
  /// under. An object comes with all its keys, although each of them has a path of its own there. `None` is a key
  /// that is not written.
  ///
  /// The keys that the other fields hold are not looked at.
  ///
  /// # Errors
  ///
  /// Returns [`DeploymentValueError::NotAnObject`] when a key above holds a value that is no object, and
  /// [`DeploymentValueError::NotResolved`] when that value waits for a substitution.
  pub fn setting(&self, path: &[&str]) -> Result<Option<DeploymentValue>, DeploymentValueError> {
    SettingTree::from_settings(self.settings.clone()).take(path)
  }

  /// The `mailbox` of the section's `pool-dispatcher`, which stands in [`settings`](Self::settings).
  ///
  /// `hasPath` skips absent and null values, and a path below a value that is no object. `getString` rejects lists and objects (`Dispatchers.scala:342-343`).
  /// Both read the keys of the path, so `"pool-dispatcher".mailbox` names the same setting.
  pub(crate) fn read_pool_dispatcher_mailbox(&self) -> Result<Option<String>, ConfigurationError> {
    let value = self.setting(&["pool-dispatcher", "mailbox"]).unwrap_or(None);
    let setting = match &value {
      | None => PoolMailboxSetting::Missing { has_children: false },
      | Some(DeploymentValue::Object(fields)) if !fields.is_empty() => {
        PoolMailboxSetting::Missing { has_children: true }
      },
      | Some(DeploymentValue::Null) => PoolMailboxSetting::Null,
      | Some(DeploymentValue::Boolean(value)) => PoolMailboxSetting::Boolean(*value),
      | Some(DeploymentValue::Number(text)) => PoolMailboxSetting::Number(text),
      | Some(DeploymentValue::Text(text)) => PoolMailboxSetting::Text(text),
      | Some(DeploymentValue::List(_)) => PoolMailboxSetting::List,
      | Some(DeploymentValue::Object(_)) => PoolMailboxSetting::Object,
      | Some(DeploymentValue::Substitution(_)) => PoolMailboxSetting::Substitution,
      | Some(DeploymentValue::DelayedMerge(_)) => PoolMailboxSetting::DelayedMerge,
    };
    match setting.classify() {
      | PoolMailboxDecision::DefaultQueue => Ok(None),
      | PoolMailboxDecision::Named(name) => Ok(Some(String::from(name))),
      | PoolMailboxDecision::WrongType => {
        Err(ConfigurationError::new(String::from("wrong type for pool-dispatcher.mailbox: expected a string")))
      },
      | PoolMailboxDecision::NotResolved => {
        Err(ConfigurationError::new(format!("pool-dispatcher.mailbox: {}", DeploymentValueError::NotResolved)))
      },
    }
  }
}

fn retain<T: TypedSetting>(field: &mut DeploySetting<T>, path: &[&str], keep: &mut Keep<'_>) {
  if field.given().is_some_and(|value| !keep(path, value, false)) {
    *field = DeploySetting::NotGiven;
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

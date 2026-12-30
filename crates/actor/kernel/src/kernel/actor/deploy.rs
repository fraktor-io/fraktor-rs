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

//! Deployment: the typed reading of `pekko.actor.deployment` sections
//! and the lookup of the resulting [`Deploy`] values by actor path.
//!
//! Mirrors `org.apache.pekko.actor.Deployer` and the values it produces
//! (`Deploy`, `Scope`, `LocalScope`). The original reads HOCON; the port takes typed
//! [`DeploymentSection`] values instead.

mod custom_router_registry;
mod default_resizer;
mod deploy_error;
mod deployed_resizer;
mod deployed_router;
mod deployer;
mod deployment_section;
mod deployment_value;
mod deployment_value_error;
mod group_kind;
mod local_scope;
mod number_of_instances;
mod optimal_size_exploring_resizer_section;
mod resizer_section;
mod router_selection;
mod scope;
mod setting_tree;
mod typed_setting;

pub use custom_router_registry::CustomRouterRegistry;
pub use default_resizer::DefaultResizer;
pub use deploy_error::DeployError;
pub use deployed_resizer::DeployedResizer;
pub use deployed_router::DeployedRouter;
pub use deployer::Deployer;
pub use deployment_section::DeploymentSection;
pub use deployment_value::DeploymentValue;
pub use deployment_value_error::DeploymentValueError;
pub use group_kind::GroupKind;
pub use local_scope::LocalScope;
pub use number_of_instances::NumberOfInstances;
pub use optimal_size_exploring_resizer_section::OptimalSizeExploringResizerSection;
pub use resizer_section::ResizerSection;
pub use router_selection::{
  RouterSelection, BALANCING_POOL_FQCN, BROADCAST_GROUP_FQCN, BROADCAST_POOL_FQCN, CONSISTENT_HASHING_GROUP_FQCN,
  CONSISTENT_HASHING_POOL_FQCN, NO_ROUTER_FQCN, RANDOM_GROUP_FQCN, RANDOM_POOL_FQCN, ROUND_ROBIN_GROUP_FQCN,
  ROUND_ROBIN_POOL_FQCN, SCATTER_GATHER_GROUP_FQCN, SCATTER_GATHER_POOL_FQCN, SMALLEST_MAILBOX_POOL_FQCN,
  TAIL_CHOPPING_GROUP_FQCN, TAIL_CHOPPING_POOL_FQCN,
};
pub use scope::Scope;

use alloc::{collections::BTreeSet, string::String};

use fraktor_actor_domain::{
  actor::DeploySetting,
  dispatch::{DispatcherRef, DispatcherSelection},
};

use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::Props;
use crate::kernel::dispatch::{DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use crate::kernel::sync::Arc;

/// Sentinel dispatcher id that instructs an actor to inherit its parent's
/// dispatcher, mirroring `Deploy.DispatcherSameAsParent` (`Deployer.scala:36`).
pub const DISPATCHER_SAME_AS_PARENT: &str = "..";

/// Classifies a dispatcher id string into the domain [`DispatcherRef`].
pub(crate) fn classify_dispatcher_ref(id: Option<&str>) -> DispatcherRef {
  match id {
    | None | Some("") => DispatcherRef::NotGiven,
    | Some(DISPATCHER_SAME_AS_PARENT) => DispatcherRef::SameAsParent,
    | Some(DEFAULT_DISPATCHER_ID) => DispatcherRef::Default,
    | Some(INTERNAL_DISPATCHER_ID) => DispatcherRef::Internal,
    | Some(DEFAULT_BLOCKING_IO_DISPATCHER_ID) => DispatcherRef::BlockingIo,
    | Some(_) => DispatcherRef::Custom,
  }
}

/// A deployment: the section that was read for a path, the router it
/// was interpreted into, and the scope, dispatcher, mailbox and tags it
/// assigns.
///
/// Mirrors `org.apache.pekko.actor.Deploy` (`Deployer.scala:62-119`).
#[derive(Clone, Debug)]
pub struct Deploy {
  /// The key of the section, wildcards included, as written.
  pub path: String,
  /// The section the deployment was read from, defaults applied.
  pub section: DeploymentSection,
  /// The router the section was interpreted into.
  pub router: DeployedRouter,
  /// The scope of the deployment; unset is `NoScopeGiven`.
  pub scope: DeploySetting<Arc<dyn Scope>>,
  /// The dispatcher name; unset is `NoDispatcherGiven`, and so is a given
  /// empty name.
  pub dispatcher: DeploySetting<String>,
  /// The mailbox name; unset is `NoMailboxGiven`, and so is a given empty
  /// name.
  pub mailbox: DeploySetting<String>,
  /// Actor tags attached to this deployment.
  pub tags: BTreeSet<String>,
}

impl PartialEq for Deploy {
  /// Compares as the original's `Deploy` does. A dispatcher or mailbox given
  /// as the empty name is unset, the original's `NoDispatcherGiven` and
  /// `NoMailboxGiven` (`Deployer.scala:29-30`), so it equals an unset one.
  fn eq(&self, other: &Self) -> bool {
    self.path == other.path
      && self.section == other.section
      && self.router == other.router
      && self.scope == other.scope
      && self.dispatcher.clone().name() == other.dispatcher.clone().name()
      && self.mailbox.clone().name() == other.mailbox.clone().name()
      && self.tags == other.tags
  }
}

impl Default for Deploy {
  /// The deployment `Deploy()` builds (`Deployer.scala:38-45`): no path, an
  /// empty configuration, no router, no scope, no dispatcher, no mailbox and
  /// no tags.
  fn default() -> Self {
    Self {
      path: String::new(),
      section: DeploymentSection::empty(),
      router: DeployedRouter::NoRouter,
      scope: DeploySetting::NotGiven,
      dispatcher: DeploySetting::NotGiven,
      mailbox: DeploySetting::NotGiven,
      tags: BTreeSet::new(),
    }
  }
}

impl Deploy {
  /// Returns a copy of this deployment with `tags` replacing its tags.
  ///
  /// Mirrors `Deploy.withTags` (`Deployer.scala:116-117`).
  #[must_use]
  pub fn with_tags(mut self, tags: BTreeSet<String>) -> Self {
    self.tags = tags;
    self
  }
  /// Returns `props` with this deployment layered over their deployment, as
  /// `Props.withDeploy` does with `d.withFallback(props.deploy)`
  /// (`Props.scala:203`, `Deployer.scala:109-117`). A `..` dispatcher is kept
  /// as written and resolved at the spawn.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the routers do not layer
  /// ([`DeployedRouter::layered_over`]).
  pub(crate) fn layered_over(&self, props: Props) -> Result<Props, ConfigurationError> {
    let props = self.router.layered_over(props)?;
    let section = self.section.clone().with_fallback(props.deploy_section());
    let scope = match self.scope.given() {
      | Some(scope) => scope.with_fallback(props.scope().given()).map_or(DeploySetting::NotGiven, DeploySetting::Given),
      | None => props.scope().clone(),
    };
    let dispatcher = self.dispatcher.clone().name().with_fallback(props.dispatcher_setting());
    let mailbox = self.mailbox.clone().name().with_fallback(props.mailbox_setting());
    let props = props.with_placement(&self.path, scope, section);
    let props = match dispatcher.given() {
      | Some(name) => props.with_dispatcher(name),
      | None => props,
    };
    let props = match mailbox.given() {
      | Some(name) => props.with_mailbox(name),
      | None => props,
    };
    // Deploy.withFallback builds a six-argument Deploy with empty tags.
    Ok(props.with_tags(BTreeSet::new()))
  }

  /// Returns `props` with the dispatcher and mailbox this deployment
  /// names, resolving `..` (`DispatcherSameAsParent`) against
  /// `parent_dispatcher` as `LocalActorRefProvider.actorOf` does
  /// (`ActorRefProvider.scala:686-709`).
  pub(crate) fn override_props_with_parent(&self, props: Props, parent_dispatcher: Option<&str>) -> Props {
    let dispatcher = self.dispatcher.clone().name();
    let mailbox = self.mailbox.clone().name();
    let deployed = dispatcher.given().map_or("", String::as_str);
    let selection = DispatcherSelection::resolve_for_actor(
      true,
      classify_dispatcher_ref(Some(deployed)),
      classify_dispatcher_ref(props.dispatcher()),
    );
    let props = match selection {
      | DispatcherSelection::FromDeploy => props.with_dispatcher(deployed),
      | DispatcherSelection::FromParent => props.with_dispatcher(parent_dispatcher.unwrap_or(DEFAULT_DISPATCHER_ID)),
      | DispatcherSelection::FromProps => props,
      | DispatcherSelection::UseDefault => props.with_dispatcher(DEFAULT_DISPATCHER_ID),
    };
    match mailbox.given() {
      | Some(name) => props.with_mailbox(name),
      | None => props,
    }
  }

  /// Returns whether this deployment names a router (`routerConfig != NoRouter`).
  pub(crate) fn has_router(&self) -> bool {
    !matches!(self.router, DeployedRouter::NoRouter)
  }

  /// Returns `props` as this deployment overrides them, resolving `..` against
  /// `parent_dispatcher` when `props` has no router.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when `props` has a router that this
  /// deployment's does not layer over ([`routed_props`](Self::routed_props)).
  pub(crate) fn applied_props_with_parent(
    &self,
    props: Props,
    parent_dispatcher: Option<&str>,
  ) -> Result<Props, ConfigurationError> {
    if props.has_router() {
      self.routed_props(props)
    } else {
      Ok(self.override_props_with_parent(props, parent_dispatcher))
    }
  }

  /// Returns router `props` with the router this deployment names layered
  /// over theirs, as `deployment.routerConfig.withFallback(props.routerConfig)`
  /// in the router branch of `LocalActorRefProvider.actorOf`
  /// (`ActorRefProvider.scala:729-731`), by the rule
  /// [`DeployedRouter::layered_over`] shares with `Props.withDeploy`. A
  /// section pool's head takes the default dispatcher, since the original's
  /// section-built routers read none. A pool size below zero creates no
  /// routees, as `RoutedActorCell.start` does.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the section's router is a consistent-hashing one and the
  /// router of `props` is neither `NoRouter`, `FromConfig` nor the same
  /// consistent-hashing kind, as `ConsistentHashingPool.withFallback` and
  /// `ConsistentHashingGroup.withFallback` throw `IllegalArgumentException`
  /// (`ConsistentHashing.scala:357-361, 427-431`) out of `actorOf`
  /// (`ActorRefProvider.scala:728-731`).
  pub(crate) fn routed_props(&self, props: Props) -> Result<Props, ConfigurationError> {
    self.router.layered_over(props)
  }
}

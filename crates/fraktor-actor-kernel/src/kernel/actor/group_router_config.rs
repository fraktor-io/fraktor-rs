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

//! Group router configuration carried by a [`Props`](crate::kernel::actor::Props).

use alloc::string::String;
use alloc::vec::Vec;

use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use crate::kernel::routing::consistent_hashing::ConsistentHashMapping;

/// Configuration for a group router that routes to pre-existing external actors
/// addressed by path.
///
/// Mirrors `org.apache.pekko.routing.Group`: routees are resolved via
/// [`ActorSelection`](crate::kernel::actor::actor_selection::ActorSelection) and are not watched
/// by the router head.
#[derive(Clone, Debug)]
pub struct GroupRouterConfig {
  /// The routing strategy of the group.
  pub kind: GroupKind,
  /// Paths of the external routee actors.
  pub paths: Vec<String>,
  /// The dispatcher of the router head, when one is named.
  pub router_dispatcher: Option<String>,
  hash_mapping: Option<ConsistentHashMapping>,
}

impl GroupRouterConfig {
  /// Creates a group router configuration with `kind` and routee `paths`.
  #[must_use]
  pub fn new(kind: GroupKind, paths: Vec<String>) -> Self {
    Self { kind, paths, router_dispatcher: None, hash_mapping: None }
  }

  /// Returns a copy of this configuration whose head runs on `dispatcher`.
  #[must_use]
  pub fn with_router_dispatcher(mut self, dispatcher: impl Into<String>) -> Self {
    self.router_dispatcher = Some(dispatcher.into());
    self
  }

  /// Returns a copy of this configuration with `hash_mapping` for consistent
  /// hashing groups.
  ///
  /// Mirrors `ConsistentHashingGroup.hashMapping` / `withHashMapper`.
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

  /// Returns the dispatcher of the router head: the one named, or the
  /// default dispatcher, the groups' default `routerDispatcher`.
  pub(crate) fn head_dispatcher(&self) -> &str {
    self.router_dispatcher.as_deref().unwrap_or(DEFAULT_DISPATCHER_ID)
  }

  /// Returns this configuration with the hash mapping of another
  /// consistent-hashing group, set or not, as
  /// `copy(hashMapping = otherRouter.hashMapping)` does
  /// (`ConsistentHashing.scala:429`).
  pub(crate) fn with_hash_mapping_of(mut self, other: &GroupRouterConfig) -> Self {
    self.hash_mapping.clone_from(&other.hash_mapping);
    self
  }
}

impl PartialEq for GroupRouterConfig {
  /// Compares as the original's group case classes do. An unnamed head
  /// dispatcher compares as the default dispatcher, the groups' default
  /// `routerDispatcher` (`Dispatchers.DefaultDispatcherId`).
  fn eq(&self, other: &Self) -> bool {
    self.kind == other.kind
      && self.paths == other.paths
      && self.head_dispatcher() == other.head_dispatcher()
      && self.hash_mapping == other.hash_mapping
  }
}

impl Eq for GroupRouterConfig {}

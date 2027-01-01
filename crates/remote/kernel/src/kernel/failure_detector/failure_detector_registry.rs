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

//! Per-resource registry of failure detectors
//! (`FailureDetectorRegistry.scala:30-59`, `DefaultFailureDetectorRegistry.scala:27-99`).

use alloc::{collections::BTreeMap, string::String};

use super::FailureDetector;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Registry mapping monitored resource keys to their lazily created [`FailureDetector`] instances
/// (`DefaultFailureDetectorRegistry.scala:27-99`).
///
/// It has one owner. Threads share a [`DefaultFailureDetectorRegistry`](super::DefaultFailureDetectorRegistry).
pub struct FailureDetectorRegistry<K, F, D> {
  detectors: DropOneByOne<BTreeMap<K, D>>,
  factory: F,
  resource_name: Option<fn(&K) -> String>,
}

impl<K, F, D> FailureDetectorRegistry<K, F, D>
where
  K: Ord,
  F: FnMut() -> D,
  D: FailureDetector,
{
  /// Creates an empty registry using `factory` to construct detectors on first heartbeat.
  #[must_use]
  pub const fn new(factory: F) -> Self {
    Self { detectors: DropOneByOne(BTreeMap::new()), factory, resource_name: None }
  }

  /// Gives each new detector the name of its resource as its [address](FailureDetector::set_address)
  /// (`DefaultFailureDetectorRegistry.scala:60-63`).
  #[must_use]
  pub const fn with_resource_name(mut self, resource_name: fn(&K) -> String) -> Self {
    self.resource_name = Some(resource_name);
    self
  }

  /// Returns `true` if `resource` is available, or `true` when unregistered (`DefaultFailureDetectorRegistry.scala:32-35`).
  #[must_use]
  pub fn is_available(&self, resource: &K) -> bool {
    self.detectors.get(resource).is_none_or(FailureDetector::is_available)
  }

  /// Returns `true` if `resource` is registered and monitoring (`DefaultFailureDetectorRegistry.scala:37-40`).
  #[must_use]
  pub fn is_monitoring(&self, resource: &K) -> bool {
    self.detectors.get(resource).is_some_and(FailureDetector::is_monitoring)
  }

  /// Records a heartbeat for `resource`, registering it on first heartbeat (`DefaultFailureDetectorRegistry.scala:42-70`).
  pub fn heartbeat(&mut self, resource: K) {
    if let Some(detector) = self.detectors.get(&resource) {
      detector.heartbeat();
      return;
    }
    let mut detector = (self.factory)();
    if let Some(resource_name) = self.resource_name {
      detector.set_address(&resource_name(&resource));
    }
    detector.heartbeat();
    self.detectors.insert(resource, detector);
  }

  /// Removes heartbeat management for `resource` (`DefaultFailureDetectorRegistry.scala:72-82`).
  pub fn remove(&mut self, resource: &K) {
    self.detectors.remove(resource);
  }

  /// Removes all resources and detector state (`DefaultFailureDetectorRegistry.scala:84-90`).
  pub fn reset(&mut self) {
    self.detectors.clear();
  }

  /// Returns the underlying detector for `resource`, if registered (`DefaultFailureDetectorRegistry.scala:96-97`).
  #[must_use]
  pub fn detector(&self, resource: &K) -> Option<&D> {
    self.detectors.get(resource)
  }
}

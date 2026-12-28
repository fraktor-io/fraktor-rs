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

//! The registry that several threads share (`DefaultFailureDetectorRegistry.scala:21-99`).

use alloc::{collections::BTreeMap, string::String};

use fraktor_actor_kernel::kernel::sync::Arc;

use super::{atomic_reference::AtomicReference, FailureDetector};

type Table<K, D> = BTreeMap<K, Arc<AtomicReference<D>>>;

/// A thread-safe registry of the failure detectors of the resources `K`
/// (`DefaultFailureDetectorRegistry.scala:27-99`).
///
/// The table and each detector are values that a call replaces as a whole, and a call that another one
/// overtook starts again. No lock is held while a detector, its clock or its event stream runs, so any of
/// them may call the registry.
///
/// A heartbeat works on a copy of the detector. As in Pekko, two heartbeats of one resource that overlap may
/// therefore both warn of the same interval, and both count.
///
/// Pekko creates detectors under a lock that blocks. Here overlapping first heartbeats of a resource may
/// each call `detector_factory`. Only one of the detectors is registered, and it gets every heartbeat.
///
/// [`FailureDetectorRegistry`](super::FailureDetectorRegistry) is the one for a single owner.
pub struct DefaultFailureDetectorRegistry<K, F, D> {
  resource_to_failure_detector: AtomicReference<Table<K, D>>,
  detector_factory: F,
  resource_name: fn(&K) -> String,
}

impl<K, F, D> DefaultFailureDetectorRegistry<K, F, D>
where
  K: Ord + Clone,
  F: Fn() -> D,
  D: FailureDetector + Clone,
{
  /// Creates an empty registry. The first heartbeat of a resource calls `detector_factory`, and the new
  /// detector gets the `resource_name` as its [address](FailureDetector::set_address).
  #[must_use]
  pub fn new(detector_factory: F, resource_name: fn(&K) -> String) -> Self {
    Self { resource_to_failure_detector: AtomicReference::new(BTreeMap::new()), detector_factory, resource_name }
  }

  /// Returns `true` if `resource` is available or not registered (`DefaultFailureDetectorRegistry.scala:32-35`).
  #[must_use]
  pub fn is_available(&self, resource: &K) -> bool {
    self.detector(resource).is_none_or(|detector| detector.is_available())
  }

  /// Returns `true` if `resource` has received a heartbeat (`DefaultFailureDetectorRegistry.scala:37-40`).
  #[must_use]
  pub fn is_monitoring(&self, resource: &K) -> bool {
    self.detector(resource).is_some_and(|detector| detector.is_monitoring())
  }

  /// Records a heartbeat for `resource`, and registers it with the first one
  /// (`DefaultFailureDetectorRegistry.scala:42-70`).
  pub fn heartbeat(&self, resource: K) {
    if let Some(detector) = self.resource_to_failure_detector.get().get(&resource) {
      return Self::record(detector);
    }
    let mut detector = (self.detector_factory)();
    detector.set_address(&(self.resource_name)(&resource));
    detector.heartbeat();
    let created = Arc::new(AtomicReference::new(detector));
    loop {
      let old_table = self.resource_to_failure_detector.get();
      if let Some(first) = old_table.get(&resource) {
        return Self::record(first);
      }
      let mut new_table = Table::clone(&old_table);
      new_table.insert(resource.clone(), Arc::clone(&created));
      if self.resource_to_failure_detector.compare_and_set(&old_table, new_table) {
        return;
      }
    }
  }

  /// `PhiAccrualFailureDetector.scala:142-167`.
  fn record(detector: &AtomicReference<D>) {
    loop {
      let old = detector.get();
      let mut new = D::clone(&old);
      new.heartbeat();
      if detector.compare_and_set(&old, new) {
        return;
      }
    }
  }

  /// Removes the detector of `resource` (`DefaultFailureDetectorRegistry.scala:72-82`).
  pub fn remove(&self, resource: &K) {
    loop {
      let old_table = self.resource_to_failure_detector.get();
      if !old_table.contains_key(resource) {
        return;
      }
      let mut new_table = Table::clone(&old_table);
      new_table.remove(resource);
      if self.resource_to_failure_detector.compare_and_set(&old_table, new_table) {
        return;
      }
    }
  }

  /// Removes every detector (`DefaultFailureDetectorRegistry.scala:84-90`).
  pub fn reset(&self) {
    while !self.resource_to_failure_detector.compare_and_set(&self.resource_to_failure_detector.get(), BTreeMap::new())
    {
    }
  }

  /// Returns the detector of `resource` as it is now (`DefaultFailureDetectorRegistry.scala:96-97`).
  #[must_use]
  pub fn detector(&self, resource: &K) -> Option<Arc<D>> {
    self.resource_to_failure_detector.get().get(resource).map(|detector| detector.get())
  }
}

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

use fraktor_actor_kernel::kernel::sync::{switch::Switch, Arc};

use super::{
  atomic_reference::AtomicReference,
  creation_leftovers::{CreationLeftovers, Kept, Table},
  FailureDetector,
};

/// A thread-safe registry of the failure detectors of the resources `K`
/// (`DefaultFailureDetectorRegistry.scala:27-99`).
///
/// The table is a value that a call replaces as a whole. Each detector is shared, and keeps its own state
/// consistent. The registry calls [`heartbeat`](FailureDetector::heartbeat) once for each heartbeat.
///
/// First heartbeats create their detectors one after another, under a lock. A thread that comes second waits,
/// and then finds the detector of the first one. As in Pekko, that lock is reentrant, so the factory and the
/// new detector may call the registry. It does not keep out [`remove`](Self::remove) and
/// [`reset`](Self::reset): the table from before the creation, with the new detector, replaces what they left.
///
/// No detector is dropped under that lock, so its destructor may wait for a thread that uses the registry. What
/// is given up while a creation runs lives until the outermost creation has left the lock.
///
/// [`FailureDetectorRegistry`](super::FailureDetectorRegistry) is the one for a single owner.
pub struct DefaultFailureDetectorRegistry<K, F, D> {
  resource_to_failure_detector: AtomicReference<Table<K, D>>,
  /// The `ReentrantLock` of Pekko. Only [`Switch::locked`] is used, not the state of the switch.
  creation_lock: Switch,
  leftovers: CreationLeftovers<K, D>,
  detector_factory: F,
  resource_name: fn(&K) -> String,
}

impl<K, F, D> DefaultFailureDetectorRegistry<K, F, D>
where
  K: Ord + Clone,
  F: Fn() -> D,
  D: FailureDetector,
{
  /// Creates an empty registry. The first heartbeat of a resource calls `detector_factory`, and the new
  /// detector gets the `resource_name` as its [address](FailureDetector::set_address).
  #[must_use]
  pub fn new(detector_factory: F, resource_name: fn(&K) -> String) -> Self {
    Self {
      resource_to_failure_detector: AtomicReference::new(BTreeMap::new()),
      creation_lock: Switch::new(false),
      leftovers: CreationLeftovers::new(),
      detector_factory,
      resource_name,
    }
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
    if let Some(detector) = self.detector(&resource) {
      detector.heartbeat();
      return;
    }
    // Dropped after the lock, on a panic too.
    let mut after_the_lock = Kept::new();
    self.creation_lock.locked(|_| {
      let mut creation = self.leftovers.creation(&mut after_the_lock);
      self.first_heartbeat(&resource, &mut creation.kept);
    });
  }

  /// Creates the detector of `resource`, unless another thread did so before this one got the lock
  /// (`DefaultFailureDetectorRegistry.scala:50-67`). Every table and detector that it uses is in `kept`.
  fn first_heartbeat(&self, resource: &K, kept: &mut Kept<K, D>) {
    let old_table = kept.table(self.resource_to_failure_detector.get());
    if let Some(detector) = old_table.get(resource) {
      detector.heartbeat();
      return;
    }
    let detector = kept.detector((self.detector_factory)());
    let address = (self.resource_name)(resource);
    Arc::get_mut(detector).expect("nobody else has the new detector").set_address(&address);
    detector.heartbeat();
    let mut new_table = Table::clone(&old_table);
    new_table.insert(resource.clone(), Arc::clone(detector));
    kept.table(self.resource_to_failure_detector.get_and_set(new_table));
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
        self.leftovers.release(old_table);
        return;
      }
    }
  }

  /// Removes every detector (`DefaultFailureDetectorRegistry.scala:84-90`).
  pub fn reset(&self) {
    loop {
      let old_table = self.resource_to_failure_detector.get();
      if self.resource_to_failure_detector.compare_and_set(&old_table, BTreeMap::new()) {
        self.leftovers.release(old_table);
        return;
      }
    }
  }

  /// Returns the detector of `resource` (`DefaultFailureDetectorRegistry.scala:96-97`).
  #[must_use]
  pub fn detector(&self, resource: &K) -> Option<Arc<D>> {
    self.resource_to_failure_detector.get().get(resource).cloned()
  }
}

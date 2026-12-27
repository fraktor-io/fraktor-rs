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

use alloc::vec::Vec;
use core::mem;

use super::{CoordinatorDomainEvent, CoordinatorStateError, RegionShards};

/// Where every shard is, and who has registered (`ShardCoordinator.scala:499-561`).
///
/// Upstream keeps one map from shards to regions and one from regions to shards. Both say the same, so this state
/// has only the second one. A home is therefore always a registered region, and the home of a shard ends together
/// with its region.
///
/// Regions stay in the order in which they registered. This is the order in which the allocation strategies choose
/// between equally good regions.
#[derive(Clone, Debug)]
pub struct CoordinatorState<R, S> {
  regions: Vec<RegionShards<R, S>>,
  region_proxies: Vec<R>,
  unallocated_shards: Vec<S>,
  remember_entities: bool,
}

impl<R, S> CoordinatorState<R, S> {
  /// Nobody has registered, and entities are not remembered (`ShardCoordinator.scala:491-493`).
  pub const fn new() -> Self {
    Self { regions: Vec::new(), region_proxies: Vec::new(), unallocated_shards: Vec::new(), remember_entities: false }
  }

  /// Turns remembered entities on or off. Without them no shard counts as unallocated
  /// (`ShardCoordinator.scala:512-517`).
  #[must_use]
  pub fn with_remember_entities(mut self, enabled: bool) -> Self {
    if !enabled {
      self.unallocated_shards = Vec::new();
    }
    self.remember_entities = enabled;
    self
  }

  /// Whether the shards of remembered entities are kept while they have no home.
  pub const fn remember_entities(&self) -> bool {
    self.remember_entities
  }

  /// Whether nobody has registered. A shard has a home only in a registered region
  /// (`ShardCoordinator.scala:519-520`).
  pub const fn is_empty(&self) -> bool {
    self.regions.is_empty() && self.region_proxies.is_empty()
  }

  /// The registered regions with their shards.
  pub fn regions(&self) -> &[RegionShards<R, S>] {
    &self.regions
  }

  /// The registered regions that only forward messages.
  pub fn region_proxies(&self) -> &[R] {
    &self.region_proxies
  }

  /// The shards that had a home and wait for a new one. Always empty when entities are not remembered.
  pub fn unallocated_shards(&self) -> &[S] {
    &self.unallocated_shards
  }

  /// Every shard that has a home, with its region.
  pub fn shards(&self) -> impl Iterator<Item = (&S, &R)> {
    self.regions.iter().flat_map(|entry| entry.shards.iter().map(|shard| (shard, &entry.region)))
  }

  /// Every shard that has a home or waits for one, each of them once (`ShardCoordinator.scala:522`).
  pub fn all_shards(&self) -> impl Iterator<Item = &S> {
    self.shards().map(|(shard, _)| shard).chain(&self.unallocated_shards)
  }
}

impl<R: PartialEq, S: PartialEq> CoordinatorState<R, S> {
  /// The home of a shard.
  pub fn shard_home(&self, shard: &S) -> Option<&R> {
    let index = self.home_index(shard);
    if index < self.regions.len() {
      Some(&self.regions[index].region)
    } else {
      None
    }
  }

  /// Changes the state as the event says (`ShardCoordinator.scala:524-560`).
  ///
  /// # Errors
  ///
  /// Returns [`CoordinatorStateError`] when the event does not fit the state. The state is then as it was before.
  pub fn updated(&mut self, event: CoordinatorDomainEvent<R, S>) -> Result<(), CoordinatorStateError<R, S>> {
    match event {
      | CoordinatorDomainEvent::ShardRegionRegistered(region) => self.register(region),
      | CoordinatorDomainEvent::ShardRegionProxyRegistered(proxy) => self.register_proxy(proxy),
      | CoordinatorDomainEvent::ShardRegionTerminated(region) => self.terminate(region),
      | CoordinatorDomainEvent::ShardRegionProxyTerminated(proxy) => self.terminate_proxy(proxy),
      | CoordinatorDomainEvent::ShardHomeAllocated { shard, region } => self.allocate(shard, region),
      | CoordinatorDomainEvent::ShardHomeDeallocated(shard) => self.deallocate(shard),
      | CoordinatorDomainEvent::ShardCoordinatorInitialized => Ok(()),
    }
  }

  fn register(&mut self, region: R) -> Result<(), CoordinatorStateError<R, S>> {
    if self.region_index(&region) < self.regions.len() {
      return Err(CoordinatorStateError::RegionAlreadyRegistered(region));
    }
    self.regions.push(RegionShards { region, shards: Vec::new() });
    Ok(())
  }

  fn register_proxy(&mut self, proxy: R) -> Result<(), CoordinatorStateError<R, S>> {
    if self.region_proxies.contains(&proxy) {
      return Err(CoordinatorStateError::RegionProxyAlreadyRegistered(proxy));
    }
    self.region_proxies.push(proxy);
    Ok(())
  }

  fn terminate(&mut self, region: R) -> Result<(), CoordinatorStateError<R, S>> {
    if self.region_index(&region) == self.regions.len() {
      return Err(CoordinatorStateError::RegionNotRegistered(region));
    }
    let mut regions = Vec::new();
    mem::swap(&mut self.regions, &mut regions);
    for entry in regions {
      if entry.region != region {
        self.regions.push(entry);
      } else if self.remember_entities {
        add_missing(&mut self.unallocated_shards, entry.shards);
      }
    }
    Ok(())
  }

  fn terminate_proxy(&mut self, proxy: R) -> Result<(), CoordinatorStateError<R, S>> {
    if !self.region_proxies.contains(&proxy) {
      return Err(CoordinatorStateError::RegionProxyNotRegistered(proxy));
    }
    remove(&mut self.region_proxies, &proxy);
    Ok(())
  }

  fn allocate(&mut self, shard: S, region: R) -> Result<(), CoordinatorStateError<R, S>> {
    let index = self.region_index(&region);
    if index == self.regions.len() {
      return Err(CoordinatorStateError::RegionNotRegistered(region));
    }
    if self.home_index(&shard) < self.regions.len() {
      return Err(CoordinatorStateError::ShardAlreadyAllocated(shard));
    }
    if self.remember_entities {
      remove(&mut self.unallocated_shards, &shard);
    }
    self.regions[index].shards.push(shard);
    Ok(())
  }

  fn deallocate(&mut self, shard: S) -> Result<(), CoordinatorStateError<R, S>> {
    let index = self.home_index(&shard);
    if index == self.regions.len() {
      return Err(CoordinatorStateError::ShardNotAllocated(shard));
    }
    remove(&mut self.regions[index].shards, &shard);
    if self.remember_entities && !self.unallocated_shards.contains(&shard) {
      self.unallocated_shards.push(shard);
    }
    Ok(())
  }

  /// The place of a region, or the number of regions when it is not registered.
  fn region_index(&self, region: &R) -> usize {
    let mut index = 0;
    while index < self.regions.len() && self.regions[index].region != *region {
      index += 1;
    }
    index
  }

  /// The place of the region that has the shard, or the number of regions when no region has it.
  fn home_index(&self, shard: &S) -> usize {
    let mut index = 0;
    while index < self.regions.len() && !self.regions[index].shards.contains(shard) {
      index += 1;
    }
    index
  }
}

impl<R, S> Default for CoordinatorState<R, S> {
  fn default() -> Self {
    Self::new()
  }
}

/// Removes an element and keeps the order of the others.
fn remove<T: PartialEq>(elements: &mut Vec<T>, removed: &T) {
  let mut old = Vec::new();
  mem::swap(elements, &mut old);
  for element in old {
    if element != *removed {
      elements.push(element);
    }
  }
}

/// Adds the elements that are not there yet.
fn add_missing<T: PartialEq>(elements: &mut Vec<T>, added: Vec<T>) {
  for element in added {
    if !elements.contains(&element) {
      elements.push(element);
    }
  }
}

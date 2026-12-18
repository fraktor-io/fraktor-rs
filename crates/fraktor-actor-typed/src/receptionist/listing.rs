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

//! A snapshot of the registered actors for a service key.

use crate::{
  actor_ref::ActorRef,
  receptionist::{service::ServiceInstance, ServiceKey, ServiceKeyId},
};
use alloc::{sync::Arc, vec::Vec};

/// A receptionist's listing for one service key.
///
/// The lists of actor references have set semantics. The local receptionist
/// always includes the same actors in its reachable and complete listings.
#[derive(Clone, Debug)]
pub struct Listing {
  key: ServiceKeyId,
  reachable: Arc<[ServiceInstance]>,
  all: Arc<[ServiceInstance]>,
  services_were_added_or_removed: bool,
}

impl Listing {
  /// Constructs a local listing with all service instances reachable.
  pub fn new<T: Send + 'static>(key: &ServiceKey<T>, instances: impl IntoIterator<Item = ActorRef<T>>) -> Self {
    Self::local(key.identity().clone(), Self::erase(instances))
  }

  /// Constructs a listing with distinct reachable and complete instance sets.
  pub fn with_reachability<T: Send + 'static>(
    key: &ServiceKey<T>,
    reachable: impl IntoIterator<Item = ActorRef<T>>,
    all: impl IntoIterator<Item = ActorRef<T>>,
    services_were_added_or_removed: bool,
  ) -> Self {
    Self {
      key: key.identity().clone(),
      reachable: Self::erase(reachable),
      all: Self::erase(all),
      services_were_added_or_removed,
    }
  }

  pub(crate) fn local(key: ServiceKeyId, instances: Arc<[ServiceInstance]>) -> Self {
    Self { key, reachable: instances.clone(), all: instances, services_were_added_or_removed: true }
  }

  /// Returns the listing's ID and protocol identity.
  pub fn key(&self) -> &ServiceKeyId {
    &self.key
  }

  /// Returns whether this listing is for `key`.
  pub fn is_for_key<T>(&self, key: &ServiceKey<T>) -> bool {
    self.key() == key.identity()
  }

  /// Returns the reachable actors as typed references in unspecified order.
  ///
  /// # Panics
  ///
  /// Panics when `key` differs from the listing's key.
  pub fn service_instances<T: Send + 'static>(&self, key: &ServiceKey<T>) -> Vec<ActorRef<T>> {
    assert_eq!(key.identity(), self.key(), "wrong service key");
    self.reachable.iter().map(ServiceInstance::typed).collect()
  }

  /// Returns all registered actors as typed references in unspecified order.
  ///
  /// # Panics
  ///
  /// Panics when `key` differs from the listing's key.
  pub fn all_service_instances<T: Send + 'static>(&self, key: &ServiceKey<T>) -> Vec<ActorRef<T>> {
    assert_eq!(key.identity(), self.key(), "wrong service key");
    self.all.iter().map(ServiceInstance::typed).collect()
  }

  /// Returns the change flag carried by the listing. Local listings always
  /// return true, as do replies to find and initial subscriptions.
  pub fn services_were_added_or_removed(&self) -> bool {
    self.services_were_added_or_removed
  }

  fn erase<T: Send + 'static>(actors: impl IntoIterator<Item = ActorRef<T>>) -> Arc<[ServiceInstance]> {
    let mut instances: Vec<ServiceInstance> = Vec::new();
    for actor in actors {
      if !instances.iter().any(|existing| existing.actor() == &actor) {
        instances.push(ServiceInstance::new(actor));
      }
    }
    instances.into()
  }
}

impl PartialEq for Listing {
  fn eq(&self, other: &Self) -> bool {
    self.key == other.key
      && self.services_were_added_or_removed == other.services_were_added_or_removed
      && same_instances(&self.reachable, &other.reachable)
      && same_instances(&self.all, &other.all)
  }
}

impl Eq for Listing {}

fn same_instances(left: &[ServiceInstance], right: &[ServiceInstance]) -> bool {
  left.len() == right.len() && left.iter().all(|actor| right.contains(actor))
}

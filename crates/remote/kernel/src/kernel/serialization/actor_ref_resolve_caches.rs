// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The resolve caches of an actor system (`ActorRefResolveCache.scala:37-70`).

use alloc::{format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    address::AddressDisplay,
    extension::{Extension, ExtensionError, ExtensionId},
  },
  sync::SpinLockFactory,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;

use super::actor_ref_resolve_cache::ActorRefResolveCache;
use crate::kernel::sync::LockCell;

/// Resolves serialized paths through a cache that no other caller uses meanwhile.
///
/// Pekko's `ActorRefResolveThreadLocalCache` gives each thread a cache. Without thread-locals in
/// `no_std`, a caller takes an idle cache, or a new one when all are in use, and puts it back. There are
/// never more caches than there were callers at the same time.
pub(super) struct ActorRefResolveCaches {
  system: WeakActorSystem,
  default_address: Option<Address>,
  idle: LockCell<Vec<ActorRefResolveCache>>,
}

impl ActorRefResolveCaches {
  /// Resolves `path`. No lock is held meanwhile, because a resolution can publish a log event.
  pub(super) fn resolve(&self, path: String) -> ActorRef {
    let idle = self.idle.with(Vec::pop);
    let mut cache =
      idle.unwrap_or_else(|| ActorRefResolveCache::new(self.system.clone(), self.default_address.clone()));
    let reference = cache.resolve(path);
    self.idle.with(|idle| idle.push(cache));
    reference
  }
}

impl Extension for ActorRefResolveCaches {}

/// Finds the caches of a system for the address it is reached at, which decides what a path leads to.
pub(super) struct ActorRefResolveCachesId {
  default_address: Option<Address>,
  name: String,
}

impl ActorRefResolveCachesId {
  pub(super) fn new(default_address: Option<Address>) -> Self {
    let name = default_address.as_ref().map(|address| format!("{}", AddressDisplay::new(address))).unwrap_or_default();
    Self { default_address, name }
  }
}

impl ExtensionId for ActorRefResolveCachesId {
  type Ext = ActorRefResolveCaches;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<ActorRefResolveCaches, ExtensionError> {
    Ok(ActorRefResolveCaches {
      system: system.downgrade(),
      default_address: self.default_address.clone(),
      idle: LockCell::new(SpinLockFactory.new_lock(), Vec::new()),
    })
  }

  fn instance_name(&self) -> &str {
    &self.name
  }
}

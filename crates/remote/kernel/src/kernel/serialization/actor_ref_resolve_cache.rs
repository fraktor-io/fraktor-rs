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

//! The references that serialized paths were resolved to lately (`ActorRefResolveCache.scala:75-116`).

use alloc::string::String;

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, actor_system::WeakActorSystem},
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::{PathHash, ResolvedReference};

use super::actor_ref_format::ActorRefFormat;
use crate::kernel::artery::lru_bounded_cache::{LruBoundedCache, LruCachePolicy};

#[cfg(test)]
#[path = "actor_ref_resolve_cache_test.rs"]
mod tests;

/// Finds an actor below `/remote`, or nothing while it is not created.
pub(crate) type RemoteDaemonLookup = Arc<dyn Fn(&ActorPath) -> Option<ActorRef> + Send + Sync>;

/// A cache of the references of one system, for one caller at a time.
///
/// Pekko also clears the association that a kept `RemoteActorRef` holds once that is quarantined
/// (`ActorRefResolveCache.scala:92-102`). A remote reference holds none here yet (#453).
pub(crate) struct ActorRefResolveCache {
  references: LruBoundedCache<String, ActorRef, ResolvePath>,
}

impl ActorRefResolveCache {
  const CAPACITY: usize = 1024;
  /// How many lookups later an entry that was not used again may be evicted.
  const EVICT_AGE_THRESHOLD: usize = 600;

  pub(crate) fn new(system: WeakActorSystem, default_address: Option<Address>) -> Self {
    Self::with_remote_daemon(system, default_address, Arc::new(|_: &ActorPath| None))
  }

  /// Also looks in `remote_daemon` for a path below `/remote`, which the actor tree does not hold
  /// (`RemoteActorRefProvider.scala:250-256`).
  pub(crate) fn with_remote_daemon(
    system: WeakActorSystem,
    default_address: Option<Address>,
    remote_daemon: RemoteDaemonLookup,
  ) -> Self {
    let policy = ResolvePath { system, default_address, remote_daemon };
    let references = LruBoundedCache::new(Self::CAPACITY, Self::EVICT_AGE_THRESHOLD, policy)
      .expect("the capacity is a power of two and not below the threshold");
    Self { references }
  }

  /// Whether `reference` is a path below `/remote` that names no actor (`Codecs.scala:566-575`).
  pub(crate) fn is_unresolved_remote(reference: &ActorRef) -> bool {
    reference.is_empty_local() && reference.path().elements().first().is_some_and(|name| name == "remote")
  }

  pub(crate) fn resolve(&mut self, path: String) -> ActorRef {
    self.references.get_or_compute(path)
  }

  /// Pekko's `Unsafe.fastHash` of the path (`org/apache/pekko/util/Unsafe.java:111-145`).
  fn hash(path: &str) -> i32 {
    path.chars().map(u32::from).fold(PathHash::EMPTY, PathHash::with).value()
  }

  fn keeps(reference: &ActorRef) -> bool {
    let resolved = if reference.is_empty_local() {
      ResolvedReference::EmptyLocal
    } else if reference.is_local() {
      ResolvedReference::Local { is_ask_reply: reference.is_temporary_reply() }
    } else {
      ResolvedReference::Remote {
        is_below_temp: reference.path().elements().first().is_some_and(|name| name == "temp"),
      }
    };
    resolved.is_cacheable()
  }
}

struct ResolvePath {
  system: WeakActorSystem,
  default_address: Option<Address>,
  remote_daemon: RemoteDaemonLookup,
}

impl LruCachePolicy<String, ActorRef> for ResolvePath {
  fn compute(&mut self, path: &String) -> ActorRef {
    let reference = ActorRefFormat::new(&self.system, self.default_address.as_ref(), None).resolve_anew(path);
    if ActorRefResolveCache::is_unresolved_remote(&reference) {
      return (self.remote_daemon)(&reference.path()).unwrap_or(reference);
    }
    reference
  }

  fn hash(&self, path: &String) -> i32 {
    ActorRefResolveCache::hash(path)
  }

  fn is_value_cacheable(&self, reference: &ActorRef) -> bool {
    ActorRefResolveCache::keeps(reference)
  }
}

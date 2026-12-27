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

//! The caches of the references that texts were resolved to (`ActorRefResolveCache.scala:37-116`).

use alloc::{borrow::ToOwned, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  sync::{SpinLockFactory, Weak},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::{PathHash, ResolvedReference};

use super::provider_internals::ProviderInternals;
use crate::kernel::{
  artery::lru_bounded_cache::{LruBoundedCache, LruCachePolicy},
  sync::LockCell,
};

type ResolveCache = LruBoundedCache<String, ActorRef, ResolveText>;

/// Lends each caller a cache that no other caller uses meanwhile.
///
/// Pekko gives each thread a cache. A caller here takes an idle one, or a new one when all are in use, and
/// puts it back. There are never more caches than there were callers at the same time.
pub(super) struct ResolveCachePool {
  idle: LockCell<Vec<ResolveCache>>,
}

impl ResolveCachePool {
  const CAPACITY: usize = 1024;
  /// How many lookups later an entry that was not used again may be evicted.
  const EVICT_AGE_THRESHOLD: usize = 600;

  pub(super) fn new() -> Self {
    Self { idle: LockCell::new(SpinLockFactory.new_lock(), Vec::new()) }
  }

  /// Returns the kept reference for `path`, or has `provider` resolve it. No lock is held meanwhile.
  pub(super) fn resolve(&self, path: &str, provider: Weak<ProviderInternals>) -> ActorRef {
    let mut cache = self.idle.with(Vec::pop).unwrap_or_else(|| {
      LruBoundedCache::new(Self::CAPACITY, Self::EVICT_AGE_THRESHOLD, ResolveText(provider))
        .expect("the capacity is a power of two and not below the threshold")
    });
    let reference = cache.get_or_compute(path.to_owned());
    self.idle.with(|idle| idle.push(cache));
    reference
  }
}

/// Resolves a text that is not kept. It must not keep the provider alive, which owns the caches.
struct ResolveText(Weak<ProviderInternals>);

impl LruCachePolicy<String, ActorRef> for ResolveText {
  fn compute(&mut self, path: &String) -> ActorRef {
    self.0.upgrade().expect("the provider that asks lives").resolve_text(path)
  }

  /// Pekko's `Unsafe.fastHash` of the path (`org/apache/pekko/util/Unsafe.java:111-145`).
  fn hash(&self, path: &String) -> i32 {
    path.chars().map(u32::from).fold(PathHash::EMPTY, PathHash::with).value()
  }

  fn is_value_cacheable(&self, reference: &ActorRef) -> bool {
    let resolved = if reference.is_empty_local() {
      ResolvedReference::EmptyLocal
    } else if reference.is_local() {
      ResolvedReference::Local { is_ask_reply: reference.is_temporary_reply() }
    } else {
      let elements = reference.path().elements();
      ResolvedReference::Remote { is_below_temp: elements.first().is_some_and(|name| name == "temp") }
    };
    resolved.is_cacheable()
  }
}

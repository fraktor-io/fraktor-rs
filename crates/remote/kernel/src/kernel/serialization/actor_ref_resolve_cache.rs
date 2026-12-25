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

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, actor_system::WeakActorSystem};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::ResolvedReference;

use super::actor_ref_format::ActorRefFormat;
use crate::kernel::artery::lru_bounded_cache::{LruBoundedCache, LruCachePolicy};

#[cfg(test)]
#[path = "actor_ref_resolve_cache_test.rs"]
mod tests;

/// A cache of the references of one system, for one caller at a time.
///
/// Pekko also clears the association that a kept `RemoteActorRef` holds once that is quarantined
/// (`ActorRefResolveCache.scala:92-102`). A remote reference holds none here yet (#453).
pub(super) struct ActorRefResolveCache {
  references: LruBoundedCache<String, ActorRef, ResolvePath>,
}

impl ActorRefResolveCache {
  const CAPACITY: usize = 1024;
  /// How many lookups later an entry that was not used again may be evicted.
  const EVICT_AGE_THRESHOLD: usize = 600;

  pub(super) fn new(system: WeakActorSystem, default_address: Option<Address>) -> Self {
    let references =
      LruBoundedCache::new(Self::CAPACITY, Self::EVICT_AGE_THRESHOLD, ResolvePath { system, default_address })
        .expect("the capacity is a power of two and not below the threshold");
    Self { references }
  }

  pub(super) fn resolve(&mut self, path: String) -> ActorRef {
    self.references.get_or_compute(path)
  }

  /// Pekko's `Unsafe.fastHash` (`org/apache/pekko/util/Unsafe.java:111-150`): one xorshift128+ round per
  /// character of the path in US-ASCII, where `?` stands for every other character.
  fn hash(path: &str) -> i32 {
    let (s0, s1) = path.chars().fold((391_408_u64, 601_258_u64), |(s0, s1), character| {
      let byte = if character.is_ascii() { character as u8 } else { b'?' };
      let mixed = s0 ^ u64::from(byte);
      let mixed = mixed ^ (mixed << 23);
      (s1, mixed ^ (mixed >> 17) ^ s1 ^ (s1 >> 26))
    });
    s0.wrapping_add(s1) as i32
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
}

impl LruCachePolicy<String, ActorRef> for ResolvePath {
  fn compute(&mut self, path: &String) -> ActorRef {
    ActorRefFormat::new(&self.system, self.default_address.as_ref(), None).resolve_anew(path)
  }

  fn hash(&self, path: &String) -> i32 {
    ActorRefResolveCache::hash(path)
  }

  fn is_value_cacheable(&self, reference: &ActorRef) -> bool {
    ActorRefResolveCache::keeps(reference)
  }
}
